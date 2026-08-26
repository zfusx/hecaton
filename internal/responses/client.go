package responses

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const productionResponsesEndpoint = "https://api.openai.com/v1/responses"

var (
	ErrInvalidClientOptions    = errors.New("invalid direct Responses client options")
	ErrInvalidRequest          = errors.New("invalid direct Responses request")
	ErrFastLaneFull            = errors.New("direct Responses fast lane is full")
	ErrUpstreamUnavailable     = errors.New("direct Responses upstream is unavailable")
	ErrUpstreamTimeout         = errors.New("direct Responses upstream timed out")
	ErrResponseTooLarge        = errors.New("direct Responses upstream body is too large")
	ErrInvalidUpstreamResponse = errors.New("invalid direct Responses upstream response")
)

// ClientOptions bounds the shared direct Responses client. One Client owns
// one transport and one nonblocking admission semaphore.
type ClientOptions struct {
	MaxInflight      int
	RequestTimeout   time.Duration
	MaxRequestBytes  int64
	MaxResponseBytes int64
	MaxEventBytes    int64
}

// DefaultClientOptions returns the limits frozen by the fast-lane contract.
func DefaultClientOptions() ClientOptions {
	return ClientOptions{
		MaxInflight:      200,
		RequestTimeout:   15 * time.Minute,
		MaxRequestBytes:  264 * 1024,
		MaxResponseBytes: 4 * 1024 * 1024,
		MaxEventBytes:    1024 * 1024,
	}
}

func (options ClientOptions) validate() error {
	if options.MaxInflight < 1 || options.MaxInflight > 1024 {
		return fmt.Errorf("%w: max in-flight requests must be between 1 and 1024", ErrInvalidClientOptions)
	}
	if options.RequestTimeout < time.Second || options.RequestTimeout > 30*time.Minute {
		return fmt.Errorf("%w: request timeout must be between 1 second and 30 minutes", ErrInvalidClientOptions)
	}
	if options.MaxRequestBytes < 1 || options.MaxRequestBytes > 64*1024*1024 {
		return fmt.Errorf("%w: request limit must be between 1 byte and 64 MiB", ErrInvalidClientOptions)
	}
	if options.MaxResponseBytes < 1 || options.MaxResponseBytes > 64*1024*1024 {
		return fmt.Errorf("%w: response limit must be between 1 byte and 64 MiB", ErrInvalidClientOptions)
	}
	if options.MaxEventBytes < 4096 || options.MaxEventBytes > 16*1024*1024 {
		return fmt.Errorf("%w: stream event limit must be between 4 KiB and 16 MiB", ErrInvalidClientOptions)
	}
	return nil
}

// Request is the validated answer-only subset sent to the upstream. Arbitrary
// client JSON and headers are intentionally absent from this type.
type Request struct {
	Model string
	Input string
}

// JSONResponse is a complete bounded non-streaming upstream response.
type JSONResponse struct {
	StatusCode int
	Header     http.Header
	Body       json.RawMessage
}

// Upstream is the complete direct Responses boundary consumed by the future
// opt-in hybrid HTTP lane.
type Upstream interface {
	CreateJSON(context.Context, Request) (JSONResponse, error)
	CreateStream(context.Context, Request) (StreamResponse, error)
	CloseIdleConnections()
}

// Client is safe for concurrent use.
type Client struct {
	endpoint         *url.URL
	credential       Credential
	options          ClientOptions
	httpClient       *http.Client
	transport        *http.Transport
	admission        chan struct{}
	requestIDEntropy io.Reader
}

var _ Upstream = (*Client)(nil)

// NewClient constructs the immutable production client. The upstream URL is
// not runtime-configurable; only package tests can inject a loopback server.
func NewClient(credential Credential, options ClientOptions) (*Client, error) {
	return newClient(productionResponsesEndpoint, credential, options)
}

func newClient(endpoint string, credential Credential, options ClientOptions) (*Client, error) {
	if err := options.validate(); err != nil {
		return nil, err
	}
	if credential.value == "" {
		return nil, fmt.Errorf("%w: credential is empty", ErrInvalidClientOptions)
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" || parsed.User != nil || parsed.Fragment != "" {
		return nil, fmt.Errorf("%w: upstream endpoint is invalid", ErrInvalidClientOptions)
	}

	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          options.MaxInflight,
		MaxIdleConnsPerHost:   options.MaxInflight,
		MaxConnsPerHost:       options.MaxInflight,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ExpectContinueTimeout: time.Second,
		DisableCompression:    true,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12},
	}
	client := &Client{
		endpoint:         parsed,
		credential:       credential,
		options:          options,
		transport:        transport,
		admission:        make(chan struct{}, options.MaxInflight),
		requestIDEntropy: rand.Reader,
	}
	client.httpClient = &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return client, nil
}

// CreateJSON performs one non-streaming Responses call. Admission never
// waits, the body is completely bounded and validated before being returned,
// and the slot is released on every exit path.
func (client *Client) CreateJSON(ctx context.Context, request Request) (JSONResponse, error) {
	if strings.TrimSpace(request.Model) == "" || strings.TrimSpace(request.Input) == "" {
		return JSONResponse{}, fmt.Errorf("%w: model and input must be nonblank", ErrInvalidRequest)
	}
	payload, err := json.Marshal(struct {
		Model  string `json:"model"`
		Input  string `json:"input"`
		Stream bool   `json:"stream"`
		Store  bool   `json:"store"`
	}{Model: request.Model, Input: request.Input})
	if err != nil {
		return JSONResponse{}, fmt.Errorf("%w: encode request", ErrInvalidRequest)
	}
	if int64(len(payload)) > client.options.MaxRequestBytes {
		return JSONResponse{}, fmt.Errorf("%w: encoded body exceeds configured limit", ErrInvalidRequest)
	}
	requestID, err := client.newRequestID()
	if err != nil {
		return JSONResponse{}, ErrUpstreamUnavailable
	}
	if !client.acquire() {
		return JSONResponse{}, ErrFastLaneFull
	}
	defer client.release()

	requestContext, cancel := context.WithTimeout(ctx, client.options.RequestTimeout)
	defer cancel()
	upstreamRequest, err := http.NewRequestWithContext(requestContext, http.MethodPost,
		client.endpoint.String(), bytes.NewReader(payload))
	if err != nil {
		return JSONResponse{}, ErrUpstreamUnavailable
	}
	upstreamRequest.Header.Set("Authorization", client.credential.authorizationValue())
	upstreamRequest.Header.Set("Content-Type", "application/json")
	upstreamRequest.Header.Set("Accept", "application/json")
	upstreamRequest.Header.Set("X-Client-Request-Id", requestID)

	response, err := client.httpClient.Do(upstreamRequest)
	if err != nil {
		return JSONResponse{}, classifyTransportError(ctx, requestContext)
	}
	defer func() { _ = response.Body.Close() }()

	mediaType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return JSONResponse{}, ErrInvalidUpstreamResponse
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, client.options.MaxResponseBytes+1))
	if err != nil {
		if errors.Is(requestContext.Err(), context.DeadlineExceeded) {
			return JSONResponse{}, ErrUpstreamTimeout
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			return JSONResponse{}, context.Canceled
		}
		return JSONResponse{}, ErrUpstreamUnavailable
	}
	if int64(len(body)) > client.options.MaxResponseBytes {
		return JSONResponse{}, ErrResponseTooLarge
	}
	if !json.Valid(body) {
		return JSONResponse{}, ErrInvalidUpstreamResponse
	}

	return JSONResponse{
		StatusCode: response.StatusCode,
		Header:     allowlistedResponseHeaders(response.Header),
		Body:       json.RawMessage(body),
	}, nil
}

func (client *Client) acquire() bool {
	select {
	case client.admission <- struct{}{}:
		return true
	default:
		return false
	}
}

func (client *Client) release() {
	<-client.admission
}

func (client *Client) newRequestID() (string, error) {
	raw := make([]byte, 16)
	if _, err := io.ReadFull(client.requestIDEntropy, raw); err != nil {
		return "", err
	}
	return "hecaton_" + hex.EncodeToString(raw), nil
}

func classifyTransportError(parent, request context.Context) error {
	if errors.Is(parent.Err(), context.Canceled) {
		return context.Canceled
	}
	if errors.Is(parent.Err(), context.DeadlineExceeded) || errors.Is(request.Err(), context.DeadlineExceeded) {
		return ErrUpstreamTimeout
	}
	return ErrUpstreamUnavailable
}

func allowlistedResponseHeaders(source http.Header) http.Header {
	allowed := []string{
		"Content-Type",
		"OpenAI-Processing-Ms",
		"Retry-After",
		"X-Request-Id",
		"X-Ratelimit-Limit-Requests",
		"X-Ratelimit-Limit-Tokens",
		"X-Ratelimit-Remaining-Requests",
		"X-Ratelimit-Remaining-Tokens",
		"X-Ratelimit-Reset-Requests",
		"X-Ratelimit-Reset-Tokens",
	}
	target := make(http.Header, len(allowed))
	for _, name := range allowed {
		for _, value := range source.Values(name) {
			target.Add(name, value)
		}
	}
	return target
}

// CloseIdleConnections releases only pooled idle connections. Active request
// cancellation is owned by the caller's contexts and the future lane drain.
func (client *Client) CloseIdleConnections() {
	client.transport.CloseIdleConnections()
}

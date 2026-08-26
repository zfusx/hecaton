package responses

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
)

var (
	ErrStreamEventTooLarge = errors.New("direct Responses stream event is too large")
	ErrInvalidStreamEvent  = errors.New("invalid direct Responses stream event")
)

// EventSource is the bounded typed-event stream returned to the HTTP lane.
// The interface keeps production parsing private while allowing deterministic
// fake upstreams at the routing boundary.
type EventSource interface {
	Next() (StreamEvent, error)
	Relay(io.Writer, func()) (StreamStats, error)
	Close() error
}

// StreamResponse is either a successful typed event stream or one bounded
// JSON upstream error. Exactly one of Events and JSONBody is populated.
type StreamResponse struct {
	StatusCode int
	Header     http.Header
	JSONBody   json.RawMessage
	Events     EventSource
}

// StreamEvent is one validated official typed Responses event. Data is a
// compact JSON object whose type property matches Type.
type StreamEvent struct {
	Type string
	Data json.RawMessage
}

// StreamStats reports only aggregate relay quantities.
type StreamStats struct {
	Events uint64
	Bytes  int64
}

// EventStream reads one complete bounded SSE event at a time. It must not be
// read concurrently. Close is safe to call concurrently and is idempotent.
type EventStream struct {
	reader         *bufio.Reader
	body           io.ReadCloser
	parentContext  context.Context
	requestContext context.Context
	cancel         context.CancelFunc
	release        func()
	maxEventBytes  int64
	closeOnce      sync.Once
	closed         atomic.Bool
	terminalSeen   bool
}

var _ EventSource = (*EventStream)(nil)

// CreateStream starts one streaming Responses call. A successful 2xx response
// returns Events and keeps its admission slot until the stream reaches EOF or
// is closed. A non-2xx response returns one bounded JSON body and no stream.
func (client *Client) CreateStream(ctx context.Context, request Request) (StreamResponse, error) {
	if strings.TrimSpace(request.Model) == "" || strings.TrimSpace(request.Input) == "" {
		return StreamResponse{}, fmt.Errorf("%w: model and input must be nonblank", ErrInvalidRequest)
	}
	payload, err := json.Marshal(struct {
		Model  string `json:"model"`
		Input  string `json:"input"`
		Stream bool   `json:"stream"`
		Store  bool   `json:"store"`
	}{Model: request.Model, Input: request.Input, Stream: true})
	if err != nil {
		return StreamResponse{}, fmt.Errorf("%w: encode request", ErrInvalidRequest)
	}
	if int64(len(payload)) > client.options.MaxRequestBytes {
		return StreamResponse{}, fmt.Errorf("%w: encoded body exceeds configured limit", ErrInvalidRequest)
	}
	requestID, err := client.newRequestID()
	if err != nil {
		return StreamResponse{}, ErrUpstreamUnavailable
	}
	if !client.acquire() {
		return StreamResponse{}, ErrFastLaneFull
	}
	releaseOnReturn := true
	defer func() {
		if releaseOnReturn {
			client.release()
		}
	}()

	requestContext, cancel := context.WithTimeout(ctx, client.options.RequestTimeout)
	upstreamRequest, err := http.NewRequestWithContext(requestContext, http.MethodPost,
		client.endpoint.String(), bytes.NewReader(payload))
	if err != nil {
		cancel()
		return StreamResponse{}, ErrUpstreamUnavailable
	}
	upstreamRequest.Header.Set("Authorization", client.credential.authorizationValue())
	upstreamRequest.Header.Set("Content-Type", "application/json")
	upstreamRequest.Header.Set("Accept", "text/event-stream")
	upstreamRequest.Header.Set("X-Client-Request-Id", requestID)

	response, err := client.httpClient.Do(upstreamRequest)
	if err != nil {
		cancel()
		return StreamResponse{}, classifyTransportError(ctx, requestContext)
	}
	mediaType, _, mediaTypeError := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if response.StatusCode >= 200 && response.StatusCode < 300 {
		if mediaTypeError != nil || mediaType != "text/event-stream" {
			_ = response.Body.Close()
			cancel()
			return StreamResponse{}, ErrInvalidUpstreamResponse
		}
		stream := &EventStream{
			reader:         bufio.NewReader(response.Body),
			body:           response.Body,
			parentContext:  ctx,
			requestContext: requestContext,
			cancel:         cancel,
			release:        client.release,
			maxEventBytes:  client.options.MaxEventBytes,
		}
		releaseOnReturn = false
		return StreamResponse{
			StatusCode: response.StatusCode,
			Header:     allowlistedResponseHeaders(response.Header),
			Events:     stream,
		}, nil
	}

	defer cancel()
	defer func() { _ = response.Body.Close() }()
	if mediaTypeError != nil || mediaType != "application/json" {
		return StreamResponse{}, ErrInvalidUpstreamResponse
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, client.options.MaxResponseBytes+1))
	if err != nil {
		if errors.Is(requestContext.Err(), context.DeadlineExceeded) {
			return StreamResponse{}, ErrUpstreamTimeout
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			return StreamResponse{}, context.Canceled
		}
		return StreamResponse{}, ErrUpstreamUnavailable
	}
	if int64(len(body)) > client.options.MaxResponseBytes {
		return StreamResponse{}, ErrResponseTooLarge
	}
	if !json.Valid(body) {
		return StreamResponse{}, ErrInvalidUpstreamResponse
	}
	return StreamResponse{
		StatusCode: response.StatusCode,
		Header:     allowlistedResponseHeaders(response.Header),
		JSONBody:   json.RawMessage(body),
	}, nil
}

// Next returns the next complete typed event. EOF and every failure close the
// upstream body and release the admission slot.
func (stream *EventStream) Next() (StreamEvent, error) {
	if stream.closed.Load() {
		return StreamEvent{}, io.EOF
	}
	if stream.terminalSeen {
		_ = stream.Close()
		return StreamEvent{}, io.EOF
	}
	event, err := stream.readEvent()
	if err == nil {
		stream.terminalSeen = terminalEventType(event.Type)
		return event, nil
	}
	_ = stream.Close()
	if errors.Is(err, io.EOF) {
		if errors.Is(stream.parentContext.Err(), context.Canceled) {
			return StreamEvent{}, context.Canceled
		}
		if errors.Is(stream.parentContext.Err(), context.DeadlineExceeded) ||
			errors.Is(stream.requestContext.Err(), context.DeadlineExceeded) {
			return StreamEvent{}, ErrUpstreamTimeout
		}
		return StreamEvent{}, ErrInvalidStreamEvent
	}
	if errors.Is(err, ErrStreamEventTooLarge) || errors.Is(err, ErrInvalidStreamEvent) {
		return StreamEvent{}, err
	}
	return StreamEvent{}, classifyTransportError(stream.parentContext, stream.requestContext)
}

func terminalEventType(eventType string) bool {
	switch eventType {
	case "response.completed", "response.failed", "response.incomplete", "error":
		return true
	default:
		return false
	}
}

func (stream *EventStream) readEvent() (StreamEvent, error) {
	var eventName string
	var dataLines [][]byte
	var used int64
	started := false
	for {
		remaining := stream.maxEventBytes - used
		line, err := readBoundedLine(stream.reader, remaining)
		used += int64(len(line))
		if errors.Is(err, ErrStreamEventTooLarge) {
			return StreamEvent{}, err
		}
		if err != nil {
			if errors.Is(err, io.EOF) && len(line) == 0 && !started {
				return StreamEvent{}, io.EOF
			}
			if errors.Is(err, io.EOF) {
				return StreamEvent{}, ErrInvalidStreamEvent
			}
			return StreamEvent{}, err
		}

		line = bytes.TrimSuffix(line, []byte{'\n'})
		line = bytes.TrimSuffix(line, []byte{'\r'})
		if len(line) == 0 {
			if !started {
				used = 0
				continue
			}
			return makeStreamEvent(eventName, dataLines)
		}
		if line[0] == ':' {
			continue
		}
		started = true
		field, value, found := bytes.Cut(line, []byte{':'})
		if !found {
			value = nil
		}
		if len(value) > 0 && value[0] == ' ' {
			value = value[1:]
		}
		switch string(field) {
		case "event":
			if eventName != "" || !validEventType(string(value)) {
				return StreamEvent{}, ErrInvalidStreamEvent
			}
			eventName = string(value)
		case "data":
			dataLines = append(dataLines, value)
		default:
			return StreamEvent{}, ErrInvalidStreamEvent
		}
	}
}

func readBoundedLine(reader *bufio.Reader, limit int64) ([]byte, error) {
	if limit <= 0 {
		return nil, ErrStreamEventTooLarge
	}
	line := make([]byte, 0, min(limit, int64(4096)))
	for {
		fragment, err := reader.ReadSlice('\n')
		if int64(len(line))+int64(len(fragment)) > limit {
			return nil, ErrStreamEventTooLarge
		}
		line = append(line, fragment...)
		if err == nil {
			return line, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		return line, err
	}
}

func makeStreamEvent(eventName string, dataLines [][]byte) (StreamEvent, error) {
	if len(dataLines) == 0 {
		return StreamEvent{}, ErrInvalidStreamEvent
	}
	data := bytes.Join(dataLines, []byte{'\n'})
	var envelope struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(data, &envelope) != nil || !validEventType(envelope.Type) {
		return StreamEvent{}, ErrInvalidStreamEvent
	}
	if eventName != "" && eventName != envelope.Type {
		return StreamEvent{}, ErrInvalidStreamEvent
	}
	compact := make([]byte, 0, len(data))
	buffer := bytes.NewBuffer(compact)
	if err := json.Compact(buffer, data); err != nil {
		return StreamEvent{}, ErrInvalidStreamEvent
	}
	return StreamEvent{Type: envelope.Type, Data: json.RawMessage(buffer.Bytes())}, nil
}

func validEventType(value string) bool {
	if value == "" || len(value) > 128 {
		return false
	}
	for _, character := range value {
		if (character >= 'a' && character <= 'z') || (character >= '0' && character <= '9') ||
			character == '.' || character == '_' || character == '-' {
			continue
		}
		return false
	}
	return true
}

// WriteTo writes one normalized complete SSE frame.
func (event StreamEvent) WriteTo(writer io.Writer) (int64, error) {
	if !validEventType(event.Type) || !json.Valid(event.Data) {
		return 0, ErrInvalidStreamEvent
	}
	frame := make([]byte, 0, len(event.Type)+len(event.Data)+16)
	frame = append(frame, "event: "...)
	frame = append(frame, event.Type...)
	frame = append(frame, '\n')
	frame = append(frame, "data: "...)
	frame = append(frame, event.Data...)
	frame = append(frame, '\n', '\n')
	written, err := writer.Write(frame)
	return int64(written), err
}

// Relay copies complete events in order and invokes flush after every event.
// It never buffers the whole response and always closes the stream.
func (stream *EventStream) Relay(writer io.Writer, flush func()) (StreamStats, error) {
	defer func() { _ = stream.Close() }()
	stats := StreamStats{}
	for {
		event, err := stream.Next()
		if errors.Is(err, io.EOF) {
			return stats, nil
		}
		if err != nil {
			return stats, err
		}
		written, err := event.WriteTo(writer)
		stats.Bytes += written
		if err != nil {
			return stats, err
		}
		stats.Events++
		flush()
	}
}

// Close cancels the upstream context, closes its body, then releases the exact
// admission slot. It intentionally does not expose transport error detail.
func (stream *EventStream) Close() error {
	stream.closeOnce.Do(func() {
		stream.closed.Store(true)
		stream.cancel()
		_ = stream.body.Close()
		stream.release()
	})
	return nil
}

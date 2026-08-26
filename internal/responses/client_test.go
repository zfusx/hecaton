package responses

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientCreateJSONConstructsClosedRequestAndAllowlistedResponse(t *testing.T) {
	var firstRemoteAddress string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost || request.URL.Path != "/v1/responses" || request.URL.RawQuery != "" {
			t.Errorf("request target = %s %s", request.Method, request.URL.RequestURI())
		}
		if got := request.Header.Get("Authorization"); got != "Bearer "+fakeCredential {
			t.Errorf("authorization header was not generated from the credential")
		}
		if got := request.Header.Get("Accept"); got != "application/json" {
			t.Errorf("Accept = %q", got)
		}
		if got := request.Header.Get("Content-Type"); got != "application/json" {
			t.Errorf("Content-Type = %q", got)
		}
		if got := request.Header.Get("X-Client-Request-Id"); !regexp.MustCompile(`^hecaton_[0-9a-f]{32}$`).MatchString(got) {
			t.Errorf("generated request ID = %q", got)
		}
		if got := request.Header.Get("Cookie"); got != "" {
			t.Errorf("unexpected forwarded cookie = %q", got)
		}
		body, err := io.ReadAll(request.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(body, &fields); err != nil {
			t.Errorf("decode request body: %v", err)
		}
		if len(fields) != 4 || string(fields["model"]) != `"fake-model"` || string(fields["input"]) != `"hello"` ||
			string(fields["stream"]) != "false" || string(fields["store"]) != "false" {
			t.Errorf("upstream fields = %s", body)
		}
		if firstRemoteAddress == "" {
			firstRemoteAddress = request.RemoteAddr
		} else if request.RemoteAddr != firstRemoteAddress {
			t.Errorf("shared transport did not reuse the connection: first=%q next=%q", firstRemoteAddress, request.RemoteAddr)
		}

		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("X-Request-Id", "req_fake")
		w.Header().Set("Retry-After", "2")
		w.Header().Set("Set-Cookie", "must-not-escape=1")
		w.Header().Set("OpenAI-Organization", "must-not-escape")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":{"code":"rate_limit_exceeded"}}`)
	}))
	defer server.Close()

	client := newTestClient(t, server.URL, DefaultClientOptions())
	for range 2 {
		response, err := client.CreateJSON(context.Background(), Request{Model: "fake-model", Input: "hello"})
		if err != nil {
			t.Fatalf("CreateJSON: %v", err)
		}
		if response.StatusCode != http.StatusTooManyRequests || !json.Valid(response.Body) {
			t.Fatalf("response = status %d body %q", response.StatusCode, response.Body)
		}
		if response.Header.Get("X-Request-Id") != "req_fake" || response.Header.Get("Retry-After") != "2" {
			t.Fatalf("allowlisted headers = %v", response.Header)
		}
		if response.Header.Get("Set-Cookie") != "" || response.Header.Get("OpenAI-Organization") != "" {
			t.Fatalf("non-allowlisted headers escaped: %v", response.Header)
		}
	}
}

func TestClientCreateJSONAdmissionNeverWaitsOrCallsUpstreamWhenFull(t *testing.T) {
	arrived := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if calls.Add(1) == 1 {
			close(arrived)
		}
		select {
		case <-request.Context().Done():
			return
		case <-release:
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"resp_fake"}`)
	}))
	defer server.Close()

	options := DefaultClientOptions()
	options.MaxInflight = 1
	client := newTestClient(t, server.URL, options)
	firstDone := make(chan error, 1)
	go func() {
		_, err := client.CreateJSON(context.Background(), Request{Model: "fake-model", Input: "first"})
		firstDone <- err
	}()
	select {
	case <-arrived:
	case <-time.After(time.Second):
		t.Fatal("first request did not reach fake upstream")
	}

	started := time.Now()
	_, err := client.CreateJSON(context.Background(), Request{Model: "fake-model", Input: "second"})
	if !errors.Is(err, ErrFastLaneFull) {
		t.Fatalf("second CreateJSON error = %v", err)
	}
	if elapsed := time.Since(started); elapsed > 100*time.Millisecond {
		t.Fatalf("full admission waited for %v", elapsed)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("upstream calls while full = %d, want 1", got)
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first CreateJSON: %v", err)
	}
}

func TestClientCreateJSONPropagatesCancellationAndReleasesSlot(t *testing.T) {
	arrived := make(chan struct{}, 2)
	canceledUpstream := make(chan struct{})
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		arrived <- struct{}{}
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-request.Context().Done()
			close(canceledUpstream)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"resp_after_cancel"}`)
	}))
	defer server.Close()

	options := DefaultClientOptions()
	options.MaxInflight = 1
	client := newTestClient(t, server.URL, options)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := client.CreateJSON(ctx, Request{Model: "fake-model", Input: "cancel me"})
		done <- err
	}()
	<-arrived
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled CreateJSON error = %v", err)
	}
	select {
	case <-canceledUpstream:
	case <-time.After(time.Second):
		t.Fatal("cancellation did not reach fake upstream")
	}
	if _, err := client.CreateJSON(context.Background(), Request{Model: "fake-model", Input: "after"}); err != nil {
		t.Fatalf("CreateJSON after cancellation: %v", err)
	}
}

func TestClientCreateJSONClassifiesTimeoutWithoutLeakingEndpoint(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-request.Context().Done()
	}))
	defer server.Close()

	options := DefaultClientOptions()
	options.RequestTimeout = time.Second
	client := newTestClient(t, server.URL, options)
	started := time.Now()
	_, err := client.CreateJSON(context.Background(), Request{Model: "fake-model", Input: "timeout"})
	if !errors.Is(err, ErrUpstreamTimeout) {
		t.Fatalf("CreateJSON error = %v, want ErrUpstreamTimeout", err)
	}
	if time.Since(started) > 2*time.Second {
		t.Fatalf("timeout did not bound the request")
	}
	if got := err.Error(); got == "" || containsAny(got, server.URL, fakeCredential, "timeout") {
		t.Fatalf("classified error leaked request detail: %q", got)
	}
}

func TestClientCreateJSONRejectsOversizedOrMalformedUpstream(t *testing.T) {
	tests := []struct {
		name        string
		contentType string
		body        string
		want        error
	}{
		{name: "too large", contentType: "application/json", body: fmt.Sprintf(`{"value":%q}`, string(make([]byte, 128))), want: ErrResponseTooLarge},
		{name: "wrong content type", contentType: "text/plain", body: `{}`, want: ErrInvalidUpstreamResponse},
		{name: "malformed JSON", contentType: "application/json", body: `{"id":`, want: ErrInvalidUpstreamResponse},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", test.contentType)
				_, _ = io.WriteString(w, test.body)
			}))
			defer server.Close()
			options := DefaultClientOptions()
			options.MaxResponseBytes = 32
			client := newTestClient(t, server.URL, options)
			_, err := client.CreateJSON(context.Background(), Request{Model: "fake-model", Input: "hello"})
			if !errors.Is(err, test.want) {
				t.Fatalf("CreateJSON error = %v, want %v", err, test.want)
			}
			if containsAny(err.Error(), test.body, server.URL, fakeCredential) {
				t.Fatalf("classified error leaked upstream detail: %q", err)
			}
		})
	}
}

func TestClientOptionsAndRequestLimitsFailClosed(t *testing.T) {
	options := DefaultClientOptions()
	options.MaxInflight = 0
	if _, err := NewClient(Credential{value: fakeCredential}, options); !errors.Is(err, ErrInvalidClientOptions) {
		t.Fatalf("NewClient invalid options error = %v", err)
	}
	if _, err := NewClient(Credential{}, DefaultClientOptions()); !errors.Is(err, ErrInvalidClientOptions) {
		t.Fatalf("NewClient empty credential error = %v", err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("invalid request reached upstream")
	}))
	defer server.Close()
	options = DefaultClientOptions()
	options.MaxRequestBytes = 32
	client := newTestClient(t, server.URL, options)
	for _, request := range []Request{
		{Model: "", Input: "hello"},
		{Model: "fake-model", Input: "   "},
		{Model: "fake-model", Input: string(make([]byte, 128))},
	} {
		if _, err := client.CreateJSON(context.Background(), request); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("CreateJSON(%q, %d bytes) error = %v", request.Model, len(request.Input), err)
		}
	}
}

func TestClientTransportMatchesFrozenPoolAndTimeoutBoundary(t *testing.T) {
	options := DefaultClientOptions()
	client, err := NewClient(Credential{value: fakeCredential}, options)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.CloseIdleConnections()
	transport := client.transport
	if transport.Proxy != nil || transport.MaxConnsPerHost < options.MaxInflight ||
		transport.MaxIdleConnsPerHost != options.MaxInflight || transport.ResponseHeaderTimeout != 30*time.Second ||
		transport.TLSHandshakeTimeout != 5*time.Second || transport.IdleConnTimeout != 90*time.Second ||
		!transport.DisableCompression || transport.TLSClientConfig.MinVersion != 0x0303 {
		t.Fatalf("transport does not match frozen boundary: %+v", transport)
	}
}

func newTestClient(t *testing.T, endpoint string, options ClientOptions) *Client {
	t.Helper()
	client, err := newClient(endpoint+"/v1/responses", Credential{value: fakeCredential}, options)
	if err != nil {
		t.Fatalf("newClient: %v", err)
	}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func containsAny(value string, candidates ...string) bool {
	for _, candidate := range candidates {
		if candidate != "" && regexp.MustCompile(regexp.QuoteMeta(candidate)).FindString(value) != "" {
			return true
		}
	}
	return false
}

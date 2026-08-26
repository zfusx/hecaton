package responses

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientCreateStreamRelaysCompleteTypedEventsAndReleasesSlot(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		calls.Add(1)
		if request.Header.Get("Accept") == "application/json" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"resp_after_stream"}`)
			return
		}
		if request.Header.Get("Accept") != "text/event-stream" {
			t.Errorf("Accept = %q", request.Header.Get("Accept"))
		}
		var fields map[string]json.RawMessage
		if err := json.NewDecoder(request.Body).Decode(&fields); err != nil {
			t.Errorf("decode request: %v", err)
		}
		if len(fields) != 4 || string(fields["stream"]) != "true" || string(fields["store"]) != "false" {
			t.Errorf("upstream request fields = %v", fields)
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("X-Request-Id", "req_stream_fake")
		_, _ = io.WriteString(w, "event: response.created\r\n"+
			"data: {\"type\":\"response.created\",\"sequence_number\":0}\r\n\r\n"+
			"event: response.output_text.delta\n"+
			"data: {\"type\":\"response.output_text.delta\",\n"+
			"data: \"sequence_number\":1,\"delta\":\"hello\"}\n\n"+
			"event: response.completed\n"+
			"data: {\"type\":\"response.completed\",\"sequence_number\":2}\n\n")
	}))
	defer server.Close()

	options := DefaultClientOptions()
	options.MaxInflight = 1
	client := newTestClient(t, server.URL, options)
	response, err := client.CreateStream(context.Background(), Request{Model: "fake-model", Input: "hello"})
	if err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	if response.StatusCode != http.StatusOK || response.Events == nil || response.JSONBody != nil ||
		response.Header.Get("X-Request-Id") != "req_stream_fake" {
		t.Fatalf("stream response = %+v", response)
	}
	if _, err := client.CreateJSON(context.Background(), Request{Model: "fake-model", Input: "while held"}); !errors.Is(err, ErrFastLaneFull) {
		t.Fatalf("CreateJSON while stream held = %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("upstream calls while stream held = %d, want 1", calls.Load())
	}

	var output bytes.Buffer
	flushes := 0
	stats, err := response.Events.Relay(&output, func() { flushes++ })
	if err != nil {
		t.Fatalf("Relay: %v", err)
	}
	want := "event: response.created\n" +
		"data: {\"type\":\"response.created\",\"sequence_number\":0}\n\n" +
		"event: response.output_text.delta\n" +
		"data: {\"type\":\"response.output_text.delta\",\"sequence_number\":1,\"delta\":\"hello\"}\n\n" +
		"event: response.completed\n" +
		"data: {\"type\":\"response.completed\",\"sequence_number\":2}\n\n"
	if output.String() != want || flushes != 3 || stats.Events != 3 || stats.Bytes != int64(len(want)) {
		t.Fatalf("relay = %q, flushes=%d, stats=%+v", output.String(), flushes, stats)
	}
	if _, err := client.CreateJSON(context.Background(), Request{Model: "fake-model", Input: "after"}); err != nil {
		t.Fatalf("CreateJSON after stream: %v", err)
	}
}

func TestClientCreateStreamRejectsMissingTerminalEvent(t *testing.T) {
	tests := map[string]string{
		"empty":       "",
		"nonterminal": "event: response.created\ndata: {\"type\":\"response.created\"}\n\n",
	}
	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, body)
			}))
			defer server.Close()
			client := newTestClient(t, server.URL, DefaultClientOptions())
			response, err := client.CreateStream(context.Background(), Request{Model: "fake-model", Input: "hello"})
			if err != nil {
				t.Fatalf("CreateStream: %v", err)
			}
			_, err = response.Events.Relay(io.Discard, func() {})
			if !errors.Is(err, ErrInvalidStreamEvent) {
				t.Fatalf("Relay error = %v, want ErrInvalidStreamEvent", err)
			}
		})
	}
}

func TestClientCreateStreamReturnsBoundedJSONForUpstreamHTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "3")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":{"type":"rate_limit_error"}}`)
	}))
	defer server.Close()

	client := newTestClient(t, server.URL, DefaultClientOptions())
	response, err := client.CreateStream(context.Background(), Request{Model: "fake-model", Input: "hello"})
	if err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	if response.StatusCode != http.StatusTooManyRequests || response.Events != nil || !json.Valid(response.JSONBody) ||
		response.Header.Get("Retry-After") != "3" {
		t.Fatalf("error response = %+v", response)
	}
}

func TestClientCreateStreamCloseCancelsUpstreamAndReleasesSlot(t *testing.T) {
	canceled := make(chan struct{})
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if calls.Add(1) > 1 {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "event: response.completed\ndata: {\"type\":\"response.completed\"}\n\n")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-request.Context().Done()
		close(canceled)
	}))
	defer server.Close()

	options := DefaultClientOptions()
	options.MaxInflight = 1
	client := newTestClient(t, server.URL, options)
	response, err := client.CreateStream(context.Background(), Request{Model: "fake-model", Input: "cancel"})
	if err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	if err := response.Events.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := response.Events.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("stream close did not cancel fake upstream")
	}
	second, err := client.CreateStream(context.Background(), Request{Model: "fake-model", Input: "after"})
	if err != nil {
		t.Fatalf("CreateStream after close: %v", err)
	}
	defer second.Events.Close()
}

func TestClientCreateStreamRelayPropagatesParentCancellation(t *testing.T) {
	canceledUpstream := make(chan struct{})
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		if calls.Add(1) > 1 {
			_, _ = io.WriteString(w, "event: response.completed\ndata: {\"type\":\"response.completed\"}\n\n")
			return
		}
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-request.Context().Done()
		close(canceledUpstream)
	}))
	defer server.Close()

	options := DefaultClientOptions()
	options.MaxInflight = 1
	client := newTestClient(t, server.URL, options)
	ctx, cancel := context.WithCancel(context.Background())
	response, err := client.CreateStream(ctx, Request{Model: "fake-model", Input: "cancel relay"})
	if err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	relayDone := make(chan error, 1)
	go func() {
		_, err := response.Events.Relay(io.Discard, func() {})
		relayDone <- err
	}()
	cancel()
	if err := <-relayDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("Relay error = %v, want context cancellation", err)
	}
	select {
	case <-canceledUpstream:
	case <-time.After(time.Second):
		t.Fatal("parent cancellation did not reach fake upstream")
	}
	second, err := client.CreateStream(context.Background(), Request{Model: "fake-model", Input: "after cancel"})
	if err != nil {
		t.Fatalf("CreateStream after cancellation: %v", err)
	}
	if _, err := second.Events.Relay(io.Discard, func() {}); err != nil {
		t.Fatalf("Relay after cancellation: %v", err)
	}
}

func TestClientCreateStreamRejectsOversizedOrMalformedEvents(t *testing.T) {
	tests := []struct {
		name string
		body string
		want error
	}{
		{name: "oversized", body: "event: response.created\ndata: " + strings.Repeat("x", 5000) + "\n\n", want: ErrStreamEventTooLarge},
		{name: "missing data", body: "event: response.created\n\n", want: ErrInvalidStreamEvent},
		{name: "invalid JSON", body: "event: response.created\ndata: {\n\n", want: ErrInvalidStreamEvent},
		{name: "type mismatch", body: "event: response.created\ndata: {\"type\":\"response.completed\"}\n\n", want: ErrInvalidStreamEvent},
		{name: "unknown SSE field", body: "retry: 10\ndata: {\"type\":\"response.created\"}\n\n", want: ErrInvalidStreamEvent},
		{name: "incomplete event", body: "event: response.created\ndata: {\"type\":\"response.created\"}", want: ErrInvalidStreamEvent},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, test.body)
			}))
			defer server.Close()
			options := DefaultClientOptions()
			options.MaxEventBytes = 4096
			client := newTestClient(t, server.URL, options)
			response, err := client.CreateStream(context.Background(), Request{Model: "fake-model", Input: "hello"})
			if err != nil {
				t.Fatalf("CreateStream: %v", err)
			}
			_, err = response.Events.Next()
			if !errors.Is(err, test.want) {
				t.Fatalf("Next error = %v, want %v", err, test.want)
			}
			if containsAny(err.Error(), test.body, server.URL, fakeCredential) {
				t.Fatalf("classified event error leaked content: %q", err)
			}
		})
	}
}

func TestClientCreateStreamRejectsWrongSuccessContentType(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{}`)
	}))
	defer server.Close()
	client := newTestClient(t, server.URL, DefaultClientOptions())
	_, err := client.CreateStream(context.Background(), Request{Model: "fake-model", Input: "hello"})
	if !errors.Is(err, ErrInvalidUpstreamResponse) {
		t.Fatalf("CreateStream error = %v", err)
	}
}

package responses

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientHoldsTwoHundredRequestsAndRejectsTwoHundredFirst(t *testing.T) {
	const admitted = 200

	arrivals := make(chan time.Time, admitted+1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		calls.Add(1)
		arrivals <- time.Now()
		select {
		case <-request.Context().Done():
			return
		case <-release:
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"resp_certificate","object":"response","status":"completed"}`)
	}))
	defer server.Close()

	options := DefaultClientOptions()
	options.MaxInflight = admitted
	options.RequestTimeout = 10 * time.Second
	client := newTestClient(t, server.URL, options)

	type result struct {
		status int
		err    error
	}
	results := make(chan result, admitted)
	start := make(chan struct{})
	var ready sync.WaitGroup
	ready.Add(admitted)
	for range admitted {
		go func() {
			ready.Done()
			<-start
			response, err := client.CreateJSON(context.Background(), Request{
				Model: "fake-model", Input: "hold this direct response",
			})
			results <- result{status: response.StatusCode, err: err}
		}()
	}
	ready.Wait()
	started := time.Now()
	close(start)

	arrivalLatency := make([]time.Duration, 0, admitted)
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for len(arrivalLatency) < admitted {
		select {
		case arrived := <-arrivals:
			arrivalLatency = append(arrivalLatency, arrived.Sub(started))
		case <-deadline.C:
			t.Fatalf("fake upstream arrivals = %d/%d", len(arrivalLatency), admitted)
		}
	}

	overloadContext, cancelOverload := context.WithTimeout(context.Background(), time.Second)
	overloadStarted := time.Now()
	_, overloadError := client.CreateJSON(overloadContext, Request{
		Model: "fake-model", Input: "request two hundred and one",
	})
	overloadLatency := time.Since(overloadStarted)
	cancelOverload()
	if !errors.Is(overloadError, ErrFastLaneFull) {
		t.Fatalf("request 201 error = %v, want ErrFastLaneFull", overloadError)
	}
	if overloadLatency > 250*time.Millisecond {
		t.Fatalf("request 201 rejection latency = %v, want <= 250ms", overloadLatency)
	}
	if got := calls.Load(); got != admitted {
		t.Fatalf("fake upstream calls while held = %d, want %d", got, admitted)
	}

	sort.Slice(arrivalLatency, func(i, j int) bool { return arrivalLatency[i] < arrivalLatency[j] })
	p95 := arrivalLatency[189]
	maximum := arrivalLatency[len(arrivalLatency)-1]
	if p95 > 250*time.Millisecond || maximum > time.Second {
		t.Fatalf("admit-to-upstream latency p95=%v max=%v, want <=250ms/<=1s", p95, maximum)
	}

	releaseAll()
	for range admitted {
		completed := <-results
		if completed.err != nil || completed.status != http.StatusOK {
			t.Fatalf("admitted response = status %d, error %v", completed.status, completed.err)
		}
	}
	if got := calls.Load(); got != admitted {
		t.Fatalf("final fake upstream calls = %d, want exactly %d", got, admitted)
	}
	t.Logf("200-client direct JSON gate: admitted=%d p95=%v max=%v overload=%v calls=%d",
		admitted, p95, maximum, overloadLatency, calls.Load())
}

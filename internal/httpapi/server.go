package httpapi

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/zfusx/hecaton/internal/capacity"
	"github.com/zfusx/hecaton/internal/domain"
	"github.com/zfusx/hecaton/internal/responses"
	"github.com/zfusx/hecaton/internal/service"
	"github.com/zfusx/hecaton/internal/store"
)

type Options struct {
	GatewayToken      string
	PromptMaxBytes    int64
	ResponsesUpstream responses.Upstream
	Capacity          capacity.Input
	Logger            *log.Logger
}

type Server struct {
	manager           *service.Manager
	opts              Options
	handler           http.Handler
	responsesDraining atomic.Bool
}

func New(manager *service.Manager, opts Options) *Server {
	server := &Server{manager: manager, opts: opts}
	if server.opts.Logger == nil {
		server.opts.Logger = log.Default()
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", server.health)
	mux.HandleFunc("GET /readyz", server.ready)
	mux.Handle("POST /v1/jobs", server.authorize(http.HandlerFunc(server.submit)))
	mux.Handle("POST /v1/responses", server.authorizeResponses(http.HandlerFunc(server.createResponse)))
	mux.Handle("GET /v1/jobs/{id}", server.authorize(http.HandlerFunc(server.getJob)))
	mux.Handle("DELETE /v1/jobs/{id}", server.authorize(http.HandlerFunc(server.cancelJob)))
	mux.Handle("GET /v1/jobs/{id}/events", server.authorize(http.HandlerFunc(server.events)))
	mux.Handle("GET /v1/capacity", server.authorize(http.HandlerFunc(server.capacity)))
	mux.Handle("GET /metrics", server.authorize(http.HandlerFunc(server.metrics)))
	server.handler = securityHeaders(mux)
	return server
}

func (s *Server) Handler() http.Handler {
	return s.handler
}

// BeginShutdown closes direct-lane admission before HTTP draining starts.
// Active calls are canceled by their server request contexts.
func (s *Server) BeginShutdown() {
	s.responsesDraining.Store(true)
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) ready(w http.ResponseWriter, _ *http.Request) {
	if s.opts.ResponsesUpstream != nil && s.responsesDraining.Load() {
		writeError(w, http.StatusServiceUnavailable, "not_ready", "service is not ready")
		return
	}
	if err := s.manager.Ready(); err != nil {
		s.opts.Logger.Printf("readiness failed: %v", err)
		writeError(w, http.StatusServiceUnavailable, "not_ready", "service is not ready")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) submit(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, s.opts.PromptMaxBytes+8192)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var request domain.SubmitRequest
	if err := decoder.Decode(&request); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", "request body is too large")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must be valid JSON")
		return
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must contain one JSON object")
		return
	}
	headerKey := r.Header.Get("Idempotency-Key")
	if headerKey != "" && request.IdempotencyKey != "" && headerKey != request.IdempotencyKey {
		writeError(w, http.StatusBadRequest, "idempotency_mismatch", "idempotency key header and body differ")
		return
	}
	if headerKey != "" {
		request.IdempotencyKey = headerKey
	}
	job, created, err := s.manager.Submit(request)
	if err != nil {
		s.writeServiceError(w, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusAccepted
	}
	writeJSON(w, status, job)
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	job, err := s.manager.Get(r.PathValue("id"))
	if err != nil {
		s.writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) cancelJob(w http.ResponseWriter, r *http.Request) {
	job, terminal, err := s.manager.Cancel(r.PathValue("id"))
	if err != nil {
		s.writeServiceError(w, err)
		return
	}
	status := http.StatusAccepted
	if terminal {
		status = http.StatusOK
	}
	writeJSON(w, status, job)
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	after, err := parseAfter(r.URL.Query().Get("after"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_after", "after must be a nonnegative integer")
		return
	}
	job, err := s.manager.Get(r.PathValue("id"))
	if err != nil {
		s.writeServiceError(w, err)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming_unavailable", "streaming is unavailable")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	live, unsubscribe := s.manager.Subscribe(job.ID)
	defer unsubscribe()
	last := after
	replay := func() error {
		events, eventsErr := s.manager.EventsAfter(job.ID, last)
		if eventsErr != nil {
			return eventsErr
		}
		for _, event := range events {
			if event.Seq <= last {
				continue
			}
			if writeErr := writeSSE(w, event); writeErr != nil {
				return writeErr
			}
			last = event.Seq
		}
		flusher.Flush()
		return nil
	}
	if err := replay(); err != nil {
		return
	}
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		current, getErr := s.manager.Get(job.ID)
		if getErr != nil || current.Status.Terminal() && last >= current.EventCount {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case event := <-live:
			if event.Seq > last {
				if err := writeSSE(w, event); err != nil {
					return
				}
				last = event.Seq
				flusher.Flush()
			}
		case <-ticker.C:
			if err := replay(); err != nil {
				return
			}
			_, _ = io.WriteString(w, ": keepalive\n\n")
			flusher.Flush()
		}
	}
}

func (s *Server) capacity(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, capacity.Calculate(s.opts.Capacity))
}

func (s *Server) metrics(w http.ResponseWriter, _ *http.Request) {
	counters := s.manager.Counters()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w,
		"codex_gateway_jobs_submitted_total %d\n"+
			"codex_gateway_jobs_succeeded_total %d\n"+
			"codex_gateway_jobs_failed_total %d\n"+
			"codex_gateway_jobs_canceled_total %d\n"+
			"codex_gateway_jobs_rejected_total %d\n"+
			"codex_gateway_jobs_running %d\n"+
			"codex_gateway_queue_depth %d\n"+
			"codex_gateway_worker_slots %d\n",
		counters.Submitted, counters.Succeeded, counters.Failed, counters.Canceled,
		counters.Rejected, counters.Running, counters.QueueDepth, counters.WorkerSlots,
	)
}

func (s *Server) authorize(next http.Handler) http.Handler {
	if s.opts.GatewayToken == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		valid := ok && strings.EqualFold(scheme, "Bearer") && len(token) == len(s.opts.GatewayToken) &&
			subtle.ConstantTimeCompare([]byte(token), []byte(s.opts.GatewayToken)) == 1
		if !valid {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "unauthorized", "valid bearer authentication is required")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) writeServiceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "job_not_found", "job was not found")
	case errors.Is(err, store.ErrIdempotencyConflict):
		writeError(w, http.StatusConflict, "idempotency_conflict", "idempotency key was used for another request")
	case errors.Is(err, service.ErrQueueFull):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "queue_full", "job queue is full")
	case errors.Is(err, service.ErrInvalidRequest):
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
	default:
		s.opts.Logger.Printf("request failed: %v", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "internal service error")
	}
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'none'")
		next.ServeHTTP(w, r)
	})
}

func parseAfter(value string) (uint64, error) {
	if value == "" {
		return 0, nil
	}
	return strconv.ParseUint(value, 10, 64)
}

func writeSSE(w io.Writer, event domain.Event) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", event.Seq, event.Type, payload)
	return err
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]string{"error": message, "code": code})
}

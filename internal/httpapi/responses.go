package httpapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/zfusx/hecaton/internal/domain"
	directresponses "github.com/zfusx/hecaton/internal/responses"
	"github.com/zfusx/hecaton/internal/service"
	"github.com/zfusx/hecaton/internal/store"
)

const responsePollInterval = 100 * time.Millisecond

const (
	responsesLaneHeader  = "X-Hecaton-Execution-Lane"
	responsesLaneDirect  = "direct"
	responsesLaneDurable = "durable"
)

type createResponseRequest struct {
	Model  string
	Input  string
	Stream bool
}

type responsesError struct {
	Error responsesErrorDetail `json:"error"`
}

type responsesErrorDetail struct {
	Message string  `json:"message"`
	Type    string  `json:"type"`
	Param   *string `json:"param"`
	Code    string  `json:"code"`
}

type responseObject struct {
	ID                 string               `json:"id"`
	Object             string               `json:"object"`
	CreatedAt          int64                `json:"created_at"`
	CompletedAt        *int64               `json:"completed_at,omitempty"`
	Status             string               `json:"status"`
	Error              *responseFailure     `json:"error"`
	IncompleteDetails  any                  `json:"incomplete_details"`
	Instructions       any                  `json:"instructions"`
	MaxOutputTokens    any                  `json:"max_output_tokens"`
	Model              string               `json:"model"`
	Output             []responseOutputItem `json:"output"`
	ParallelToolCalls  bool                 `json:"parallel_tool_calls"`
	PreviousResponseID any                  `json:"previous_response_id"`
	Reasoning          responseReasoning    `json:"reasoning"`
	Store              bool                 `json:"store"`
	Temperature        float64              `json:"temperature"`
	Text               responseText         `json:"text"`
	ToolChoice         string               `json:"tool_choice"`
	Tools              []any                `json:"tools"`
	TopP               float64              `json:"top_p"`
	Truncation         string               `json:"truncation"`
	Usage              any                  `json:"usage"`
	User               any                  `json:"user"`
	Metadata           map[string]string    `json:"metadata"`
}

type responseFailure struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type responseReasoning struct {
	Effort  any `json:"effort"`
	Summary any `json:"summary"`
}

type responseText struct {
	Format responseTextFormat `json:"format"`
}

type responseTextFormat struct {
	Type string `json:"type"`
}

type responseOutputItem struct {
	ID      string               `json:"id"`
	Type    string               `json:"type"`
	Status  string               `json:"status"`
	Role    string               `json:"role"`
	Content []responseOutputText `json:"content"`
}

type responseOutputText struct {
	Type        string `json:"type"`
	Text        string `json:"text"`
	Annotations []any  `json:"annotations"`
}

type responseEventWriter struct {
	w       io.Writer
	flusher http.Flusher
	seq     uint64
}

func (s *Server) createResponse(w http.ResponseWriter, r *http.Request) {
	request, ok := s.decodeResponseRequest(w, r)
	if !ok {
		return
	}
	if request.Stream {
		if _, ok := w.(http.Flusher); !ok {
			writeResponsesError(w, http.StatusInternalServerError, "server_error", nil,
				"streaming_unavailable", "Streaming is unavailable.")
			return
		}
	}
	if s.responseLane(r) == responsesLaneDirect {
		if s.responsesDraining.Load() {
			writeResponsesError(w, http.StatusServiceUnavailable, "server_error", nil,
				"service_unavailable", "Service is shutting down.")
			return
		}
		s.createDirectResponse(w, r, request)
		return
	}

	job, _, err := s.manager.Submit(domain.SubmitRequest{
		Prompt: request.Input, Model: request.Model, Sandbox: "workspace-write",
		IdempotencyKey: r.Header.Get("Idempotency-Key"),
	})
	if err != nil {
		s.writeResponsesServiceError(w, err)
		return
	}
	if request.Stream {
		s.streamResponse(w, r, job)
		return
	}

	job, err = s.waitForResponse(r.Context(), job, nil)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			s.opts.Logger.Printf("wait for response failed: %v", err)
			writeResponsesError(w, http.StatusInternalServerError, "server_error", nil,
				"internal_error", "Internal service error.")
		}
		return
	}
	writeJSON(w, http.StatusOK, responseFromJob(job))
}

func (s *Server) createDirectResponse(w http.ResponseWriter, r *http.Request, request createResponseRequest) {
	upstreamRequest := directresponses.Request{Model: request.Model, Input: request.Input}
	if !request.Stream {
		response, err := s.opts.ResponsesUpstream.CreateJSON(r.Context(), upstreamRequest)
		if err != nil {
			s.writeDirectResponsesError(w, err)
			return
		}
		if !validUpstreamJSONResponse(response.StatusCode, response.Body) {
			s.writeDirectResponsesError(w, directresponses.ErrInvalidUpstreamResponse)
			return
		}
		copyResponseHeaders(w.Header(), response.Header)
		w.WriteHeader(response.StatusCode)
		_, _ = w.Write(response.Body)
		return
	}

	response, err := s.opts.ResponsesUpstream.CreateStream(r.Context(), upstreamRequest)
	if err != nil {
		s.writeDirectResponsesError(w, err)
		return
	}
	if response.Events == nil {
		if response.StatusCode >= 200 && response.StatusCode < 300 ||
			!validUpstreamJSONResponse(response.StatusCode, response.JSONBody) {
			s.writeDirectResponsesError(w, directresponses.ErrInvalidUpstreamResponse)
			return
		}
		copyResponseHeaders(w.Header(), response.Header)
		w.WriteHeader(response.StatusCode)
		_, _ = w.Write(response.JSONBody)
		return
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 || len(response.JSONBody) != 0 {
		_ = response.Events.Close()
		s.writeDirectResponsesError(w, directresponses.ErrInvalidUpstreamResponse)
		return
	}

	flusher := w.(http.Flusher)
	copyResponseHeaders(w.Header(), response.Header)
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(response.StatusCode)
	flusher.Flush()
	if _, err := response.Events.Relay(w, flusher.Flush); err != nil && !errors.Is(err, context.Canceled) {
		s.opts.Logger.Printf("direct Responses stream relay failed")
	}
}

func validUpstreamJSONResponse(status int, body json.RawMessage) bool {
	return status >= 200 && status <= 599 && len(body) > 0 && json.Valid(body)
}

func copyResponseHeaders(target, source http.Header) {
	for name, values := range source {
		if !allowedDirectResponseHeader(name) {
			continue
		}
		for _, value := range values {
			target.Add(name, value)
		}
	}
}

func allowedDirectResponseHeader(name string) bool {
	switch http.CanonicalHeaderKey(name) {
	case "Content-Type", "Openai-Processing-Ms", "Retry-After", "X-Request-Id",
		"X-Ratelimit-Limit-Requests", "X-Ratelimit-Limit-Tokens",
		"X-Ratelimit-Remaining-Requests", "X-Ratelimit-Remaining-Tokens",
		"X-Ratelimit-Reset-Requests", "X-Ratelimit-Reset-Tokens":
		return true
	default:
		return false
	}
}

func (s *Server) decodeResponseRequest(w http.ResponseWriter, r *http.Request) (createResponseRequest, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, s.opts.PromptMaxBytes+8192)
	decoder := json.NewDecoder(r.Body)
	var fields map[string]json.RawMessage
	if err := decoder.Decode(&fields); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeResponsesError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", nil,
				"request_too_large", "Request body is too large.")
			return createResponseRequest{}, false
		}
		writeResponsesError(w, http.StatusBadRequest, "invalid_request_error", nil,
			"invalid_json", "Request body must be valid JSON.")
		return createResponseRequest{}, false
	}
	if fields == nil {
		writeResponsesError(w, http.StatusBadRequest, "invalid_request_error", nil,
			"invalid_json", "Request body must contain one JSON object.")
		return createResponseRequest{}, false
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeResponsesError(w, http.StatusBadRequest, "invalid_request_error", nil,
			"invalid_json", "Request body must contain one JSON object.")
		return createResponseRequest{}, false
	}

	allowed := map[string]struct{}{"model": {}, "input": {}, "stream": {}}
	unsupported := make([]string, 0)
	for field := range fields {
		if _, ok := allowed[field]; !ok {
			unsupported = append(unsupported, field)
		}
	}
	if len(unsupported) > 0 {
		sort.Strings(unsupported)
		param := unsupported[0]
		writeResponsesError(w, http.StatusBadRequest, "invalid_request_error", &param,
			"unsupported_parameter", fmt.Sprintf("Unsupported parameter: '%s'.", param))
		return createResponseRequest{}, false
	}

	request := createResponseRequest{}
	if !decodeRequiredString(w, fields, "model", &request.Model) ||
		!decodeRequiredString(w, fields, "input", &request.Input) {
		return createResponseRequest{}, false
	}
	if strings.TrimSpace(request.Model) == "" {
		param := "model"
		writeResponsesError(w, http.StatusBadRequest, "invalid_request_error", &param,
			"invalid_value", "Invalid value for 'model'.")
		return createResponseRequest{}, false
	}
	if strings.TrimSpace(request.Input) == "" {
		param := "input"
		writeResponsesError(w, http.StatusBadRequest, "invalid_request_error", &param,
			"invalid_value", "Invalid value for 'input'.")
		return createResponseRequest{}, false
	}
	if raw, exists := fields["stream"]; exists {
		if string(raw) == "null" || json.Unmarshal(raw, &request.Stream) != nil {
			param := "stream"
			writeResponsesError(w, http.StatusBadRequest, "invalid_request_error", &param,
				"invalid_type", "Invalid type for 'stream': expected a boolean.")
			return createResponseRequest{}, false
		}
	}
	return request, true
}

func decodeRequiredString(w http.ResponseWriter, fields map[string]json.RawMessage, name string, target *string) bool {
	raw, exists := fields[name]
	if !exists {
		writeResponsesError(w, http.StatusBadRequest, "invalid_request_error", &name,
			"required_parameter", fmt.Sprintf("Missing required parameter: '%s'.", name))
		return false
	}
	if string(raw) == "null" || json.Unmarshal(raw, target) != nil {
		writeResponsesError(w, http.StatusBadRequest, "invalid_request_error", &name,
			"invalid_type", fmt.Sprintf("Invalid type for '%s': expected a string.", name))
		return false
	}
	return true
}

func (s *Server) streamResponse(w http.ResponseWriter, r *http.Request, job domain.Job) {
	flusher := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	stream := &responseEventWriter{w: w, flusher: flusher}
	if err := stream.send("response.created", map[string]any{"response": responseFromJob(job)}); err != nil {
		return
	}
	inProgressSent := job.Status == domain.StatusRunning
	if inProgressSent {
		if err := stream.send("response.in_progress", map[string]any{"response": responseFromJob(job)}); err != nil {
			return
		}
	}
	job, err := s.waitForResponse(r.Context(), job, func(current domain.Job) error {
		if current.Status == domain.StatusRunning && !inProgressSent {
			inProgressSent = true
			return stream.send("response.in_progress", map[string]any{"response": responseFromJob(current)})
		}
		return nil
	})
	if err != nil {
		return
	}
	if job.Status != domain.StatusSucceeded {
		_ = stream.send("response.failed", map[string]any{"response": responseFromJob(job)})
		return
	}

	itemID := "msg_" + job.ID
	addedItem := responseOutputItem{ID: itemID, Type: "message", Status: "in_progress", Role: "assistant", Content: []responseOutputText{}}
	part := responseOutputText{Type: "output_text", Text: "", Annotations: []any{}}
	if err := stream.send("response.output_item.added", map[string]any{"output_index": 0, "item": addedItem}); err != nil {
		return
	}
	if err := stream.send("response.content_part.added", map[string]any{
		"item_id": itemID, "output_index": 0, "content_index": 0, "part": part,
	}); err != nil {
		return
	}
	if err := stream.send("response.output_text.delta", map[string]any{
		"item_id": itemID, "output_index": 0, "content_index": 0, "delta": job.Result,
	}); err != nil {
		return
	}
	if err := stream.send("response.output_text.done", map[string]any{
		"item_id": itemID, "output_index": 0, "content_index": 0, "text": job.Result,
	}); err != nil {
		return
	}
	part.Text = job.Result
	if err := stream.send("response.content_part.done", map[string]any{
		"item_id": itemID, "output_index": 0, "content_index": 0, "part": part,
	}); err != nil {
		return
	}
	doneItem := responseMessage(job)
	if err := stream.send("response.output_item.done", map[string]any{"output_index": 0, "item": doneItem}); err != nil {
		return
	}
	_ = stream.send("response.completed", map[string]any{"response": responseFromJob(job)})
}

func (s *Server) waitForResponse(ctx context.Context, job domain.Job, observe func(domain.Job) error) (domain.Job, error) {
	if job.Status.Terminal() {
		return job, nil
	}
	live, unsubscribe := s.manager.Subscribe(job.ID)
	defer unsubscribe()
	ticker := time.NewTicker(responsePollInterval)
	defer ticker.Stop()
	lastStatus := job.Status
	for {
		select {
		case <-ctx.Done():
			return domain.Job{}, ctx.Err()
		case <-live:
		case <-ticker.C:
		}
		current, err := s.manager.Get(job.ID)
		if err != nil {
			return domain.Job{}, err
		}
		if current.Status != lastStatus && observe != nil {
			if err := observe(current); err != nil {
				return domain.Job{}, err
			}
		}
		lastStatus = current.Status
		if current.Status.Terminal() {
			return current, nil
		}
	}
}

func responseFromJob(job domain.Job) responseObject {
	response := responseObject{
		ID: "resp_" + job.ID, Object: "response", CreatedAt: job.CreatedAt.Unix(), Status: responseStatus(job.Status),
		Model: job.Model, Output: []responseOutputItem{}, ParallelToolCalls: false,
		Reasoning: responseReasoning{}, Store: true, Temperature: 1,
		Text: responseText{Format: responseTextFormat{Type: "text"}}, ToolChoice: "none",
		Tools: []any{}, TopP: 1, Truncation: "disabled", Metadata: map[string]string{},
	}
	if job.FinishedAt != nil {
		completedAt := job.FinishedAt.Unix()
		response.CompletedAt = &completedAt
	}
	switch job.Status {
	case domain.StatusSucceeded:
		response.Output = append(response.Output, responseMessage(job))
	case domain.StatusFailed:
		message := job.Error
		if message == "" {
			message = "The response failed."
		}
		response.Error = &responseFailure{Code: "server_error", Message: message}
	case domain.StatusCanceled:
		response.Error = &responseFailure{Code: "canceled", Message: "The response was canceled."}
	}
	return response
}

func responseMessage(job domain.Job) responseOutputItem {
	return responseOutputItem{
		ID: "msg_" + job.ID, Type: "message", Status: "completed", Role: "assistant",
		Content: []responseOutputText{{Type: "output_text", Text: job.Result, Annotations: []any{}}},
	}
}

func responseStatus(status domain.Status) string {
	switch status {
	case domain.StatusRunning:
		return "in_progress"
	case domain.StatusSucceeded:
		return "completed"
	case domain.StatusCanceled:
		return "cancelled"
	default:
		return string(status)
	}
}

func (w *responseEventWriter) send(eventType string, fields map[string]any) error {
	w.seq++
	fields["type"] = eventType
	fields["sequence_number"] = w.seq
	payload, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w.w, "event: %s\ndata: %s\n\n", eventType, payload); err != nil {
		return err
	}
	w.flusher.Flush()
	return nil
}

func (s *Server) authorizeResponses(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(responsesLaneHeader, s.responseLane(r))
		if s.opts.GatewayToken == "" {
			next.ServeHTTP(w, r)
			return
		}
		scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		valid := ok && strings.EqualFold(scheme, "Bearer") && len(token) == len(s.opts.GatewayToken) &&
			subtle.ConstantTimeCompare([]byte(token), []byte(s.opts.GatewayToken)) == 1
		if !valid {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeResponsesError(w, http.StatusUnauthorized, "authentication_error", nil,
				"invalid_api_key", "Invalid bearer authentication.")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) responseLane(r *http.Request) string {
	if s.opts.ResponsesUpstream != nil && r.Header.Get("Idempotency-Key") == "" {
		return responsesLaneDirect
	}
	return responsesLaneDurable
}

func (s *Server) writeDirectResponsesError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, context.Canceled):
		if s.responsesDraining.Load() {
			writeResponsesError(w, http.StatusServiceUnavailable, "server_error", nil,
				"service_unavailable", "Service is shutting down.")
		}
		return
	case errors.Is(err, directresponses.ErrFastLaneFull):
		w.Header().Set("Retry-After", "1")
		writeResponsesError(w, http.StatusTooManyRequests, "rate_limit_error", nil,
			"fast_lane_full", "Direct response capacity is full.")
	case errors.Is(err, directresponses.ErrUpstreamUnavailable):
		writeResponsesError(w, http.StatusBadGateway, "server_error", nil,
			"upstream_unavailable", "Upstream service is unavailable.")
	case errors.Is(err, directresponses.ErrUpstreamTimeout):
		writeResponsesError(w, http.StatusGatewayTimeout, "server_error", nil,
			"upstream_timeout", "Upstream service timed out.")
	case errors.Is(err, directresponses.ErrResponseTooLarge):
		writeResponsesError(w, http.StatusBadGateway, "server_error", nil,
			"upstream_response_too_large", "Upstream response is too large.")
	case errors.Is(err, directresponses.ErrInvalidUpstreamResponse):
		writeResponsesError(w, http.StatusBadGateway, "server_error", nil,
			"invalid_upstream_response", "Upstream response is invalid.")
	case errors.Is(err, directresponses.ErrInvalidRequest):
		writeResponsesError(w, http.StatusBadRequest, "invalid_request_error", nil,
			"invalid_value", "Invalid direct response request.")
	default:
		s.opts.Logger.Printf("direct Responses request failed")
		writeResponsesError(w, http.StatusInternalServerError, "server_error", nil,
			"internal_error", "Internal service error.")
	}
}

func (s *Server) writeResponsesServiceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrIdempotencyConflict):
		writeResponsesError(w, http.StatusConflict, "invalid_request_error", nil,
			"idempotency_conflict", "Idempotency key was used for another request.")
	case errors.Is(err, service.ErrQueueFull):
		w.Header().Set("Retry-After", "1")
		writeResponsesError(w, http.StatusTooManyRequests, "rate_limit_error", nil,
			"queue_full", "Job queue is full.")
	case errors.Is(err, service.ErrInvalidRequest):
		param := "input"
		message := "Invalid value for 'input'."
		if strings.Contains(err.Error(), "model") {
			param = "model"
			message = "Invalid value for 'model'."
		} else if strings.Contains(err.Error(), "idempotency") {
			param = "Idempotency-Key"
			message = "Invalid Idempotency-Key header."
		}
		writeResponsesError(w, http.StatusBadRequest, "invalid_request_error", &param,
			"invalid_value", message)
	default:
		s.opts.Logger.Printf("responses request failed: %v", err)
		writeResponsesError(w, http.StatusInternalServerError, "server_error", nil,
			"internal_error", "Internal service error.")
	}
}

func writeResponsesError(w http.ResponseWriter, status int, errorType string, param *string, code, message string) {
	writeJSON(w, status, responsesError{Error: responsesErrorDetail{
		Message: message, Type: errorType, Param: param, Code: code,
	}})
}

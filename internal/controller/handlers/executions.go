package handlers

import (
	"context"
	"encoding/json"
	"jobplane/internal/controller/middleware"
	"jobplane/internal/store"
	"jobplane/pkg/api"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// GetExecution handles GET /executions/{id}.
// Returns the current status and result of a job run.
func (h *Handlers) GetExecution(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	executionIDStr := r.PathValue("id")
	executionID, err := uuid.Parse(executionIDStr)
	if err != nil {
		h.httpError(w, "Invalid execution id", http.StatusBadRequest)
		return
	}

	tenantID, ok := middleware.TenantIDFromContext(ctx)
	if !ok {
		h.httpError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	execution, err := h.store.GetExecutionByID(ctx, executionID)
	if err != nil || execution.TenantID != tenantID {
		h.httpError(w, "Execution not found", http.StatusNotFound)
		return
	}

	executionResponse := &api.ExecutionResponse{
		ID:          execution.ID.String(),
		Status:      string(execution.Status),
		Priority:    execution.Priority,
		Attempt:     execution.Attempt,
		ScheduledAt: execution.ScheduledAt,
		StartedAt:   execution.StartedAt,
		CompletedAt: execution.CompletedAt,
		ExitCode:    execution.ExitCode,
		Error:       execution.ErrorMessage,
		Result:      execution.Result,
		CallbackURL: execution.CallbackURL,
	}

	if execution.CallbackStatus != nil {
		executionResponse.CallbackStatus = *execution.CallbackStatus
	}

	h.respondJson(w, http.StatusOK, executionResponse)
}

// GetDQLExecutions handles GET /executions/dlq.
// Returns a list of executions that failed to be processed.
func (h *Handlers) GetDQLExecutions(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tenantID, ok := middleware.TenantIDFromContext(ctx)
	if !ok {
		h.httpError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	query := r.URL.Query()
	limit := 20 // default limit
	if l := query.Get("limit"); l != "" {
		if parsed, err := strconv.Atoi(l); err == nil && parsed > 0 && parsed <= 10000 {
			limit = parsed
		}
	}

	offset := 0
	if o := query.Get("offset"); o != "" {
		if parsed, err := strconv.Atoi(o); err == nil {
			offset = parsed
		}
	}

	executions, err := h.store.ListDLQ(ctx, tenantID, limit, offset)
	if err != nil {
		h.httpError(w, "Failed to list DLQ executions", http.StatusInternalServerError)
		return
	}

	var executionResponses []api.DLQExecutionResponse
	for _, execution := range executions {
		executionResponses = append(executionResponses, api.DLQExecutionResponse{
			ID:           execution.ID,
			ExecutionID:  execution.ExecutionID.String(),
			JobID:        execution.JobID,
			JobName:      execution.JobName,
			Priority:     execution.Priority,
			ErrorMessage: execution.ErrorMessage,
			Attempts:     execution.Attempts,
			FailedAt:     execution.FailedAt,
		})
	}

	h.respondJson(w, http.StatusOK, executionResponses)
}

// RetryDQLExecution handles POST /executions/dlq/{id}/retry.
func (h *Handlers) RetryDQLExecution(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tenantID, ok := middleware.TenantIDFromContext(ctx)
	if !ok {
		h.httpError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	executionIDStr := r.PathValue("id")
	executionID, err := uuid.Parse(executionIDStr)
	if err != nil {
		h.httpError(w, "Invalid execution id", http.StatusBadRequest)
		return
	}

	execution, err := h.store.GetExecutionByID(ctx, executionID)
	if err != nil || execution.TenantID != tenantID {
		h.httpError(w, "Execution not found", http.StatusNotFound)
		return
	}

	newExecutionID, err := h.store.RetryFromDLQ(ctx, executionID)
	if err != nil {
		h.httpError(w, "Failed to retry DLQ execution", http.StatusInternalServerError)
		return
	}

	h.respondJson(w, http.StatusOK, api.RetryDQLExecutionResponse{
		NewExecutionID: newExecutionID.String(),
	})
}

// ---------------------------------------------------------
// Internal Worker Endpoints
// These should NOT use the Tenant Middleware.
// ---------------------------------------------------------

// InternalDequeue handles POST /internal/executions/dequeue.
// Workers call this endpoint to claim pending jobs.
func (h *Handlers) InternalDequeue(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	var req api.DequeueRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.httpError(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	// Sanity check the concurrency limit to prevent resource exhaustion or abuse
	if req.Limit <= 0 {
		req.Limit = 1
	}
	if req.Limit > 100 { // Max batch size
		req.Limit = 100
	}

	resp := api.DequeueResponse{Executions: []api.DequeuedExecution{}}

	drain, ok := h.store.(store.DrainQueue)
	if !ok || req.WorkerID == "" {
		// Fallback for stores without drain support / legacy workers without an ID.
		items, err := h.store.DequeueBatch(ctx, req.TenantIDs, req.Limit)
		if err != nil {
			log.Printf("Failed to dequeue executions: %v", err)
			h.httpError(w, "Failed to dequeue executions", http.StatusInternalServerError)
			return
		}
		for _, item := range items {
			resp.Executions = append(resp.Executions, api.DequeuedExecution{
				ExecutionID: item.ExecutionID,
				Payload:     item.Payload,
			})
		}
		h.respondJson(w, http.StatusOK, resp)
		return
	}

	claims, err := drain.ClaimBatch(ctx, req.TenantIDs, req.Limit, req.WorkerID)
	if err != nil {
		log.Printf("Failed to claim executions: %v", err)
		h.httpError(w, "Failed to dequeue executions", http.StatusInternalServerError)
		return
	}

	for _, c := range claims {
		resp.Executions = append(resp.Executions, api.DequeuedExecution{
			ExecutionID:       c.ExecutionID,
			Payload:           c.Payload,
			ClaimEpoch:        c.ClaimEpoch,
			ClaimedBy:         c.ClaimedBy,
			LastReleaseReason: c.LastReleaseReason,
			LastClaimedBy:     c.LastClaimedBy,
		})
	}

	h.respondJson(w, http.StatusOK, resp)
}

// InternalHeartbeat handles PUT /internal/executions/{id}/heartbeat.
// The worker calls this to say "I'm still working on it, don't give it to anyone else."
// A heartbeat that no longer matches the row's owner is rejected with 409 so the
// fenced-out worker can stop driving an execution it has lost.
func (h *Handlers) InternalHeartbeat(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	executionID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		h.httpError(w, "Invalid execution id", http.StatusBadRequest)
		return
	}

	var req api.HeartbeatRequest
	// Body is optional: legacy workers send an empty heartbeat.
	_ = json.NewDecoder(r.Body).Decode(&req)

	newVisibility := time.Now().Add(h.config.VisibilityExtension)

	if drain, ok := h.store.(store.DrainQueue); ok && req.WorkerID != "" {
		owned, err := drain.HeartbeatWithFence(ctx, nil, executionID, req.ClaimEpoch, req.WorkerID, newVisibility)
		if err != nil {
			h.httpError(w, "Failed to update heartbeat", http.StatusInternalServerError)
			return
		}
		if !owned {
			h.httpError(w, "Execution ownership lost", http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusOK)
		return
	}

	if err := h.store.SetVisibleAfter(ctx, nil, executionID, newVisibility); err != nil {
		h.httpError(w, "Failed to update heartbeat", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// InternalRelease handles POST /internal/executions/{id}/release.
// A draining worker invokes this when an in-flight execution did not finish
// within the drain window. The execution is made immediately reclaimable and is
// explicitly NOT charged against the job's failure budget.
func (h *Handlers) InternalRelease(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	executionID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		h.httpError(w, "Invalid execution id", http.StatusBadRequest)
		return
	}

	var req api.ReleaseRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.httpError(w, "Invalid body", http.StatusBadRequest)
		return
	}

	drain, ok := h.store.(store.DrainQueue)
	if !ok {
		h.httpError(w, "Drain not supported by store", http.StatusNotImplemented)
		return
	}

	owned, err := drain.ReleaseForMaintenance(ctx, executionID, req.ClaimEpoch, req.WorkerID, req.RuntimeConfirmed)
	if err != nil {
		log.Printf("Failed to release execution %s: %v", executionID, err)
		h.httpError(w, "Failed to release execution", http.StatusInternalServerError)
		return
	}
	if !owned {
		// A newer owner already holds it; nothing to release.
		h.httpError(w, "Execution ownership lost", http.StatusConflict)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// InternalUpdateResult handles PUT /internal/executions/{id}/result.
// The worker calls this when the job finishes or crashes.
func (h *Handlers) InternalUpdateResult(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	executionID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		h.httpError(w, "Invalid execution id", http.StatusBadRequest)
		return
	}

	var req api.ExecutionResultRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.httpError(w, "Invalid body", http.StatusBadRequest)
		return
	}

	// Fenced path: reject results from a worker that has lost ownership rather
	// than overwriting the current owner's state.
	if drain, ok := h.store.(store.DrainQueue); ok && req.WorkerID != "" {
		var owned bool
		if req.ExitCode != nil && *req.ExitCode == 0 && req.Error == "" {
			owned, err = drain.CompleteWithFence(ctx, nil, executionID, req.ClaimEpoch, req.WorkerID, 0, req.Result)
		} else {
			owned, err = drain.FailWithFence(ctx, nil, executionID, req.ClaimEpoch, req.WorkerID, req.ExitCode, req.Error)
		}
		if err != nil {
			log.Printf("Failed to record result for %s: %v", executionID, err)
			h.httpError(w, "Failed to mark execution", http.StatusInternalServerError)
			return
		}
		if !owned {
			h.httpError(w, "Execution ownership lost", http.StatusConflict)
			return
		}
	} else {
		// Legacy path (no worker identity).
		if req.ExitCode != nil && *req.ExitCode == 0 && req.Error == "" {
			if err := h.store.Complete(ctx, nil, executionID, 0, req.Result); err != nil {
				h.httpError(w, "Failed to mark complete", http.StatusInternalServerError)
				return
			}
		} else {
			if err := h.store.Fail(ctx, nil, executionID, req.ExitCode, req.Error); err != nil {
				h.httpError(w, "Failed to mark failed", http.StatusInternalServerError)
				return
			}
		}
	}

	if h.webhook != nil {
		go func() {
			if err := h.triggerWebhook(context.Background(), executionID); err != nil {
				log.Printf("[webhook] triggerWebhook failed for %s: %v", executionID, err)
			}
		}()
	}

	w.WriteHeader(http.StatusOK)
}

func (h *Handlers) triggerWebhook(ctx context.Context, executionID uuid.UUID) error {
	if h.webhook == nil {
		return nil
	}

	execution, err := h.store.GetExecutionByID(ctx, executionID)
	if err != nil {
		return err
	}

	if execution.CallbackURL == nil {
		return nil
	}

	h.webhook.Deliver(ctx, execution)

	return nil
}

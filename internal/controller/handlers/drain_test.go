package handlers

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"jobplane/internal/store"
	"jobplane/pkg/api"

	"github.com/google/uuid"
)

// invoke routes through a ServeMux so r.PathValue("id") is populated, matching
// how the production server wires the internal endpoints.
func invoke(t *testing.T, method, pattern string, h http.HandlerFunc, path string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc(pattern, h)
	req := httptest.NewRequest(method, path, bytes.NewReader(body))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func TestInternalDequeue_UsesClaimBatchWithWorkerID(t *testing.T) {
	execID := uuid.New()
	mock := &mockStore{
		claimBatchResp: []store.Claim{{
			ExecutionID:       execID,
			Payload:           json.RawMessage(`{}`),
			ClaimEpoch:        3,
			ClaimedBy:         "worker-2",
			LastReleaseReason: store.ReleaseReasonMaintenance,
			LastClaimedBy:     "worker-1",
		}},
	}
	h := New(mock, HandlerConfig{})

	body, _ := json.Marshal(api.DequeueRequest{Limit: 1, WorkerID: "worker-2"})
	rec := invoke(t, http.MethodPost, "POST /internal/executions/dequeue", h.InternalDequeue,
		"/internal/executions/dequeue", body)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var resp api.DequeueResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp.Executions) != 1 {
		t.Fatalf("expected 1 execution, got %d", len(resp.Executions))
	}
	got := resp.Executions[0]
	if got.ClaimEpoch != 3 || got.ClaimedBy != "worker-2" {
		t.Errorf("ownership metadata not propagated: %+v", got)
	}
	if got.LastReleaseReason != store.ReleaseReasonMaintenance || got.LastClaimedBy != "worker-1" {
		t.Errorf("release metadata not propagated: %+v", got)
	}
}

func TestInternalRelease_SuccessDoesNotChargeBudget(t *testing.T) {
	mock := &mockStore{releaseOwned: true}
	h := New(mock, HandlerConfig{})
	execID := uuid.New()

	body, _ := json.Marshal(api.ReleaseRequest{WorkerID: "worker-1", ClaimEpoch: 2, RuntimeConfirmed: false})
	rec := invoke(t, http.MethodPost, "POST /internal/executions/{id}/release", h.InternalRelease,
		"/internal/executions/"+execID.String()+"/release", body)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", rec.Code)
	}
	if mock.capturedReleaseEpoch != 2 || mock.capturedReleaseWorkerID != "worker-1" {
		t.Errorf("release fence args wrong: epoch=%d worker=%q", mock.capturedReleaseEpoch, mock.capturedReleaseWorkerID)
	}
	if mock.capturedReleaseRuntimeConfirm {
		t.Error("expected runtimeConfirmed=false to be forwarded")
	}
}

func TestInternalRelease_FenceLossReturns409(t *testing.T) {
	mock := &mockStore{releaseOwned: false}
	h := New(mock, HandlerConfig{})

	body, _ := json.Marshal(api.ReleaseRequest{WorkerID: "worker-old", ClaimEpoch: 1})
	rec := invoke(t, http.MethodPost, "POST /internal/executions/{id}/release", h.InternalRelease,
		"/internal/executions/"+uuid.New().String()+"/release", body)

	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 on fence loss, got %d", rec.Code)
	}
}

func TestInternalHeartbeat_FenceLossReturns409(t *testing.T) {
	mock := &mockStore{heartbeatOwned: false}
	h := New(mock, HandlerConfig{VisibilityExtension: 0})

	body, _ := json.Marshal(api.HeartbeatRequest{WorkerID: "worker-old", ClaimEpoch: 1})
	rec := invoke(t, http.MethodPut, "PUT /internal/executions/{id}/heartbeat", h.InternalHeartbeat,
		"/internal/executions/"+uuid.New().String()+"/heartbeat", body)

	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 on stale heartbeat, got %d", rec.Code)
	}
}

func TestInternalUpdateResult_FenceLossReturns409(t *testing.T) {
	mock := &mockStore{fenceCompleteOwned: false}
	h := New(mock, HandlerConfig{})

	exitZero := 0
	body, _ := json.Marshal(api.ExecutionResultRequest{
		ExitCode: &exitZero, WorkerID: "worker-old", ClaimEpoch: 1,
	})
	rec := invoke(t, http.MethodPut, "PUT /internal/executions/{id}/result", h.InternalUpdateResult,
		"/internal/executions/"+uuid.New().String()+"/result", body)

	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 on stale result, got %d", rec.Code)
	}
}

func TestInternalUpdateResult_FencedSuccess(t *testing.T) {
	mock := &mockStore{fenceCompleteOwned: true}
	h := New(mock, HandlerConfig{})

	exitZero := 0
	body, _ := json.Marshal(api.ExecutionResultRequest{
		ExitCode: &exitZero, WorkerID: "worker-1", ClaimEpoch: 2,
	})
	rec := invoke(t, http.MethodPut, "PUT /internal/executions/{id}/result", h.InternalUpdateResult,
		"/internal/executions/"+uuid.New().String()+"/result", body)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
}

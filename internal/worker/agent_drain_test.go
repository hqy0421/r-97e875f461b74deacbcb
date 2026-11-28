package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jobplane/internal/store"
	"jobplane/internal/worker/runtime"
	"jobplane/pkg/api"

	"github.com/google/uuid"
)

// reclaimingMockRuntime is a MockRuntime that also implements ReclaimingRuntime.
type reclaimingMockRuntime struct {
	MockRuntime
	reclaimCalls atomic.Int32
}

func (r *reclaimingMockRuntime) ReclaimStale(ctx context.Context, executionID string) error {
	r.reclaimCalls.Add(1)
	return nil
}

// drainHandle blocks Wait until its ctx is done, then reports whether Stop ran.
type drainHandle struct {
	stopCalled  atomic.Int32
	waitEntered chan struct{}
}

func (h *drainHandle) Wait(ctx context.Context) (runtime.ExitResult, error) {
	closeOnce(h.waitEntered)
	<-ctx.Done()
	return runtime.ExitResult{ExitCode: -1, Error: ctx.Err()}, ctx.Err()
}

func (h *drainHandle) Stop(ctx context.Context) error {
	h.stopCalled.Add(1)
	return nil
}

func (h *drainHandle) StreamLogs(ctx context.Context) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader("")), nil
}

func (h *drainHandle) ResultDir() string { return "" }
func (h *drainHandle) Cleanup() error    { return nil }

func closeOnce(ch chan struct{}) {
	select {
	case <-ch:
	default:
		close(ch)
	}
}

// newDrainServer returns a test controller that serves one dequeue and records
// release/result calls.
func newDrainServer(t *testing.T, item api.DequeuedExecution, releases *atomic.Int32, results *atomic.Int32) *httptest.Server {
	t.Helper()
	dequeued := atomic.Bool{}
	var mu sync.Mutex
	var releaseBodies []api.ReleaseRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/dequeue"):
			mu.Lock()
			first := !dequeued.Load()
			if first {
				dequeued.Store(true)
			}
			mu.Unlock()
			resp := api.DequeueResponse{Executions: []api.DequeuedExecution{}}
			if first {
				resp.Executions = []api.DequeuedExecution{item}
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(resp)
		case strings.Contains(r.URL.Path, "/release"):
			var req api.ReleaseRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			releaseBodies = append(releaseBodies, req)
			mu.Unlock()
			releases.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case strings.Contains(r.URL.Path, "/result"):
			results.Add(1)
			w.WriteHeader(http.StatusOK)
		case strings.Contains(r.URL.Path, "/logs"):
			w.WriteHeader(http.StatusAccepted)
		case strings.Contains(r.URL.Path, "/heartbeat"):
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// A job that does not finish inside the drain window must be stopped and
// released for maintenance, and must NOT submit a business result.
func TestRun_DrainDeadlineReleasesWithoutResult(t *testing.T) {
	execID := uuid.New()
	payload, _ := json.Marshal(store.Job{ID: uuid.New(), Image: "img", Command: []string{"sleep"}})
	item := api.DequeuedExecution{ExecutionID: execID, Payload: payload, ClaimEpoch: 1}

	var releases, results atomic.Int32
	srv := newDrainServer(t, item, &releases, &results)

	handle := &drainHandle{waitEntered: make(chan struct{})}
	rt := &MockRuntime{StartFunc: func(ctx context.Context, opts runtime.StartOptions) (runtime.Handle, error) {
		return handle, nil
	}}

	agent := New(rt, AgentConfig{
		ControllerURL:     srv.URL,
		PollInterval:      5 * time.Millisecond,
		DrainTimeout:      100 * time.Millisecond,
		HeartbeatInterval: time.Hour, // keep heartbeats out of the way
	}, nil)

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- agent.Run(ctx) }()

	select {
	case <-handle.waitEntered:
	case <-time.After(time.Second):
		t.Fatal("job never started")
	}

	cancel()
	select {
	case <-agent.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("agent did not finish draining")
	}

	if releases.Load() != 1 {
		t.Errorf("expected exactly 1 maintenance release, got %d", releases.Load())
	}
	if results.Load() != 0 {
		t.Errorf("a drained (unfinished) job must not post a result, got %d", results.Load())
	}
	if handle.stopCalled.Load() == 0 {
		t.Error("expected runtime Stop to be called at drain deadline")
	}
}

// A job that finishes within the drain window submits its real result and is
// never released for maintenance.
func TestRun_CompletesWithinDrainPostsResult(t *testing.T) {
	execID := uuid.New()
	payload, _ := json.Marshal(store.Job{ID: uuid.New(), Image: "img", Command: []string{"echo"}})
	item := api.DequeuedExecution{ExecutionID: execID, Payload: payload, ClaimEpoch: 1}

	var releases, results atomic.Int32
	srv := newDrainServer(t, item, &releases, &results)

	rt := &MockRuntime{StartFunc: func(ctx context.Context, opts runtime.StartOptions) (runtime.Handle, error) {
		return &MockHandle{WaitFunc: func(ctx context.Context) (runtime.ExitResult, error) {
			time.Sleep(30 * time.Millisecond)
			return runtime.ExitResult{ExitCode: 0}, nil
		}}, nil
	}}

	agent := New(rt, AgentConfig{
		ControllerURL:     srv.URL,
		PollInterval:      5 * time.Millisecond,
		DrainTimeout:      5 * time.Second,
		HeartbeatInterval: time.Hour,
	}, nil)

	ctx, cancel := context.WithCancel(context.Background())
	go agent.Run(ctx)

	// Let the job be claimed and start, then cancel while it is in flight.
	time.Sleep(40 * time.Millisecond)
	cancel()

	select {
	case <-agent.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("agent did not finish")
	}

	if results.Load() != 1 {
		t.Errorf("expected 1 real result, got %d", results.Load())
	}
	if releases.Load() != 0 {
		t.Errorf("a completed job must not be released, got %d releases", releases.Load())
	}
}

// A reclaimed execution (non-empty release reason) triggers stale-resource
// reclaim before the new runtime starts.
func TestProcessItem_ReclaimsStaleOnReclaim(t *testing.T) {
	execID := uuid.New()
	payload, _ := json.Marshal(store.Job{ID: uuid.New(), Image: "img", Command: []string{"echo"}})
	item := api.DequeuedExecution{
		ExecutionID:       execID,
		Payload:           payload,
		ClaimEpoch:        4,
		LastReleaseReason: store.ReleaseReasonMaintenance,
	}

	var releases, results atomic.Int32
	srv := newDrainServer(t, item, &releases, &results)

	rt := &reclaimingMockRuntime{MockRuntime: MockRuntime{StartFunc: func(ctx context.Context, opts runtime.StartOptions) (runtime.Handle, error) {
		return &MockHandle{WaitFunc: func(ctx context.Context) (runtime.ExitResult, error) {
			return runtime.ExitResult{ExitCode: 0}, nil
		}}, nil
	}}}

	agent := New(rt, AgentConfig{ControllerURL: srv.URL, HeartbeatInterval: time.Hour}, nil)
	agent.processItem(context.Background(), item)

	if rt.reclaimCalls.Load() != 1 {
		t.Errorf("expected 1 ReclaimStale call, got %d", rt.reclaimCalls.Load())
	}
	if results.Load() != 1 {
		t.Errorf("expected successful result, got %d", results.Load())
	}
}

// failingReclaimRuntime returns an error from ReclaimStale.
type failingReclaimRuntime struct {
	MockRuntime
}

var errReclaimFailed = errors.New("reclaim failed")

func (r *failingReclaimRuntime) ReclaimStale(ctx context.Context, executionID string) error {
	return errReclaimFailed
}

// A reclaimed execution whose stale resources cannot be reaped must NOT start a
// new runtime (that would risk double execution); it is handed back instead.
func TestProcessItem_ReclaimFailureAbandonsStart(t *testing.T) {
	execID := uuid.New()
	payload, _ := json.Marshal(store.Job{ID: uuid.New(), Image: "img", Command: []string{"echo"}})
	item := api.DequeuedExecution{
		ExecutionID:       execID,
		Payload:           payload,
		ClaimEpoch:        2,
		LastReleaseReason: store.ReleaseReasonMaintenance,
	}

	var releases, results, startCalls atomic.Int32
	srv := newDrainServer(t, item, &releases, &results)

	rt := &failingReclaimRuntime{MockRuntime: MockRuntime{StartFunc: func(ctx context.Context, opts runtime.StartOptions) (runtime.Handle, error) {
		startCalls.Add(1)
		return &MockHandle{}, nil
	}}}

	agent := New(rt, AgentConfig{ControllerURL: srv.URL, HeartbeatInterval: time.Hour}, nil)
	agent.processItem(context.Background(), item)

	if startCalls.Load() != 0 {
		t.Errorf("runtime must not start after failed reclaim, got %d starts", startCalls.Load())
	}
	if releases.Load() != 1 {
		t.Errorf("expected the row to be released back for reclaim, got %d", releases.Load())
	}
	if results.Load() != 0 {
		t.Errorf("no result should be posted, got %d", results.Load())
	}
}

// A Start call that fails after the drain deadline cancels the item context must
// be treated as a maintenance interruption, not a business failure: the row is
// released for reclaim and no result is posted (so fail_count is untouched).
func TestProcessItem_StartCancelledByDrainReleasesWithoutResult(t *testing.T) {
	execID := uuid.New()
	payload, _ := json.Marshal(store.Job{ID: uuid.New(), Image: "img", Command: []string{"echo"}})
	item := api.DequeuedExecution{ExecutionID: execID, Payload: payload, ClaimEpoch: 3}

	var releases, results, startCalls atomic.Int32
	srv := newDrainServer(t, item, &releases, &results)

	rt := &MockRuntime{StartFunc: func(ctx context.Context, opts runtime.StartOptions) (runtime.Handle, error) {
		startCalls.Add(1)
		<-ctx.Done()
		return nil, ctx.Err()
	}}

	agent := New(rt, AgentConfig{
		ControllerURL:     srv.URL,
		DrainTimeout:      50 * time.Millisecond,
		HeartbeatInterval: time.Hour,
	}, nil)

	// Cancel the loop before processItem runs, mirroring a shutdown that lands
	// while the runtime is starting.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	agent.processItem(ctx, item)

	if startCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 Start attempt, got %d", startCalls.Load())
	}
	if releases.Load() != 1 {
		t.Errorf("expected 1 maintenance release, got %d", releases.Load())
	}
	if results.Load() != 0 {
		t.Errorf("cancelled Start must not post a business result, got %d", results.Load())
	}
}

// A 409 on the result endpoint (fence loss) must not be retried and must not
// surface as an error to the caller.
func TestSendResult_FenceLossNotRetried(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusConflict)
	}))
	t.Cleanup(srv.Close)

	agent := New(&MockRuntime{}, AgentConfig{ControllerURL: srv.URL}, nil)
	item := api.DequeuedExecution{ExecutionID: uuid.New(), ClaimEpoch: 2}

	err := agent.sendResult(context.Background(), item, nil, "late result")
	if err != nil {
		t.Errorf("fence loss should be swallowed, got %v", err)
	}
	if calls.Load() != 1 {
		t.Errorf("409 must not be retried, got %d calls", calls.Load())
	}
}

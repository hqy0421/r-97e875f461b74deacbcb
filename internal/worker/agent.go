// Package worker contains the worker-specific logic for job execution.
package worker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"jobplane/internal/store"
	"jobplane/internal/worker/runtime"
	"jobplane/pkg/api"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// AgentConfig holds configuration for the worker agent.
type AgentConfig struct {
	ID                string
	Concurrency       int
	PollInterval      time.Duration
	ControllerURL     string
	MaxBackoff        time.Duration // Maximum backoff when queue is empty (default: 30s)
	HeartbeatInterval time.Duration // Interval between heartbeat calls (default: 2m)
	DrainTimeout      time.Duration // Max time to wait for in-flight jobs on SIGTERM (default: 30s)
	SystemSecret      string
}

// inFlight tracks one execution owned by this agent so the drain path can stop
// it and release its queue row deterministically.
type inFlight struct {
	executionID uuid.UUID
	claimEpoch  int64
	handle      runtime.Handle
	// itemCtx is cancelled when the item must be interrupted (drain deadline or
	// fence loss). processItem selects on it alongside its own exec timeout.
	itemCtx    context.Context
	cancelItem context.CancelFunc
	stopped    atomic.Bool
}

// Agent is the main worker agent that runs the pull-loop for job execution.
type Agent struct {
	runtime    runtime.Runtime
	config     AgentConfig
	tenantIDs  []uuid.UUID
	httpClient *http.Client
	done       chan struct{}

	// inMu guards inFlight. The registry is the source of truth the drain path
	// uses to tell which executions finished and which may still be running.
	inMu     sync.Mutex
	inFlight map[uuid.UUID]*inFlight
}

// Internal struct to unwrap payload
type executionPayload struct {
	Job   store.Job              `json:"job"`
	Trace propagation.MapCarrier `json:"trace"`
}

// New creates a new worker agent.
// tenantIDs: Optional. If provided, this worker only pulls jobs for these specific tenants.
func New(rt runtime.Runtime, config AgentConfig, tenantIDs []uuid.UUID) *Agent {
	if config.Concurrency <= 0 {
		config.Concurrency = 1
	}

	if config.PollInterval <= 0 {
		config.PollInterval = 1 * time.Second
	}

	if config.MaxBackoff <= 0 {
		config.MaxBackoff = 30 * time.Second
	}

	if config.HeartbeatInterval <= 0 {
		config.HeartbeatInterval = 2 * time.Minute
	}

	if config.DrainTimeout <= 0 {
		config.DrainTimeout = 30 * time.Second
	}

	// A stable identity is required for ownership fencing. Generate one when the
	// deployment does not pin an ID.
	if config.ID == "" {
		config.ID = "worker-" + uuid.NewString()
	}

	// Ensure no trailing slash
	if len(config.ControllerURL) > 0 && config.ControllerURL[len(config.ControllerURL)-1] == '/' {
		config.ControllerURL = config.ControllerURL[:len(config.ControllerURL)-1]
	}

	return &Agent{
		runtime:    rt,
		config:     config,
		tenantIDs:  tenantIDs,
		done:       make(chan struct{}),
		inFlight:   make(map[uuid.UUID]*inFlight),
		httpClient: &http.Client{Timeout: 5 * time.Second},
	}
}

// WorkerID returns the stable identity stamped on claimed queue rows.
func (a *Agent) WorkerID() string {
	return a.config.ID
}

func (a *Agent) registerInFlight(f *inFlight) {
	a.inMu.Lock()
	a.inFlight[f.executionID] = f
	a.inMu.Unlock()
}

func (a *Agent) unregisterInFlight(id uuid.UUID) {
	a.inMu.Lock()
	delete(a.inFlight, id)
	a.inMu.Unlock()
}

// snapshotInFlight returns a copy of the current in-flight registrations.
func (a *Agent) snapshotInFlight() []*inFlight {
	a.inMu.Lock()
	defer a.inMu.Unlock()
	out := make([]*inFlight, 0, len(a.inFlight))
	for _, f := range a.inFlight {
		out = append(out, f)
	}
	return out
}

// Run starts the main pull-loop. It blocks until the context is cancelled.
// On SIGTERM it stops dequeuing new work immediately, then drains in-flight
// executions for up to DrainTimeout. Jobs that finish in the window submit their
// real result; jobs still running at the deadline are stopped and released for
// reclaim without consuming the business failure budget.
func (a *Agent) Run(ctx context.Context) error {
	log.Printf("Agent %s starting with concurrency %d", a.config.ID, a.config.Concurrency)

	// Semaphore to limit concurrency
	sem := make(chan struct{}, a.config.Concurrency)
	var wg sync.WaitGroup

	// Channel to signal when a slot becomes available (adaptive polling)
	pollNow := make(chan struct{}, 1)

	// Current backoff duration (increases on empty queue, resets on work found)
	currentBackoff := a.config.PollInterval

	// Helper to trigger immediate non-blocking re-poll
	triggerPoll := func() {
		select {
		case pollNow <- struct{}{}:
		default:
			// Already a poll pending
		}
	}

	// Initial poll
	triggerPoll()

	for {
		select {
		case <-ctx.Done():
			return a.drain(ctx.Err())

		case <-time.After(currentBackoff):
			// Timer-based poll (with backoff)
			triggerPoll()

		case <-pollNow:
			// Never start new work once shutdown has begun.
			if ctx.Err() != nil {
				continue
			}

			// Count available slots
			availableSlots := a.config.Concurrency - len(sem)
			if availableSlots <= 0 {
				continue
			}

			// Batch dequeue up to available slots
			items, err := a.fetchWork(ctx, availableSlots)
			if err != nil {
				log.Printf("fetchWork error: %v", err)
				continue
			}

			if len(items) == 0 {
				// Empty queue - increase backoff (exponential, capped at MaxBackoff)
				currentBackoff = min(currentBackoff*2, a.config.MaxBackoff)
				continue
			}

			// Found work - reset backoff to minimum
			currentBackoff = a.config.PollInterval

			log.Printf("Claimed %d executions", len(items))

			// Dispatch each job to a worker goroutine
			for _, item := range items {
				// Acquire semaphore slot
				sem <- struct{}{}

				wg.Add(1)
				go func(item api.DequeuedExecution) {
					defer wg.Done()
					defer func() {
						<-sem
						// Signal that a slot is now available - trigger immediate re-poll
						triggerPoll()
					}()
					a.processItem(ctx, item)
				}(item)
			}

			// If we got jobs and there are still slots available, poll again immediately
			if len(items) > 0 && len(items) < availableSlots {
				triggerPoll()
			}
		}
	}
}

// drain waits for in-flight executions to finish within DrainTimeout, then
// interrupts and releases any that remain. It always closes a.done exactly once.
func (a *Agent) drain(originErr error) error {
	log.Printf("Agent %s draining in-flight executions (timeout %v)...", a.config.ID, a.config.DrainTimeout)

	deadline := time.NewTimer(a.config.DrainTimeout)
	defer deadline.Stop()

	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()

	for {
		if len(a.snapshotInFlight()) == 0 {
			log.Printf("Agent %s drain complete: all in-flight executions finished", a.config.ID)
			close(a.done)
			return originErr
		}
		select {
		case <-deadline.C:
			log.Printf("Agent %s drain deadline reached; interrupting remaining executions", a.config.ID)
			a.interruptRemaining()
			// interruptRemaining signals cancellation; processItem performs the
			// runtime stop + maintenance release and removes itself from inFlight.
			a.waitInflightEmpty(stuckReleaseCeiling)
			close(a.done)
			return originErr
		case <-tick.C:
		}
	}
}

// stuckReleaseCeiling bounds how long shutdown waits after interrupting jobs for
// their stop + release HTTP calls to complete. It is intentionally independent
// of the heartbeat interval, which can be configured to a very large value.
const stuckReleaseCeiling = 90 * time.Second

// waitInflightEmpty blocks until the registry drains, with a hard ceiling so a
// wedged runtime cannot prevent process exit.
func (a *Agent) waitInflightEmpty(maxWait time.Duration) {
	deadline := time.Now().Add(maxWait)
	for time.Now().Before(deadline) {
		if len(a.snapshotInFlight()) == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	if remaining := a.snapshotInFlight(); len(remaining) > 0 {
		for _, f := range remaining {
			log.Printf("WARNING: execution %s still registered after drain; releasing anyway", f.executionID)
			_ = a.releaseForMaintenance(f, false)
		}
	}
}

// interruptRemaining cancels the per-item context of every still-registered
// execution so its processItem loop unwinds, stops the runtime, and releases the
// queue row for reclaim.
func (a *Agent) interruptRemaining() {
	for _, f := range a.snapshotInFlight() {
		if f.stopped.CompareAndSwap(false, true) {
			log.Printf("Interrupting execution %s at drain deadline", f.executionID)
			f.cancelItem()
		}
	}
}

// Done returns a channel that is closed when the agent has fully stopped.
func (a *Agent) Done() <-chan struct{} {
	return a.done
}

// fetchWork calls the Controller API to claim pending executions.
func (a *Agent) fetchWork(ctx context.Context, limit int) ([]api.DequeuedExecution, error) {
	url := fmt.Sprintf("%s/internal/executions/dequeue", a.config.ControllerURL)

	body := api.DequeueRequest{
		Limit:     limit,
		TenantIDs: a.tenantIDs,
		WorkerID:  a.config.ID,
	}
	reqBody, _ := json.Marshal(body)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewBuffer(reqBody))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", a.config.SystemSecret))

	resp, err := a.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("http request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("api returned status %d", resp.StatusCode)
	}

	var dequeueResponse api.DequeueResponse
	if err := json.NewDecoder(resp.Body).Decode(&dequeueResponse); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}

	return dequeueResponse.Executions, nil
}

// processItem processes a single claimed execution.
//
// The item runs under two independent deadlines: the job's own execution timeout
// and the worker's drain window (itemCtx). Neither is derived from the poll-loop
// context, so SIGTERM alone does not kill a nearly-finished job. When itemCtx is
// cancelled by the drain deadline the runtime is stopped and the queue row is
// released for maintenance, which does not consume the business failure budget.
func (a *Agent) processItem(loopCtx context.Context, item api.DequeuedExecution) {
	execID := item.ExecutionID
	payload := item.Payload

	var wrapper executionPayload
	var traceCtx context.Context

	startTime := time.Now()

	var jobDef store.Job
	if err := json.Unmarshal(payload, &wrapper); err == nil && wrapper.Job.ID != uuid.Nil {
		jobDef = wrapper.Job

		// Extract Trace Context
		if wrapper.Trace != nil {
			traceCtx = otel.GetTextMapPropagator().Extract(loopCtx, wrapper.Trace)
		} else {
			traceCtx = loopCtx
		}
	} else {
		// Fallback: Try unmarshaling directly to Job (old format / backward compatibility)
		if err := json.Unmarshal(payload, &jobDef); err != nil {
			log.Printf("Failed to unmarshal job payload: %v", err)
			a.sendResult(loopCtx, item, nil, fmt.Sprintf("Invalid payload: %v", err))
			return
		}
		traceCtx = loopCtx
	}

	// Start Span
	tracer := otel.Tracer("worker-agent")
	spanCtx, span := tracer.Start(traceCtx, "process_job", trace.WithAttributes(
		attribute.String("job.id", jobDef.ID.String()),
		attribute.String("execution.id", execID.String()),
		attribute.String("job.name", jobDef.Name),
		attribute.String("job.image", jobDef.Image),
		attribute.String("tenant.id", jobDef.TenantID.String()),
		attribute.String("worker.id", a.config.ID),
		attribute.Int64("claim.epoch", item.ClaimEpoch),
		attribute.String("release.reason", item.LastReleaseReason),
	), trace.WithSpanKind(trace.SpanKindConsumer))
	defer span.End()

	log.Printf("Processing execution %s (epoch %d, release=%q)", execID, item.ClaimEpoch, item.LastReleaseReason)

	// Per-item cancellation, independent of the poll context. itemCtx is the
	// union of the job timeout and the drain deadline.
	itemCtx, cancelItem := context.WithCancel(spanCtx)
	defer cancelItem()

	f := &inFlight{
		executionID: execID,
		claimEpoch:  item.ClaimEpoch,
		itemCtx:     itemCtx,
		cancelItem:  cancelItem,
	}
	a.registerInFlight(f)
	defer a.unregisterInFlight(execID)

	// Metric setup: use a pointer so deferred function captures the final status
	meter := otel.Meter("jobplane-worker")
	completedCounter, _ := meter.Int64Counter("jobplane.executions.completed_total",
		metric.WithDescription("Total executions completed"))
	histogram, _ := meter.Float64Histogram("jobplane.worker.execution_duration_seconds",
		metric.WithDescription("Duration of job execution in seconds"),
		metric.WithUnit("s"))
	releasedCounter, _ := meter.Int64Counter("jobplane.executions.maintenance_released_total",
		metric.WithDescription("Executions released for reclaim during graceful drain (not charged to failure budget)"))

	// Status will be set before each return path
	status := "failure" // default to failure, set to "success" on happy path

	// Record metrics once at the end, regardless of exit path
	defer func() {
		duration := time.Since(startTime).Seconds()
		statusAttr := attribute.String("status", status)
		attrs := metric.WithAttributes(
			statusAttr,
			attribute.String("tenant_id", jobDef.TenantID.String()),
			attribute.String("job_name", jobDef.Name),
		)
		histogram.Record(context.Background(), duration, attrs)
		completedCounter.Add(context.Background(), 1, attrs)
	}()

	// If this execution was reclaimed after a previous owner, reap any stale
	// runtime resources BEFORE starting a new one. This is the guard against two
	// active workers driving the same execution concurrently. A failed reclaim is
	// fatal to this attempt: starting now would risk double execution, so the row
	// is handed back in RELEASING for another worker to retry the reclaim.
	if item.LastReleaseReason != "" {
		if err := a.reclaimStale(itemCtx, execID); err != nil {
			log.Printf("Abandoning reclaim attempt for %s: %v", execID, err)
			a.releaseForMaintenance(f, false)
			status = "reclaim_failed"
			return
		}
	}

	runtimeOpts := runtime.StartOptions{
		Image:   jobDef.Image,
		Command: jobDef.Command,
		Env: map[string]string{
			"JOBPLANE_EXECUTION_ID": execID.String(),
			"JOBPLANE_JOB_ID":       jobDef.ID.String(),
		},
		Timeout: jobDef.DefaultTimeout,
	}

	// Determine timeout: use job's DefaultTimeout, or fall back to 30 minutes
	timeout := 30 * time.Minute
	if jobDef.DefaultTimeout > 0 {
		timeout = time.Duration(jobDef.DefaultTimeout) * time.Second
	}

	execContext, cancelTimeout := context.WithTimeout(itemCtx, timeout)
	defer cancelTimeout()

	// Start Runtime
	handle, err := a.runtime.Start(execContext, runtimeOpts)
	if err != nil {
		// Cancellation during Start (drain deadline or fence loss) is not a
		// business failure: no runtime ever ran, so do not charge the budget.
		// Hand the row back for reclaim instead of posting a failure result.
		if itemCtx.Err() != nil {
			if loopCtx.Err() != nil {
				if a.releaseForMaintenance(f, true) {
					status = "maintenance_released"
				}
			} else {
				log.Printf("Execution %s fenced out before runtime started", execID)
				status = "fenced_out"
			}
			return
		}
		log.Printf("Failed to start runtime for %s: %v", execID, err)
		a.sendResult(context.Background(), item, nil, fmt.Sprintf("Failed to start runtime. %s", err.Error()))
		return // status already defaults to "failure"
	}
	f.handle = handle
	// Cleanup
	defer handle.Cleanup()

	// Start heartbeat to refresh visibility timeout during execution.
	// A 409 means this worker has been fenced out: cancel the item immediately so
	// it cannot double-run alongside the new owner.
	heartbeatCtx, cancelHeartbeat := context.WithCancel(context.Background())
	defer cancelHeartbeat()
	go a.runHeartbeat(heartbeatCtx, item, cancelItem)

	// Using WaitGroup to track logs
	var wg sync.WaitGroup
	wg.Add(1)

	// streaming logs
	go func() {
		defer wg.Done()
		a.streamLogs(itemCtx, execID, handle)
	}()

	// Wait for result
	result, err := handle.Wait(execContext)

	// Wait for logs
	wg.Wait()

	// itemCtx is cancelled either by the drain deadline (worker shutdown) or by a
	// 409 heartbeat (this worker has been fenced out). In both cases the runtime
	// must be stopped and no business result may be submitted: the row already
	// belongs to another owner or must be reclaimed without touching the budget.
	if itemCtx.Err() != nil {
		confirmed := a.stopAndConfirm(handle)
		if loopCtx.Err() != nil {
			// Graceful drain: make the row immediately reclaimable.
			if a.releaseForMaintenance(f, confirmed) {
				status = "maintenance_released"
				releasedCounter.Add(context.Background(), 1, metric.WithAttributes(
					attribute.String("tenant_id", jobDef.TenantID.String()),
					attribute.String("job_name", jobDef.Name),
				))
			}
		} else {
			// Fence loss while the worker is otherwise healthy. The newer owner
			// drives the execution; just stop the local runtime and stand down.
			log.Printf("Execution %s fenced out; stopped local runtime without submitting a result", execID)
			status = "fenced_out"
		}
		return
	}

	if err != nil {
		span.RecordError(err)

		// Check if this was a job timeout (distinct from drain/fence cancellation)
		if execContext.Err() == context.DeadlineExceeded {
			log.Printf("Execution %s timed out after %v", execID, timeout)
			stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer stopCancel()
			handle.Stop(stopCtx)
			a.sendResult(context.Background(), item, nil, fmt.Sprintf("Execution timed out after %v", timeout))
			return
		}

		log.Printf("Runtime waiting error for %s: %v", execID, err)
		a.sendResult(context.Background(), item, nil, fmt.Sprintf("Runtime waiting error: %v", err))
		return
	}

	span.SetAttributes(attribute.Int("exit_code", result.ExitCode))

	// Update Queue
	if result.ExitCode == 0 {
		log.Printf("Execution %s completed successfully", execID)
		status = "success"

		execResult, err := a.getResultFromFile(handle)
		if err != nil {
			log.Printf("Failed to get result from file: %v", err)
			// TODO: decide if this is a failure or not
		}

		a.sendResultWithResult(context.Background(), item, &result.ExitCode, "", execResult)
	} else {
		log.Printf("Execution %s failed with code %d", execID, result.ExitCode)
		errorMessage := fmt.Sprintf("Exit code %d", result.ExitCode)
		if result.Error != nil {
			errorMessage = result.Error.Error()
			span.RecordError(result.Error)
		}
		a.sendResult(context.Background(), item, &result.ExitCode, errorMessage)
	}
}

// reclaimStale asks a ReclaimingRuntime to remove resources from a previous
// attempt before starting. Only runtimes that opt in support this. A non-nil
// error means starting a fresh runtime now would risk double execution.
func (a *Agent) reclaimStale(ctx context.Context, execID uuid.UUID) error {
	rr, ok := a.runtime.(runtime.ReclaimingRuntime)
	if !ok {
		log.Printf("Runtime does not support stale reclaim; relying on visibility fencing for %s", execID)
		return nil
	}
	reclaimCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := rr.ReclaimStale(reclaimCtx, execID.String()); err != nil {
		return fmt.Errorf("reclaim stale resources: %w", err)
	}
	return nil
}

// stopAndConfirm attempts to terminate the runtime and reports whether the stop
// was confirmed. A confirmed stop lets the queue row return to PENDING; an
// unconfirmed one stays RELEASING so the next owner reaps first.
func (a *Agent) stopAndConfirm(handle runtime.Handle) bool {
	stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := handle.Stop(stopCtx); err != nil {
		log.Printf("Runtime stop not confirmed: %v", err)
		return false
	}
	return true
}

// releaseForMaintenance tells the controller the execution can be reclaimed
// immediately without consuming the failure budget. Returns true when the
// release was accepted (the worker still owned the row).
func (a *Agent) releaseForMaintenance(f *inFlight, runtimeConfirmed bool) bool {
	body, _ := json.Marshal(api.ReleaseRequest{
		WorkerID:         a.config.ID,
		ClaimEpoch:       f.claimEpoch,
		RuntimeConfirmed: runtimeConfirmed,
	})
	url := fmt.Sprintf("%s/internal/executions/%s/release", a.config.ControllerURL, f.executionID)
	resp, err := a.doWithRetry(context.Background(), http.MethodPost, url, body)
	if err != nil {
		log.Printf("Failed to release execution %s: %v", f.executionID, err)
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusConflict {
		log.Printf("Execution %s already owned by a newer worker; skip release", f.executionID)
		return false
	}
	log.Printf("Released execution %s for maintenance reclaim (runtimeConfirmed=%v)", f.executionID, runtimeConfirmed)
	return true
}

func (a *Agent) getResultFromFile(handle runtime.Handle) (json.RawMessage, error) {
	resultDir := handle.ResultDir()
	if resultDir == "" {
		return nil, nil // Runtime doesn't support result collection
	}
	resultFile := filepath.Join(resultDir, "result.json")
	resultData, err := os.ReadFile(resultFile)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("Failed to read result file: %v", err)
		}
		return nil, err
	}

	if len(resultData) > 1<<20 {
		log.Printf("Result file exceeds 1MB (%d bytes), skipping", len(resultData))
		return nil, nil
	}

	var execResult json.RawMessage
	if err := json.Unmarshal(resultData, &execResult); err != nil {
		log.Printf("Invalid JSON in result file: %v", err)
		return nil, err
	}

	return execResult, nil
}

func (a *Agent) sendResult(ctx context.Context, item api.DequeuedExecution, exitCode *int, errMsg string) error {
	return a.sendResultWithResult(ctx, item, exitCode, errMsg, nil)
}

func (a *Agent) sendResultWithResult(ctx context.Context, item api.DequeuedExecution, exitCode *int, errMsg string, result json.RawMessage) error {
	url := fmt.Sprintf("%s/internal/executions/%s/result", a.config.ControllerURL, item.ExecutionID)

	body := api.ExecutionResultRequest{
		ExitCode:   exitCode,
		Error:      errMsg,
		Result:     result,
		WorkerID:   a.config.ID,
		ClaimEpoch: item.ClaimEpoch,
	}
	reqBody, _ := json.Marshal(body)
	resp, err := a.doWithRetry(ctx, http.MethodPut, url, reqBody)
	if err != nil {
		return fmt.Errorf("failed to send result after retries: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusConflict {
		// Fenced out: a newer owner now drives this execution. Do not retry.
		log.Printf("Result for %s rejected (ownership lost); aborting local attempt", item.ExecutionID)
		return nil
	}

	return nil
}

// runHeartbeat refreshes the visibility timeout periodically while a job is
// executing, preventing another worker from claiming it. If the controller
// replies 409 the worker has been fenced out, and onFenceLost is invoked so the
// local attempt stops rather than double-running with the new owner.
func (a *Agent) runHeartbeat(ctx context.Context, item api.DequeuedExecution, onFenceLost context.CancelFunc) {
	ticker := time.NewTicker(a.config.HeartbeatInterval)
	defer ticker.Stop()

	url := fmt.Sprintf("%s/internal/executions/%s/heartbeat", a.config.ControllerURL, item.ExecutionID)
	body, _ := json.Marshal(api.HeartbeatRequest{
		WorkerID:   a.config.ID,
		ClaimEpoch: item.ClaimEpoch,
	})

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			resp, err := a.doWithRetry(ctx, http.MethodPut, url, body)
			if err != nil {
				log.Printf("CRITICAL: Heartbeat failed permanently for %s: %v", item.ExecutionID, err)
				continue
			}
			if resp.StatusCode == http.StatusConflict {
				log.Printf("Heartbeat for %s rejected (ownership lost); cancelling local attempt", item.ExecutionID)
				resp.Body.Close()
				onFenceLost()
				return
			}
			resp.Body.Close()
		}
	}
}

func (a *Agent) streamLogs(ctx context.Context, executionID uuid.UUID, handle runtime.Handle) {
	const (
		logBatchSize     = 100         // Max lines per batch
		logFlushInterval = time.Second // Flush at least every second
	)

	rc, err := handle.StreamLogs(ctx)
	if err != nil {
		log.Printf("Failed to get log stream for %s: %v", executionID, err)
		return
	}
	defer rc.Close()

	var batch []string
	flushTicker := time.NewTicker(logFlushInterval)
	defer flushTicker.Stop()

	// Channel for lines from scanner
	lineChan := make(chan string, 100)

	// Scanner goroutine - reads lines and sends to channel
	go func() {
		defer close(lineChan)
		scanner := bufio.NewScanner(rc)
		for scanner.Scan() {
			line := scanner.Text()
			// Sanitize null bytes (Postgres rejects \x00)
			if strings.Contains(line, "\x00") {
				line = strings.ReplaceAll(line, "\x00", "")
			}
			select {
			case lineChan <- line:
			case <-ctx.Done():
				return
			}
		}
	}()

	// Flush helper - sends batch to controller
	flush := func() {
		if len(batch) == 0 {
			return
		}
		content := strings.Join(batch, "\n")
		if err := a.sendLogs(ctx, executionID, content); err != nil {
			log.Printf("Failed to ship logs for %s: %v", executionID, err)
		}
		batch = batch[:0] // Clear batch
	}

	// Main loop: batch lines and flush periodically
	for {
		select {
		case line, ok := <-lineChan:
			if !ok {
				// Scanner finished, flush remaining
				flush()
				return
			}
			batch = append(batch, line)
			if len(batch) >= logBatchSize {
				flush()
			}
		case <-flushTicker.C:
			flush()
		case <-ctx.Done():
			flush()
			return
		}
	}
}

func (a *Agent) sendLogs(ctx context.Context, executionID uuid.UUID, content string) error {
	url := fmt.Sprintf("%s/internal/executions/%s/logs", a.config.ControllerURL, executionID)

	body := api.AddLogRequest{
		Content: content,
	}
	reqBody, _ := json.Marshal(body)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewBufferString(string(reqBody)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", a.config.SystemSecret))

	resp, err := a.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("api returned status %d", resp.StatusCode)
	}

	return nil
}

// doWithRetry executes an HTTP request with exponential backoff and jitter.
// re-creates the request on every attempt to prevent closed-body panics.
func (a *Agent) doWithRetry(ctx context.Context, method, url string, body []byte) (*http.Response, error) {
	const maxRetries = 5
	const baseBackoff = 1 * time.Second
	const maxBackoff = 30 * time.Second

	var lastErr error

	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			// calculate backoff
			backoff := time.Duration(float64(baseBackoff) * math.Pow(2, float64(attempt-1)))
			if backoff > maxBackoff {
				backoff = maxBackoff
			}

			// add jitter up to %20
			jitter := time.Duration(rand.Float64() * float64(backoff) * 0.2)
			backoff += jitter

			log.Printf("HTTP request to %s failed, retrying in %v (attempt %d/%d): %v", url, backoff, attempt, maxRetries, lastErr)

			// wait for backoff or cancellation
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return nil, fmt.Errorf("context cancelled during retry backoff: %w", ctx.Err())
			}
		}

		var req *http.Request
		var err error

		if body != nil {
			req, err = http.NewRequestWithContext(ctx, method, url, bytes.NewBuffer(body))
		} else {
			req, err = http.NewRequestWithContext(ctx, method, url, nil)
		}

		if err != nil {
			return nil, fmt.Errorf("failed to create request: %w", err)
		}

		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", a.config.SystemSecret))

		resp, err := a.httpClient.Do(req)
		if err != nil {
			lastErr = err
			continue
		}

		// check status codes
		if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
			lastErr = fmt.Errorf("server returned retriable status %d", resp.StatusCode)
			resp.Body.Close()
			continue
		}

		// 409 Conflict signals an ownership-fence rejection. It is a definitive,
		// non-retriable answer that callers (result/heartbeat/release) interpret,
		// so return the response rather than collapsing it into an error.
		if resp.StatusCode == http.StatusConflict {
			return resp, nil
		}

		if resp.StatusCode >= 400 {
			// Fatal client error, do not retry
			defer resp.Body.Close()
			return nil, fmt.Errorf("server returned fatal status %d", resp.StatusCode)
		}

		return resp, nil
	}

	return nil, fmt.Errorf("max retries (%d) exceeded: %w", maxRetries, lastErr)
}

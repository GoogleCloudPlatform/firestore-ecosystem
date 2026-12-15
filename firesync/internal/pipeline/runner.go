// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pipeline

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/phase"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

var (
	// ErrDuplicateJobIdentity reports that two configured database mappings normalize
	// to the same Bucket 1 JobIdentity within a single pipeline execution.
	ErrDuplicateJobIdentity = errors.New("duplicate job identity in configuration")

	// ErrPresetAlreadyStarted reports that ManagedPreset.Start was invoked on a
	// single-use preset instance that has already left the Idle state.
	ErrPresetAlreadyStarted = errors.New("pipeline preset has already been started")

	// ErrShutdownTimeout reports that ManagedPreset.Stop exceeded its bounded
	// graceful drain window before active execution finished unwinding.
	ErrShutdownTimeout = errors.New("pipeline graceful stop timed out")
)

// RunRequest configures a single execution of Runner.Run.
//
// Store.IsReadOnly() must match DryRun. ShutdownTimeout <= 0 defaults to DefaultShutdownTimeout.
type RunRequest struct {
	Mode              config.Mode
	Config            *config.Config
	Store             *state.StateStore
	DLQ               phase.DLQInspector
	Telemetry         telemetry.Reporter
	Log               *logger.Logger
	WorkDir           string
	DryRun            bool
	CDCStartTimestamp *primitive.Timestamp
	ShutdownTimeout   time.Duration
	Retry             *phase.RetryOptions
}

// JobResult reports the terminal outcome for a single configured database job.
// Status is phase.Completed, phase.Interrupted, or empty when Err is non-nil.
type JobResult struct {
	// JobID is the resolved canonical UUID v4 for this job (persisted or ephemeral on dry-run),
	// or empty if the job exited before a UUID could be resolved or allocated.
	JobID string

	// Epoch is the job's final resolved 1-based logical baseline counter (not a timestamp),
	// matching state.JobManifest.ActiveEpoch, or 0 if the job exited before epoch resolution
	// completed (including scope drift or a closed-store failure in dry-run verification).
	Epoch int

	Status phase.Status
	Err    error
}

// RunResult reports the aggregate outcome of a ManagedPreset execution or Runner.Run call.
// Status is phase.Completed, phase.Interrupted, or empty when execution fails (including on
// graceful stop drain timeout). FinalLifecycleState holds the authoritative lifecycle state
// returned by reporter.FinalizeLifecycleState (empty when upfront validation rejects the call).
// Jobs is nil if execution terminates before launching job goroutines; otherwise it has
// one entry per configured database mapping in config order 0..N-1.
type RunResult struct {
	Status              phase.Status
	FinalLifecycleState telemetry.LifecycleState
	Jobs                []JobResult
}

// Runner constructs single-use ManagedPreset instances or runs them directly across
// configured database jobs. A Runner returned by NewRunner holds an immutable copy
// of its PhaseRegistry and is safe for concurrent calls with isolated stores and reporters.
type Runner struct {
	registry PhaseRegistry
}

// presetLifecycle tracks the monotonic one-way state transitions of a single-use
// ManagedPreset: Idle -> Running -> Finalizing -> Done (or Idle -> Finalizing -> Done
// when stopped or canceled before execution begins).
type presetLifecycle int

const (
	// presetIdle indicates NewPreset succeeded and Start has not yet entered execution.
	presetIdle presetLifecycle = iota
	// presetRunning indicates Start is executing preflight or job goroutines.
	presetRunning
	// presetFinalizing indicates all phases/jobs and the single AfterFunc drain barrier
	// have finished and Start is committing terminal telemetry and RunResult.
	// Stop calls observing this state wait on done and return nil so Start and Stop
	// never disagree on whether a drain timed out.
	presetFinalizing
	// presetDone indicates RunResult is immutable and done is closed.
	presetDone
)

// ManagedPreset is a single-use runtime Preset created by Runner.NewPreset.
// It coordinates concurrent Start and bounded graceful Stop calls through the
// monotonic Idle -> Running -> Finalizing -> Done lifecycle.
type ManagedPreset struct {
	runner *Runner
	spec   PresetSpec

	mu              sync.Mutex
	state           presetLifecycle
	stopRequested   bool // latched when Stop requests graceful cancellation (Idle or Running)
	drainTimedOut   bool // latched on the first Stop drain timeout while Running; forces FAILED finalization
	drainErr        error
	shutdownTimeout time.Duration // effective drain cap captured when Start enters presetRunning
	reporter        telemetry.Reporter
	cancelStop      context.CancelFunc // cancels stopCtx to trigger Start's single AfterFunc drain barrier
	done            chan struct{}      // closed only after result and state=presetDone are published under mu
	result          RunResult
}

var _ Preset = (*ManagedPreset)(nil)

type validatedPlan struct {
	spec         PresetSpec
	processSteps []Step
	jobSteps     []Step
	jobs         []jobSpec
}

type runCoordinator struct {
	preset        *ManagedPreset
	registry      PhaseRegistry
	plan          validatedPlan
	baseEnv       *phase.ExecutionEnv
	reporter      telemetry.Reporter
	parentCtx     context.Context
	runCtx        context.Context
	cancelRun     context.CancelFunc
	siblingFailed atomic.Bool
}

// NewRunner constructs a Runner holding a shallow defensive copy of registry so
// later caller mutations to the map cannot affect or race with active runs.
func NewRunner(registry PhaseRegistry) *Runner {
	copied := make(PhaseRegistry, len(registry))
	maps.Copy(copied, registry)
	return &Runner{registry: copied}
}

// NewPreset validates mode and required phase registrations against r's registry
// and returns a fresh, single-use ManagedPreset in the Idle state.
func (r *Runner) NewPreset(mode config.Mode) (*ManagedPreset, error) {
	if r == nil {
		return nil, errors.New("pipeline runner is nil")
	}
	spec, err := PresetSpecForMode(mode)
	if err != nil {
		return nil, err
	}
	if err := r.registry.ValidateForPreset(spec); err != nil {
		return nil, err
	}
	return &ManagedPreset{
		runner: r,
		spec:   spec,
		done:   make(chan struct{}),
	}, nil
}

// Run is a convenience wrapper that instantiates a single-use ManagedPreset via
// NewPreset, runs Start to completion, and returns Result() along with Start's error.
func (r *Runner) Run(ctx context.Context, req RunRequest) (RunResult, error) {
	if r == nil {
		return RunResult{}, errors.New("pipeline runner is nil")
	}
	if ctx == nil {
		return RunResult{}, errors.New("pipeline context is nil")
	}
	p, err := r.NewPreset(req.Mode)
	if err != nil {
		return RunResult{}, err
	}
	env := &phase.ExecutionEnv{
		Mode:              req.Mode,
		Config:            req.Config,
		Store:             req.Store,
		DLQ:               req.DLQ,
		Telemetry:         req.Telemetry,
		Log:               req.Log,
		WorkDir:           req.WorkDir,
		DryRun:            req.DryRun,
		CDCStartTimestamp: req.CDCStartTimestamp,
		ShutdownTimeout:   req.ShutdownTimeout,
		Retry:             req.Retry,
	}
	err = p.Start(ctx, env)
	return p.Result(), err
}

// Spec returns a deep copy of the immutable PresetSpec bound to p, or a zero
// PresetSpec when called on a nil or uninitialized ManagedPreset.
func (p *ManagedPreset) Spec() PresetSpec {
	if p == nil {
		return PresetSpec{}
	}
	return clonePresetSpec(p.spec)
}

// Result returns a defensive copy of the terminal RunResult (or zero RunResult
// before completion or on a nil/uninitialized ManagedPreset).
func (p *ManagedPreset) Result() RunResult {
	if p == nil {
		return RunResult{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	res := p.result
	res.Jobs = slices.Clone(p.result.Jobs)
	return res
}

func (p *ManagedPreset) isStopRequested() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stopRequested
}

// Start validates ctx and env without side effects, executes process-scoped steps
// sequentially before resolving job epochs, and runs job-scoped steps concurrently
// across all configured database pairs.
//
// ManagedPreset is single-use: calling Start again after leaving Idle returns
// ErrPresetAlreadyStarted. Graceful cancellation via Stop or parent context.Canceled
// drains through a single AfterFunc barrier awaited before FinalizeLifecycleState,
// yielding Status phase.Interrupted and nil error unless Stop's drain window timed
// out (which forces LifecycleStateFailed, empty Status, and wrapped ErrShutdownTimeout).
// Parent context.DeadlineExceeded and stray context.Canceled are always fatal.
func (p *ManagedPreset) Start(ctx context.Context, env *phase.ExecutionEnv) error {
	if p == nil {
		return errors.New("pipeline preset is nil")
	}
	if p.runner == nil || p.done == nil {
		return errors.New("pipeline preset is uninitialized")
	}

	plan, err := validateStart(p.spec, ctx, env)
	if err != nil {
		return err
	}

	shutdownTimeout := env.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = DefaultShutdownTimeout
	}
	baseEnv, reporter := newBaseExecutionEnv(p.spec.Mode, env, shutdownTimeout)

	finishPreset := func(res RunResult, runErr error) error {
		p.mu.Lock()
		p.result = res
		p.state = presetDone
		p.mu.Unlock()
		close(p.done)
		return runErr
	}
	finishFailed := func(jobs []JobResult, errs ...error) error {
		reporter.RecordFailure()
		return finishPreset(RunResult{
			FinalLifecycleState: reporter.FinalizeLifecycleState(telemetry.LifecycleStateFailed),
			Jobs:                jobs,
		}, joinErrors(errs...))
	}
	finishInterrupted := func(jobs []JobResult) error {
		reporter.MarkDraining()
		return finishPreset(RunResult{
			Status:              phase.Interrupted,
			FinalLifecycleState: reporter.FinalizeLifecycleState(telemetry.LifecycleStateInterrupted),
			Jobs:                jobs,
		}, nil)
	}

	p.mu.Lock()
	if p.state != presetIdle {
		p.mu.Unlock()
		return ErrPresetAlreadyStarted
	}
	// Check Stop-before-Start or pre-canceled/pre-expired parent context before
	// touching the store or spawning an AfterFunc goroutine.
	ctxErr := ctx.Err()
	if p.stopRequested || errors.Is(ctxErr, context.Canceled) {
		p.state = presetFinalizing
		p.mu.Unlock()
		return finishInterrupted(nil)
	}
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		p.state = presetFinalizing
		p.mu.Unlock()
		return finishFailed(nil, fmt.Errorf("pipeline context expired before execution: %w", ctxErr))
	}

	stopCtx, cancelStop := context.WithCancel(ctx)
	drainDone := make(chan struct{})
	// Single drain-notification barrier shared by Stop() and parent context.Canceled.
	// Stop() never invokes reporter.MarkDraining() directly; awaiting stopDrainWait()
	// before entering presetFinalizing guarantees zero post-finalize MarkDraining calls.
	stopDrain := context.AfterFunc(stopCtx, func() {
		defer close(drainDone)
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) &&
			(p.isStopRequested() || errors.Is(ctx.Err(), context.Canceled)) {
			reporter.MarkDraining()
		}
	})
	p.cancelStop = cancelStop
	p.reporter = reporter
	p.shutdownTimeout = shutdownTimeout
	p.state = presetRunning
	p.mu.Unlock()

	// Defer cancelStop before stopDrainWait so LIFO unwind deregisters/awaits the
	// AfterFunc barrier before canceling stopCtx on any exit path.
	defer cancelStop()
	var stopOnce sync.Once
	// stopDrainWait deregisters the AfterFunc callback if not yet triggered, or blocks
	// until the in-flight MarkDraining notification finishes before finalization begins.
	stopDrainWait := func() {
		stopOnce.Do(func() {
			if !stopDrain() {
				<-drainDone
			}
		})
	}
	defer stopDrainWait()

	finalizeAndComplete := func(jobResults []JobResult, interrupted bool, errs ...error) error {
		stopDrainWait()

		p.mu.Lock()
		var drainErr error
		if p.drainTimedOut {
			drainErr = p.drainErr
		}
		p.state = presetFinalizing
		p.mu.Unlock()

		if drainErr != nil {
			errs = append(errs, drainErr)
		}
		if len(errs) > 0 {
			return finishFailed(jobResults, errs...)
		}
		if interrupted {
			return finishInterrupted(jobResults)
		}
		return finishPreset(RunResult{
			Status:              phase.Completed,
			FinalLifecycleState: reporter.FinalizeLifecycleState(telemetry.LifecycleStateDone),
			Jobs:                jobResults,
		}, nil)
	}

	// Zero-disk-I/O closed-store guard covering both writable and read-only stores
	// before process-scoped phases execute.
	if _, _, _, err := env.Store.ResolveJob(plan.jobs[0].identity); err != nil {
		return finalizeAndComplete(nil, false, fmt.Errorf("state store unavailable: %w", err))
	}

	processInterrupted, err := p.executeProcessSteps(ctx, stopCtx, plan.processSteps, baseEnv, reporter)
	if err != nil {
		return finalizeAndComplete(nil, false, err)
	}
	if processInterrupted {
		return finalizeAndComplete(nil, true)
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return finalizeAndComplete(nil, false, fmt.Errorf("pipeline context expired: %w", ctx.Err()))
	}
	if p.isStopRequested() || errors.Is(ctx.Err(), context.Canceled) {
		return finalizeAndComplete(nil, true)
	}
	reporter.MarkRunning()

	runCtx, cancelRun := context.WithCancel(stopCtx)
	defer cancelRun()

	coord := &runCoordinator{
		preset:    p,
		registry:  p.runner.registry,
		plan:      plan,
		baseEnv:   baseEnv,
		reporter:  reporter,
		parentCtx: ctx,
		runCtx:    runCtx,
		cancelRun: cancelRun,
	}

	jobResults := make([]JobResult, len(plan.jobs))
	var wg sync.WaitGroup
	for i, spec := range plan.jobs {
		wg.Add(1)
		go func(idx int, s jobSpec) {
			defer wg.Done()
			jobResults[idx] = (&jobExecution{
				coord: coord,
				spec:  s,
			}).run()
		}(i, spec)
	}
	wg.Wait()

	var errs []error
	interrupted := false
	for _, jr := range jobResults {
		if jr.Err != nil {
			errs = append(errs, jr.Err)
		} else if jr.Status == phase.Interrupted {
			interrupted = true
		}
	}
	if len(errs) > 0 {
		return finalizeAndComplete(jobResults, false, errs...)
	}
	if interrupted {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return finalizeAndComplete(jobResults, false, fmt.Errorf("pipeline context expired: %w", ctx.Err()))
		}
		return finalizeAndComplete(jobResults, true)
	}
	return finalizeAndComplete(jobResults, false)
}

// Stop initiates graceful cancellation on p and waits for active execution to drain
// within min(ctx deadline, effective shutdown timeout).
//
// Stop is safe to call on a nil receiver (no-op), before Start (records the stop
// request so a subsequent valid Start exits immediately as INTERRUPTED),
// concurrently with Start, or idempotently after completion. If the drain window
// expires while p is still Running, Stop atomically latches ErrShutdownTimeout,
// marks telemetry failed, and returns the wrapped timeout error so Start and Stop
// converge on FAILED with zero split-brain.
func (p *ManagedPreset) Stop(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if ctx == nil {
		return errors.New("stop context is nil")
	}
	if p.runner == nil || p.done == nil {
		return errors.New("pipeline preset is uninitialized")
	}

	p.mu.Lock()
	switch p.state {
	case presetIdle:
		p.stopRequested = true
		p.mu.Unlock()
		return nil
	case presetDone:
		p.mu.Unlock()
		return nil
	case presetFinalizing:
		done := p.done
		p.mu.Unlock()
		<-done
		return nil
	case presetRunning:
		p.stopRequested = true
		cancel := p.cancelStop
		rep := p.reporter
		timeout := p.shutdownTimeout
		done := p.done
		p.mu.Unlock()

		// Trigger Start's single AfterFunc barrier rather than calling rep.MarkDraining()
		// directly so no drain notification can race past FinalizeLifecycleState.
		cancel()

		drainCtx, cancelDrain := context.WithTimeout(ctx, timeout)
		defer cancelDrain()

		select {
		case <-done:
			return nil
		case <-drainCtx.Done():
			p.mu.Lock()
			if p.state == presetFinalizing || p.state == presetDone {
				p.mu.Unlock()
				<-done
				return nil
			}
			if !p.drainTimedOut {
				p.drainTimedOut = true
				cause := ctx.Err()
				if cause == nil {
					cause = drainCtx.Err()
				}
				p.drainErr = fmt.Errorf("%w: %w", ErrShutdownTimeout, cause)
			}
			err := p.drainErr
			p.mu.Unlock()
			rep.RecordFailure()
			return err
		}
	default:
		p.mu.Unlock()
		return fmt.Errorf("pipeline preset in unexpected state %d", p.state)
	}
}

func joinErrors(errs ...error) error {
	if len(errs) == 1 {
		return errs[0]
	}
	return errors.Join(errs...)
}

func validateStart(spec PresetSpec, ctx context.Context, env *phase.ExecutionEnv) (validatedPlan, error) {
	if ctx == nil {
		return validatedPlan{}, errors.New("pipeline context is nil")
	}
	if env == nil {
		return validatedPlan{}, errors.New("execution environment is nil")
	}
	if env.Mode != "" && env.Mode != spec.Mode {
		return validatedPlan{}, fmt.Errorf("execution environment mode %q does not match preset mode %q", env.Mode, spec.Mode)
	}
	if env.Store == nil {
		return validatedPlan{}, errors.New("state store is required")
	}
	if env.DryRun && !env.Store.IsReadOnly() {
		return validatedPlan{}, errors.New("dry-run mode requires a read-only state store")
	}
	if !env.DryRun && env.Store.IsReadOnly() {
		return validatedPlan{}, errors.New("non-dry-run mode requires a writable state store")
	}
	if env.Config == nil {
		return validatedPlan{}, errors.New("config is required")
	}
	if len(env.Config.DatabasePairs) == 0 {
		return validatedPlan{}, errors.New("config must define at least one database pair")
	}

	processSteps, jobSteps, err := partitionPresetSteps(spec)
	if err != nil {
		return validatedPlan{}, err
	}

	jobs := make([]jobSpec, len(env.Config.DatabasePairs))
	seenIdentities := make(map[string]int, len(env.Config.DatabasePairs))
	for i, pair := range env.Config.DatabasePairs {
		js, err := buildJobSpec(env.Config, pair)
		if err != nil {
			return validatedPlan{}, fmt.Errorf("database pair %d: %w", i, err)
		}
		key := js.identity.CanonicalKey()
		if prevIdx, dup := seenIdentities[key]; dup {
			return validatedPlan{}, fmt.Errorf("%w: entries %d and %d share %s", ErrDuplicateJobIdentity, prevIdx, i, formatSanitizedIdentity(js.identity))
		}
		seenIdentities[key] = i
		jobs[i] = js
	}

	return validatedPlan{
		spec:         spec,
		processSteps: processSteps,
		jobSteps:     jobSteps,
		jobs:         jobs,
	}, nil
}

func formatSanitizedIdentity(id state.JobIdentity) string {
	return fmt.Sprintf("%s://%s/%s -> %s://%s/%s (%s)",
		id.SourceScheme, strings.Join(id.SourceHosts, ","), id.SourceDatabase,
		id.TargetScheme, strings.Join(id.TargetHosts, ","), id.TargetDatabase,
		id.ReplicationMethod)
}

func partitionPresetSteps(spec PresetSpec) (processSteps, jobSteps []Step, err error) {
	seenJobStep := false
	for _, step := range spec.Steps {
		switch step.Scope {
		case StepScopeProcess:
			if seenJobStep {
				return nil, nil, fmt.Errorf("preset %q step %q: process-scoped step cannot follow a job-scoped step", spec.Mode, step.Name)
			}
			if step.PhaseID == "" || step.Gate != nil {
				return nil, nil, fmt.Errorf("preset %q step %q: process-scoped step must define only a phase", spec.Mode, step.Name)
			}
			processSteps = append(processSteps, step)
		case StepScopeJob:
			seenJobStep = true
			if (step.Gate != nil) == (step.PhaseID != "") {
				return nil, nil, fmt.Errorf("preset %q step %q: job-scoped step must define exactly one of gate or phase", spec.Mode, step.Name)
			}
			jobSteps = append(jobSteps, step)
		default:
			return nil, nil, fmt.Errorf("preset %q step %q: unrecognized step scope %q", spec.Mode, step.Name, step.Scope)
		}
	}
	return processSteps, jobSteps, nil
}

func newBaseExecutionEnv(mode config.Mode, env *phase.ExecutionEnv, shutdownTimeout time.Duration) (*phase.ExecutionEnv, telemetry.Reporter) {
	baseEnv := env.ForJob("", config.DatabasePair{}, 0)
	baseEnv.Mode = mode
	baseEnv.ShutdownTimeout = shutdownTimeout
	reporter := baseEnv.Reporter()
	baseEnv.Telemetry = reporter
	baseEnv.Log = baseEnv.Logger()
	return baseEnv, reporter
}

func (p *ManagedPreset) executeProcessSteps(
	parentCtx context.Context,
	stopCtx context.Context,
	steps []Step,
	baseEnv *phase.ExecutionEnv,
	reporter telemetry.Reporter,
) (bool, error) {
	for _, step := range steps {
		if errors.Is(parentCtx.Err(), context.DeadlineExceeded) {
			return false, fmt.Errorf("step %q: %w", step.Name, parentCtx.Err())
		}
		if p.isStopRequested() || errors.Is(parentCtx.Err(), context.Canceled) {
			return true, nil
		}
		if step.TelemetryPhase != "" {
			reporter.SetPhase(step.TelemetryPhase)
		}
		stepEnv := baseEnv.ForJob("", config.DatabasePair{}, 0)
		phaseRes, err := p.runner.registry[step.PhaseID].Run(stopCtx, stepEnv)
		if err != nil {
			if errors.Is(err, context.Canceled) &&
				!errors.Is(parentCtx.Err(), context.DeadlineExceeded) &&
				(p.isStopRequested() || errors.Is(parentCtx.Err(), context.Canceled)) {
				return true, nil
			}
			return false, fmt.Errorf("step %q (%s): %w", step.Name, step.PhaseID, err)
		}
		if errors.Is(parentCtx.Err(), context.DeadlineExceeded) {
			return false, fmt.Errorf("step %q (%s): %w", step.Name, step.PhaseID, parentCtx.Err())
		}
		if phaseRes.FailedCount < 0 {
			return false, fmt.Errorf("step %q (%s): invalid failed count %d: must be >= 0", step.Name, step.PhaseID, phaseRes.FailedCount)
		}
		switch phaseRes.Status {
		case phase.Completed, phase.Skipped:
		case phase.Interrupted:
			return true, nil
		default:
			return false, fmt.Errorf("step %q (%s): invalid phase status %q", step.Name, step.PhaseID, phaseRes.Status)
		}
		if step.TelemetryPhase != "" {
			reporter.SetPhase("")
		}
	}
	return false, nil
}

// isExpectedCancel classifies a context.Canceled error returned by a job gate or phase.
// Graceful shutdown (ManagedPreset.Stop or parent context.Canceled) returns
// (markDraining=true, expected=true); sibling-error cancellation returns
// (markDraining=false, expected=true); parent DeadlineExceeded and stray
// context.Canceled return (false, false) so they fail the job.
func (c *runCoordinator) isExpectedCancel(err error) (markDraining, expected bool) {
	if !errors.Is(err, context.Canceled) {
		return false, false
	}
	parentErr := c.parentCtx.Err()
	if errors.Is(parentErr, context.DeadlineExceeded) {
		return false, false
	}
	if c.preset.isStopRequested() || errors.Is(parentErr, context.Canceled) {
		return true, true
	}
	if c.siblingFailed.Load() {
		return false, true
	}
	return false, false
}

func (c *runCoordinator) resolveJobManifest(spec jobSpec) (string, state.JobManifest, error) {
	if c.baseEnv.DryRun {
		id, manifest, found, err := c.baseEnv.Store.ResolveJob(spec.identity)
		if err != nil {
			return "", state.JobManifest{}, fmt.Errorf("resolve job: %w", err)
		}
		if found {
			if err := c.baseEnv.Store.VerifyJobScope(id, spec.scope); err != nil {
				return id, state.JobManifest{}, fmt.Errorf("job %s: %w", id, err)
			}
			if _, err := c.baseEnv.Store.EpochDir(id, manifest.ActiveEpoch); err != nil {
				return id, state.JobManifest{}, fmt.Errorf("job %s: state store unavailable: %w", id, err)
			}
			return id, manifest, nil
		}
		ephemeralID, err := state.NewUUIDv4()
		if err != nil {
			return "", state.JobManifest{}, fmt.Errorf("allocate ephemeral job UUID: %w", err)
		}
		if _, err := c.baseEnv.Store.EpochDir(ephemeralID, 1); err != nil {
			return ephemeralID, state.JobManifest{}, fmt.Errorf("job %s: state store unavailable: %w", ephemeralID, err)
		}
		return ephemeralID, state.JobManifest{
			Identity:    spec.identity,
			ActiveEpoch: 1,
			Steps:       make(map[string]state.StepRecord),
		}, nil
	}

	id, manifest, err := c.baseEnv.Store.EnsureJobEpoch(spec.identity, spec.scope, spec.tuning)
	if err != nil {
		var driftErr *state.ScopeDriftError
		if errors.As(err, &driftErr) && driftErr.JobID != "" {
			return driftErr.JobID, state.JobManifest{}, fmt.Errorf("job %s: ensure active epoch: %w", driftErr.JobID, err)
		}
		return "", state.JobManifest{}, fmt.Errorf("ensure active epoch: %w", err)
	}
	return id, manifest, nil
}

type jobExecution struct {
	coord       *runCoordinator
	spec        jobSpec
	jobID       string
	jobReporter telemetry.JobReporter
	res         JobResult
}

func (j *jobExecution) fail(err error) JobResult {
	j.jobReporter.RecordFailure()
	j.jobReporter.FinalizeLifecycleState(telemetry.LifecycleStateFailed)
	j.coord.reporter.RecordFailure()
	if j.coord.plan.spec.CancelSiblingsOnError {
		// Store before cancelRun so closing runCtx.Done establishes happens-before
		// for sibling goroutines inspecting siblingFailed.
		j.coord.siblingFailed.Store(true)
		j.coord.cancelRun()
	}
	j.res.Status = ""
	j.res.Err = err
	return j.res
}

func (j *jobExecution) interrupt(markDraining bool) JobResult {
	if markDraining {
		j.jobReporter.MarkDraining()
		j.coord.reporter.MarkDraining()
	}
	j.jobReporter.FinalizeLifecycleState(telemetry.LifecycleStateInterrupted)
	j.res.Status = phase.Interrupted
	j.res.Err = nil
	return j.res
}

func (j *jobExecution) classifyError(wrappedErr error) JobResult {
	if markDraining, expected := j.coord.isExpectedCancel(wrappedErr); expected {
		return j.interrupt(markDraining)
	}
	return j.fail(wrappedErr)
}

// checkStop checks parent deadline expiration, graceful stop/cancellation, and
// sibling failure between job steps so canceled jobs exit before new work begins.
func (j *jobExecution) checkStop() (JobResult, bool) {
	parentErr := j.coord.parentCtx.Err()
	if errors.Is(parentErr, context.DeadlineExceeded) {
		if j.jobID != "" {
			return j.fail(fmt.Errorf("job %s: %w", j.jobID, parentErr)), true
		}
		return j.fail(fmt.Errorf("job: %w", parentErr)), true
	}
	if j.coord.preset.isStopRequested() || errors.Is(parentErr, context.Canceled) {
		return j.interrupt(true), true
	}
	if j.coord.siblingFailed.Load() {
		return j.interrupt(false), true
	}
	return JobResult{}, false
}

func (j *jobExecution) recordStep(stepName string, rec state.StepRecord) error {
	if j.coord.baseEnv.DryRun {
		return nil
	}
	if err := j.coord.baseEnv.Store.RecordStep(j.jobID, stepName, rec); err != nil {
		return fmt.Errorf("job %s step %q: record step state %q: %w", j.jobID, stepName, rec.State, err)
	}
	return nil
}

func (j *jobExecution) run() JobResult {
	// 1. Pre-initialize jobReporter to prevent nil-interface panics before UUID binding.
	j.jobReporter = telemetry.NoopJobReporter{}

	// 2. Check cancellation / deadline / sibling failure before touching the store.
	if stopped, ok := j.checkStop(); ok {
		return stopped
	}

	// 3. Resolve manifest & UUID (writable EnsureJobEpoch, or dry-run ResolveJob + VerifyJobScope / ephemeral UUID v4).
	id, resolved, err := j.coord.resolveJobManifest(j.spec)

	// 4. Bind jobID and jobReporter whenever a valid UUID was obtained, even on drift/verification error.
	if id != "" {
		j.jobID = id
		j.res.JobID = id
		if jr := j.coord.reporter.Job(id); jr != nil {
			j.jobReporter = jr
		}
	}

	// 5. Record per-job failure telemetry and return on resolution error.
	if err != nil {
		return j.fail(err)
	}

	// 6. On resolution success, mark job running, latch epoch, and execute steps.
	j.jobReporter.MarkRunning()
	j.res.Epoch = resolved.ActiveEpoch

	for _, step := range j.coord.plan.jobSteps {
		if stopped, ok := j.checkStop(); ok {
			return stopped
		}

		stepEnv := j.coord.baseEnv.ForJob(j.jobID, j.spec.pair, j.res.Epoch)

		if step.Gate != nil {
			if err := step.Gate.Check(j.coord.runCtx, stepEnv); err != nil {
				return j.classifyError(fmt.Errorf("job %s step %q: %w", j.jobID, step.Name, err))
			}
			if errors.Is(j.coord.parentCtx.Err(), context.DeadlineExceeded) {
				return j.fail(fmt.Errorf("job %s step %q: %w", j.jobID, step.Name, j.coord.parentCtx.Err()))
			}
			continue
		}

		if step.TelemetryPhase != "" {
			j.jobReporter.SetPhase(step.TelemetryPhase)
		}
		if err := j.recordStep(step.Name, state.StepRecord{State: state.StepInProgress}); err != nil {
			return j.fail(err)
		}

		phaseRes, err := j.coord.registry[step.PhaseID].Run(j.coord.runCtx, stepEnv)
		if err != nil {
			return j.classifyError(fmt.Errorf("job %s step %q (%s): %w", j.jobID, step.Name, step.PhaseID, err))
		}
		if errors.Is(j.coord.parentCtx.Err(), context.DeadlineExceeded) {
			return j.fail(fmt.Errorf("job %s step %q (%s): %w", j.jobID, step.Name, step.PhaseID, j.coord.parentCtx.Err()))
		}
		if phaseRes.FailedCount < 0 {
			return j.fail(fmt.Errorf("job %s step %q (%s): invalid failed count %d: must be >= 0", j.jobID, step.Name, step.PhaseID, phaseRes.FailedCount))
		}
		if !j.recordStepOutcome(step, phaseRes) {
			return j.res
		}
		if step.TelemetryPhase != "" {
			j.jobReporter.SetPhase("")
		}
	}

	j.jobReporter.FinalizeLifecycleState(telemetry.LifecycleStateDone)
	j.res.Status = phase.Completed
	return j.res
}

// recordStepOutcome persists a completed or skipped PhaseResult. On interruption,
// invalid status, or persistence failure it populates j.res and returns false.
func (j *jobExecution) recordStepOutcome(step Step, phaseRes phase.PhaseResult) bool {
	var stepState state.StepState
	switch phaseRes.Status {
	case phase.Completed:
		stepState = state.StepCompleted
		if phaseRes.FailedCount > 0 {
			stepState = state.StepCompletedWithFailures
		}
	case phase.Skipped:
		stepState = state.StepSkipped
	case phase.Interrupted:
		markDraining := !j.coord.siblingFailed.Load() ||
			j.coord.preset.isStopRequested() ||
			errors.Is(j.coord.parentCtx.Err(), context.Canceled)
		j.interrupt(markDraining)
		return false
	default:
		j.fail(fmt.Errorf("job %s step %q (%s): invalid phase status %q", j.jobID, step.Name, step.PhaseID, phaseRes.Status))
		return false
	}
	if err := j.recordStep(step.Name, state.StepRecord{
		State:       stepState,
		FailedCount: phaseRes.FailedCount,
		Reason:      phaseRes.Reason,
	}); err != nil {
		j.fail(err)
		return false
	}
	return true
}

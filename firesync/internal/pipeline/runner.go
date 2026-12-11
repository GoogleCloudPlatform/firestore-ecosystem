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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/phase"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

const (
	// DefaultRecoveryEpochRetryBudget is the default per-job, per-run limit on
	// recovery epoch rollovers when RunRequest.RecoveryEpochRetryBudget is nil.
	// It defaults to 0 (fail-closed) unless explicitly opted in.
	DefaultRecoveryEpochRetryBudget = 0

	// DefaultShutdownTimeout is substituted whenever RunRequest.ShutdownTimeout is <= 0.
	DefaultShutdownTimeout = 15 * time.Second
)

var (
	// ErrRecoveryEpochBudgetExhausted reports that a job requested a recovery epoch
	// rollover after exhausting its per-run retry budget.
	ErrRecoveryEpochBudgetExhausted = errors.New("recovery epoch retry budget exhausted")

	// ErrEpochResetNotAllowed reports that a phase emitted SignalResetRecoveryEpoch
	// during a process-scoped step or in a pipeline mode that disallows epoch resets.
	ErrEpochResetNotAllowed = errors.New("recovery epoch reset is not allowed for this pipeline mode")

	// ErrEpochResetDryRun reports that a phase emitted SignalResetRecoveryEpoch
	// while executing in dry-run mode.
	ErrEpochResetDryRun = errors.New("recovery epoch reset is not allowed during dry run")

	// ErrInvalidResumeState reports that a step marked completed in the manifest
	// with SkipOnManifestCompleted has no valid active change stream resume token.
	ErrInvalidResumeState = errors.New("invalid resume state: backfill marked completed without a valid resume token")

	// ErrDuplicateJobIdentity reports that two configured database mappings normalize
	// to the same Bucket 1 JobIdentity within a single Runner.Run request.
	ErrDuplicateJobIdentity = errors.New("duplicate job identity in configuration")
)

// RunRequest configures a single execution of Runner.Run.
//
// Store.IsReadOnly() must match DryRun. ShutdownTimeout <= 0 defaults to DefaultShutdownTimeout.
type RunRequest struct {
	Mode                 config.Mode
	Config               *config.Config
	Store                *state.StateStore
	DLQ                  phase.DLQInspector
	Telemetry            telemetry.Reporter
	Log                  *logger.Logger
	WorkDir              string
	DryRun               bool
	AutoRetryBackfillDLQ bool

	// RecoveryEpochRetryBudget caps how many times each job may advance its 1-based logical
	// recovery epoch counter (state.JobManifest.ActiveEpoch, not a timestamp) within a single
	// Runner.Run invocation, separate from state.JobManifest.EpochResetCount (which is
	// cumulative across runs). Nil defaults to DefaultRecoveryEpochRetryBudget (0, fail-closed);
	// a pointer to a positive integer opts into automatic rollovers and negative values are rejected.
	RecoveryEpochRetryBudget *int

	CDCStartTimestamp *primitive.Timestamp
	ShutdownTimeout   time.Duration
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

	// EpochResets is the number of recovery epoch rollovers performed for this job during
	// this Runner.Run invocation.
	EpochResets int

	Status phase.Status
	Err    error
}

// RunResult reports the aggregate outcome of Runner.Run.
// Status is phase.Completed, phase.Interrupted, or empty when Run returns a non-nil
// error. FinalLifecycleState holds the authoritative lifecycle state returned by
// reporter.FinalizeLifecycleState (empty when upfront validation rejects the request).
// Jobs is nil if Run terminates before launching job goroutines; otherwise it has
// one entry per configured database mapping in config order 0..N-1.
type RunResult struct {
	Status              phase.Status
	FinalLifecycleState telemetry.LifecycleState
	Jobs                []JobResult
}

// Runner executes canonical FireSync pipeline presets across configured database jobs.
// A Runner returned by NewRunner holds an immutable copy of its PhaseRegistry and is
// safe for concurrent Run calls with isolated stores and reporters.
type Runner struct {
	registry PhaseRegistry
}

type validatedPlan struct {
	preset       Preset
	processSteps []Step
	jobSteps     []Step
	jobs         []jobSpec
	restartIndex int
	budget       int
}

type runCoordinator struct {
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

// Run validates req without side effects, executes process-scoped steps sequentially
// before initializing job epochs, and then runs job-scoped steps concurrently
// across all configured database jobs in every supported mode.
//
// Once validation succeeds, every terminal exit waits for any active context
// cancellation drain notification to complete before calling reporter.FinalizeLifecycleState.
// Parent context.Canceled maps to graceful interruption (Status phase.Interrupted,
// nil error); context.DeadlineExceeded and stray context.Canceled are always fatal.
func (r *Runner) Run(ctx context.Context, req RunRequest) (RunResult, error) {
	plan, err := validateRunRequest(r, ctx, req)
	if err != nil {
		return RunResult{}, err
	}

	baseEnv, reporter := newBaseExecutionEnv(req)

	stopDrainWait := func() {}
	finalize := func(candidate telemetry.LifecycleState) telemetry.LifecycleState {
		stopDrainWait()
		return reporter.FinalizeLifecycleState(candidate)
	}
	failRun := func(jobResults []JobResult, runErr error) (RunResult, error) {
		reporter.RecordFailure()
		return RunResult{FinalLifecycleState: finalize(telemetry.LifecycleStateFailed), Jobs: jobResults}, runErr
	}
	interruptRun := func(jobResults []JobResult) (RunResult, error) {
		stopDrainWait()
		reporter.MarkDraining()
		return RunResult{Status: phase.Interrupted, FinalLifecycleState: finalize(telemetry.LifecycleStateInterrupted), Jobs: jobResults}, nil
	}

	// Check pre-start context cancellation/expiration before touching the store or
	// spawning a context.AfterFunc goroutine.
	if errors.Is(ctx.Err(), context.Canceled) {
		return interruptRun(nil)
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return failRun(nil, fmt.Errorf("pipeline context expired before execution: %w", ctx.Err()))
	}

	// Zero-disk-I/O closed-store guard covering both writable and read-only stores
	// before process-scoped phases execute.
	if _, _, _, err := req.Store.ResolveJob(plan.jobs[0].identity); err != nil {
		return failRun(nil, fmt.Errorf("state store unavailable: %w", err))
	}

	drainDone := make(chan struct{})
	stopDrain := context.AfterFunc(ctx, func() {
		defer close(drainDone)
		if errors.Is(ctx.Err(), context.Canceled) {
			reporter.MarkDraining()
		}
	})
	var stopOnce sync.Once
	stopDrainWait = func() {
		stopOnce.Do(func() {
			if !stopDrain() {
				<-drainDone
			}
		})
	}
	defer stopDrainWait()

	processInterrupted, err := r.executeProcessSteps(ctx, plan.processSteps, baseEnv, reporter)
	if err != nil {
		return failRun(nil, err)
	}
	if processInterrupted {
		return interruptRun(nil)
	}
	reporter.MarkRunning()

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	coord := &runCoordinator{
		registry:  r.registry,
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
		return failRun(jobResults, errors.Join(errs...))
	}
	if interrupted {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return failRun(jobResults, fmt.Errorf("pipeline context expired: %w", ctx.Err()))
		}
		return interruptRun(jobResults)
	}
	return RunResult{
		Status:              phase.Completed,
		FinalLifecycleState: finalize(telemetry.LifecycleStateDone),
		Jobs:                jobResults,
	}, nil
}

func validateRunRequest(r *Runner, ctx context.Context, req RunRequest) (validatedPlan, error) {
	if r == nil {
		return validatedPlan{}, errors.New("pipeline runner is nil")
	}
	if ctx == nil {
		return validatedPlan{}, errors.New("pipeline context is nil")
	}
	if req.Store == nil {
		return validatedPlan{}, errors.New("state store is required")
	}
	if req.DryRun && !req.Store.IsReadOnly() {
		return validatedPlan{}, errors.New("dry-run mode requires a read-only state store")
	}
	if !req.DryRun && req.Store.IsReadOnly() {
		return validatedPlan{}, errors.New("non-dry-run mode requires a writable state store")
	}
	if req.Config == nil {
		return validatedPlan{}, errors.New("config is required")
	}
	if len(req.Config.DatabasePairs) == 0 {
		return validatedPlan{}, errors.New("config must define at least one database pair")
	}

	budget := DefaultRecoveryEpochRetryBudget
	if req.RecoveryEpochRetryBudget != nil {
		if *req.RecoveryEpochRetryBudget < 0 {
			return validatedPlan{}, fmt.Errorf("invalid recovery epoch retry budget %d: must be >= 0", *req.RecoveryEpochRetryBudget)
		}
		budget = *req.RecoveryEpochRetryBudget
	}

	preset, err := PresetForMode(req.Mode)
	if err != nil {
		return validatedPlan{}, err
	}
	if err := r.registry.ValidateForPreset(preset, req.AutoRetryBackfillDLQ, req.DryRun); err != nil {
		return validatedPlan{}, err
	}

	processSteps, jobSteps, restartIndex, err := partitionPresetSteps(preset)
	if err != nil {
		return validatedPlan{}, err
	}

	jobs := make([]jobSpec, len(req.Config.DatabasePairs))
	seenIdentities := make(map[string]int, len(req.Config.DatabasePairs))
	for i, pair := range req.Config.DatabasePairs {
		spec, err := buildJobSpec(req.Config, pair)
		if err != nil {
			return validatedPlan{}, fmt.Errorf("database pair %d: %w", i, err)
		}
		key := spec.identity.CanonicalKey()
		if prevIdx, dup := seenIdentities[key]; dup {
			return validatedPlan{}, fmt.Errorf("%w: entries %d and %d share %s", ErrDuplicateJobIdentity, prevIdx, i, formatSanitizedIdentity(spec.identity))
		}
		seenIdentities[key] = i
		jobs[i] = spec
	}

	return validatedPlan{
		preset:       preset,
		processSteps: processSteps,
		jobSteps:     jobSteps,
		jobs:         jobs,
		restartIndex: restartIndex,
		budget:       budget,
	}, nil
}

func formatSanitizedIdentity(id state.JobIdentity) string {
	return fmt.Sprintf("%s://%s/%s -> %s://%s/%s (%s)",
		id.SourceScheme, strings.Join(id.SourceHosts, ","), id.SourceDatabase,
		id.TargetScheme, strings.Join(id.TargetHosts, ","), id.TargetDatabase,
		id.ReplicationMethod)
}

func partitionPresetSteps(preset Preset) (processSteps, jobSteps []Step, restartIndex int, err error) {
	seenJobStep := false
	for _, step := range preset.Steps {
		switch step.Scope {
		case StepScopeProcess:
			if seenJobStep {
				return nil, nil, -1, fmt.Errorf("preset %q step %q: process-scoped step cannot follow a job-scoped step", preset.Mode, step.Name)
			}
			if step.PhaseID == "" || step.Gate != nil {
				return nil, nil, -1, fmt.Errorf("preset %q step %q: process-scoped step must define only a phase", preset.Mode, step.Name)
			}
			processSteps = append(processSteps, step)
		case StepScopeJob:
			seenJobStep = true
			if (step.Gate != nil) == (step.PhaseID != "") {
				return nil, nil, -1, fmt.Errorf("preset %q step %q: job-scoped step must define exactly one of gate or phase", preset.Mode, step.Name)
			}
			jobSteps = append(jobSteps, step)
		default:
			return nil, nil, -1, fmt.Errorf("preset %q step %q: unrecognized step scope %q", preset.Mode, step.Name, step.Scope)
		}
	}

	restartIndex = -1
	if preset.AllowEpochReset {
		if preset.RecoveryRestartStep == "" {
			return nil, nil, -1, fmt.Errorf("preset %q: recovery restart step is required when epoch reset is enabled", preset.Mode)
		}
		for i, step := range jobSteps {
			if step.PhaseID == preset.RecoveryRestartStep {
				restartIndex = i
				break
			}
		}
		if restartIndex < 0 {
			return nil, nil, -1, fmt.Errorf("preset %q: recovery restart step %q not found in job steps", preset.Mode, preset.RecoveryRestartStep)
		}
	}
	return processSteps, jobSteps, restartIndex, nil
}

func newBaseExecutionEnv(req RunRequest) (*phase.ExecutionEnv, telemetry.Reporter) {
	shutdownTimeout := req.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = DefaultShutdownTimeout
	}
	var cdcStart *primitive.Timestamp
	if req.CDCStartTimestamp != nil {
		tsCopy := *req.CDCStartTimestamp
		cdcStart = &tsCopy
	}
	baseEnv := &phase.ExecutionEnv{
		Mode:                 req.Mode,
		Config:               req.Config,
		Store:                req.Store,
		DLQ:                  req.DLQ,
		Telemetry:            req.Telemetry,
		Log:                  req.Log,
		WorkDir:              req.WorkDir,
		DryRun:               req.DryRun,
		AutoRetryBackfillDLQ: req.AutoRetryBackfillDLQ,
		CDCStartTimestamp:    cdcStart,
		ShutdownTimeout:      shutdownTimeout,
	}
	reporter := baseEnv.Reporter()
	baseEnv.Telemetry = reporter
	baseEnv.Log = baseEnv.Logger()
	baseEnv.Retry = nil
	return baseEnv, reporter
}

func newStepExecutionEnv(
	baseEnv *phase.ExecutionEnv,
	jobID string,
	job config.DatabasePair,
	epoch int,
	allowEpochReset bool,
	retry *phase.RetryOptions,
) *phase.ExecutionEnv {
	stepEnv := baseEnv.ForJob(jobID, job, epoch, allowEpochReset)
	if retry != nil {
		retryCopy := *retry
		stepEnv.Retry = &retryCopy
	}
	return stepEnv
}

func verifyCompletedStepResumeToken(store *state.StateStore, jobID string, stepName string) error {
	hasToken, err := store.HasValidResumeToken(jobID)
	if err != nil {
		return fmt.Errorf("job %s step %q: check resume token: %w", jobID, stepName, err)
	}
	if !hasToken {
		return fmt.Errorf("job %s step %q: %w", jobID, stepName, ErrInvalidResumeState)
	}
	return nil
}

func (r *Runner) executeProcessSteps(
	ctx context.Context,
	steps []Step,
	baseEnv *phase.ExecutionEnv,
	reporter telemetry.Reporter,
) (bool, error) {
	for _, step := range steps {
		if errors.Is(ctx.Err(), context.Canceled) {
			return true, nil
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return false, fmt.Errorf("step %q: %w", step.Name, ctx.Err())
		}
		if step.TelemetryPhase != "" {
			reporter.SetPhase(step.TelemetryPhase)
		}
		stepEnv := newStepExecutionEnv(baseEnv, "", config.DatabasePair{}, 0, false, step.Retry)
		phaseRes, err := r.registry[step.PhaseID].Run(ctx, stepEnv)
		if err != nil {
			if errors.Is(err, context.Canceled) && errors.Is(ctx.Err(), context.Canceled) {
				return true, nil
			}
			return false, fmt.Errorf("step %q (%s): %w", step.Name, step.PhaseID, err)
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return false, fmt.Errorf("step %q (%s): %w", step.Name, step.PhaseID, ctx.Err())
		}
		if phaseRes.FailedCount < 0 {
			return false, fmt.Errorf("step %q (%s): invalid failed count %d: must be >= 0", step.Name, step.PhaseID, phaseRes.FailedCount)
		}
		if phaseRes.Signal == phase.SignalResetRecoveryEpoch {
			return false, fmt.Errorf("step %q (%s): %w", step.Name, step.PhaseID, ErrEpochResetNotAllowed)
		}
		if phaseRes.Signal != phase.SignalNone {
			return false, fmt.Errorf("step %q (%s): unrecognized control signal %q", step.Name, step.PhaseID, phaseRes.Signal)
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

func (c *runCoordinator) isExpectedCancel(err error) (markDraining, expected bool) {
	if !errors.Is(err, context.Canceled) {
		return false, false
	}
	parentErr := c.parentCtx.Err()
	if errors.Is(parentErr, context.Canceled) {
		return true, true
	}
	if c.siblingFailed.Load() && !errors.Is(parentErr, context.DeadlineExceeded) {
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
	manifest    state.JobManifest
	res         JobResult
}

func (j *jobExecution) fail(err error) JobResult {
	j.jobReporter.RecordFailure()
	j.jobReporter.FinalizeLifecycleState(telemetry.LifecycleStateFailed)
	j.coord.reporter.RecordFailure()
	if j.coord.plan.preset.CancelSiblingsOnError {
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

func (j *jobExecution) checkStop() (JobResult, bool) {
	parentErr := j.coord.parentCtx.Err()
	if errors.Is(parentErr, context.DeadlineExceeded) {
		if j.jobID != "" {
			return j.fail(fmt.Errorf("job %s: %w", j.jobID, parentErr)), true
		}
		return j.fail(fmt.Errorf("job: %w", parentErr)), true
	}
	if errors.Is(parentErr, context.Canceled) {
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
	refreshed, ok := j.coord.baseEnv.Store.JobManifest(j.jobID)
	if !ok {
		return fmt.Errorf("job %s step %q: manifest missing after record", j.jobID, stepName)
	}
	j.manifest = refreshed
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

	// 6. On resolution success, mark job running, latch manifest & epoch, and execute steps.
	j.jobReporter.MarkRunning()
	j.manifest = resolved
	j.res.Epoch = j.manifest.ActiveEpoch

	// Verify completed SkipOnManifestCompleted steps before step 0 so an earlier
	// capture-token step cannot mint a fresh post-backfill token and silently skip
	// backfill.
	for _, step := range j.coord.plan.jobSteps {
		if !step.SkipOnManifestCompleted {
			continue
		}
		if prev, ok := j.manifest.Steps[step.Name]; ok && prev.State.IsCompleted() {
			if err := verifyCompletedStepResumeToken(j.coord.baseEnv.Store, j.jobID, step.Name); err != nil {
				return j.fail(err)
			}
		}
	}

	for stepIdx := 0; stepIdx < len(j.coord.plan.jobSteps); {
		if stopped, ok := j.checkStop(); ok {
			return stopped
		}

		step := j.coord.plan.jobSteps[stepIdx]
		allowEpochReset := j.coord.plan.preset.AllowEpochReset && !j.coord.baseEnv.DryRun && j.res.EpochResets < j.coord.plan.budget
		stepEnv := newStepExecutionEnv(j.coord.baseEnv, j.jobID, j.spec.pair, j.manifest.ActiveEpoch, allowEpochReset, step.Retry)

		if step.Gate != nil {
			if err := step.Gate.Check(j.coord.runCtx, stepEnv); err != nil {
				return j.classifyError(fmt.Errorf("job %s step %q: %w", j.jobID, step.Name, err))
			}
			if errors.Is(j.coord.parentCtx.Err(), context.DeadlineExceeded) {
				return j.fail(fmt.Errorf("job %s step %q: %w", j.jobID, step.Name, j.coord.parentCtx.Err()))
			}
			stepIdx++
			continue
		}

		skip, done := j.checkAndRecordStepSkip(step)
		if done {
			return j.res
		}
		if skip {
			stepIdx++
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
		switch phaseRes.Status {
		case "", phase.Completed, phase.Skipped, phase.Interrupted:
		default:
			return j.fail(fmt.Errorf("job %s step %q (%s): invalid phase status %q", j.jobID, step.Name, step.PhaseID, phaseRes.Status))
		}
		if phaseRes.Signal == phase.SignalResetRecoveryEpoch {
			if !j.advanceRecoveryEpoch(step) {
				return j.res
			}
			stepIdx = j.coord.plan.restartIndex
			continue
		}
		if phaseRes.Signal != phase.SignalNone {
			return j.fail(fmt.Errorf("job %s step %q (%s): unrecognized control signal %q", j.jobID, step.Name, step.PhaseID, phaseRes.Signal))
		}
		if !j.recordStepOutcome(step, phaseRes) {
			return j.res
		}
		if step.TelemetryPhase != "" {
			j.jobReporter.SetPhase("")
		}
		stepIdx++
	}

	j.jobReporter.FinalizeLifecycleState(telemetry.LifecycleStateDone)
	j.res.Status = phase.Completed
	return j.res
}

// advanceRecoveryEpoch validates reset eligibility, rolls the job manifest forward
// to a new epoch, emits a structured WARN log, and resets job telemetry. On rejection
// or interruption it stores the terminal JobResult on j.res and returns false.
func (j *jobExecution) advanceRecoveryEpoch(step Step) bool {
	if _, ok := j.checkStop(); ok {
		return false
	}
	if !j.coord.plan.preset.AllowEpochReset {
		j.fail(fmt.Errorf("job %s step %q (%s): %w", j.jobID, step.Name, step.PhaseID, ErrEpochResetNotAllowed))
		return false
	}
	if j.coord.baseEnv.DryRun {
		j.fail(fmt.Errorf("job %s step %q (%s): %w", j.jobID, step.Name, step.PhaseID, ErrEpochResetDryRun))
		return false
	}
	if j.res.EpochResets >= j.coord.plan.budget {
		j.fail(fmt.Errorf("job %s step %q (%s): %w (budget %d)", j.jobID, step.Name, step.PhaseID, ErrRecoveryEpochBudgetExhausted, j.coord.plan.budget))
		return false
	}
	fromEpoch := j.manifest.ActiveEpoch
	nextManifest, err := j.coord.baseEnv.Store.AdvanceEpoch(j.jobID, j.spec.scope, j.spec.tuning)
	if err != nil {
		j.fail(fmt.Errorf("job %s step %q (%s): advance recovery epoch: %w", j.jobID, step.Name, step.PhaseID, err))
		return false
	}
	j.coord.baseEnv.Log.WithFields(logrus.Fields{
		"jobID":           j.jobID,
		"fromEpoch":       fromEpoch,
		"toEpoch":         nextManifest.ActiveEpoch,
		"epochResetCount": nextManifest.EpochResetCount,
		"step":            step.Name,
	}).Warn("Advancing job recovery epoch; prior epoch artifacts remain archived")
	j.res.EpochResets++
	j.manifest = nextManifest
	j.res.Epoch = j.manifest.ActiveEpoch
	j.jobReporter.ClearSources()
	j.jobReporter.SetPhase("")
	return true
}

// recordStepOutcome persists a completed or skipped non-signal PhaseResult. On
// interruption, empty status, or persistence failure it populates j.res and returns false.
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
		markDraining := !j.coord.siblingFailed.Load() || errors.Is(j.coord.parentCtx.Err(), context.Canceled)
		j.interrupt(markDraining)
		return false
	default:
		j.fail(fmt.Errorf("job %s step %q (%s): empty phase status without reset signal", j.jobID, step.Name, step.PhaseID))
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

func (j *jobExecution) recordSkipped(stepName, reason string) (skip, done bool) {
	if err := j.recordStep(stepName, state.StepRecord{
		State:  state.StepSkipped,
		Reason: reason,
	}); err != nil {
		j.fail(err)
		return false, true
	}
	return true, false
}

// checkAndRecordStepSkip evaluates step skip rules prior to transitioning telemetry
// or recording StepInProgress. SkipIfValidResumeToken and OptionalAutoRetryDLQ persist
// StepSkipped via recordStep (no-op during dry run), while SkipOnManifestCompleted
// re-verifies the active resume token and preserves the existing StepRecord verbatim.
// When done is true, j.res holds the terminal JobResult.
func (j *jobExecution) checkAndRecordStepSkip(step Step) (skip, done bool) {
	if step.SkipIfValidResumeToken {
		hasToken, err := j.coord.baseEnv.Store.HasValidResumeToken(j.jobID)
		if err != nil {
			j.fail(fmt.Errorf("job %s step %q: check resume token: %w", j.jobID, step.Name, err))
			return false, true
		}
		if hasToken {
			return j.recordSkipped(step.Name, "valid resume token already exists")
		}
	}

	if step.SkipOnManifestCompleted {
		if prev, ok := j.manifest.Steps[step.Name]; ok && prev.State.IsCompleted() {
			if err := verifyCompletedStepResumeToken(j.coord.baseEnv.Store, j.jobID, step.Name); err != nil {
				j.fail(err)
				return false, true
			}
			return true, false
		}
	}

	if step.OptionalAutoRetryDLQ {
		if j.coord.baseEnv.DryRun {
			return true, false
		}
		if !j.coord.baseEnv.AutoRetryBackfillDLQ {
			return j.recordSkipped(step.Name, "auto-retry backfill DLQ disabled")
		}
		if j.coord.baseEnv.DLQ == nil {
			j.fail(fmt.Errorf("job %s step %q: DLQ inspector is nil", j.jobID, step.Name))
			return false, true
		}
		count, err := j.coord.baseEnv.DLQ.CountUnresolved(j.coord.runCtx, j.jobID, state.DLQPhaseBackfill)
		if err != nil {
			j.classifyError(fmt.Errorf("job %s step %q: count unresolved backfill DLQ records: %w", j.jobID, step.Name, err))
			return false, true
		}
		if errors.Is(j.coord.parentCtx.Err(), context.DeadlineExceeded) {
			j.fail(fmt.Errorf("job %s step %q: %w", j.jobID, step.Name, j.coord.parentCtx.Err()))
			return false, true
		}
		if count < 0 {
			j.fail(fmt.Errorf("job %s step %q: invalid unresolved backfill DLQ count %d: must be >= 0", j.jobID, step.Name, count))
			return false, true
		}
		if count == 0 {
			return j.recordSkipped(step.Name, "no unresolved backfill DLQ records")
		}
	}

	return false, false
}

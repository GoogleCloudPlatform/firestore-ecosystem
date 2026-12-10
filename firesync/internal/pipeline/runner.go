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

const (
	// DefaultRecoveryEpochRetryBudget is the default per-pair, per-run limit on
	// recovery epoch rollovers when RunRequest.RecoveryEpochRetryBudget is nil.
	DefaultRecoveryEpochRetryBudget = 1

	// DefaultShutdownTimeout is substituted whenever RunRequest.ShutdownTimeout is <= 0.
	DefaultShutdownTimeout = 15 * time.Second

	// pairStepNotStarted marks pairs that have not yet entered their first
	// non-skipped step. Keeping this sentinel below 0 holds the prior run-scoped
	// phase until every pair begins active work, preventing backward phase
	// flapping on staggered starts.
	pairStepNotStarted = -1
)

var (
	// ErrRecoveryEpochBudgetExhausted reports that a pair requested a recovery epoch
	// rollover after exhausting its per-run retry budget.
	ErrRecoveryEpochBudgetExhausted = errors.New("recovery epoch retry budget exhausted")

	// ErrEpochResetNotAllowed reports that a phase emitted SignalResetRecoveryEpoch
	// during a run-scoped step or in a pipeline mode that disallows epoch resets.
	ErrEpochResetNotAllowed = errors.New("recovery epoch reset is not allowed for this pipeline mode")

	// ErrEpochResetDryRun reports that a phase emitted SignalResetRecoveryEpoch
	// while executing in dry-run mode.
	ErrEpochResetDryRun = errors.New("recovery epoch reset is not allowed during dry run")

	// ErrInvalidResumeState reports that a step marked completed in the manifest
	// with SkipOnManifestCompleted has no valid active change stream resume token.
	ErrInvalidResumeState = errors.New("invalid resume state: backfill marked completed without a valid resume token")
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

	// RecoveryEpochRetryBudget caps how many times each pair may advance its 1-based logical
	// recovery epoch counter (state.PairManifest.ActiveEpoch, not a timestamp) within a single
	// Runner.Run invocation, separate from state.PairManifest.EpochResetCount (which is
	// cumulative across runs). Nil defaults to DefaultRecoveryEpochRetryBudget; a pointer to 0
	// disables resets and negative values are rejected.
	RecoveryEpochRetryBudget *int

	CDCStartTimestamp *primitive.Timestamp
	ShutdownTimeout   time.Duration
}

// PairResult reports the terminal outcome for a single configured database pair.
// Status is phase.Completed, phase.Interrupted, or empty when Err is non-nil.
type PairResult struct {
	PairIndex int

	// Epoch is the pair's final resolved 1-based logical baseline counter (not a timestamp),
	// matching state.PairManifest.ActiveEpoch, or 0 if the pair exited before epoch resolution
	// completed (including a closed-store failure in dry-run EpochDir verification).
	Epoch int

	// EpochResets is the number of recovery epoch rollovers performed for this pair during
	// this Runner.Run invocation.
	EpochResets int

	Status phase.Status
	Err    error
}

// RunResult reports the aggregate outcome of Runner.Run.
// Status is phase.Completed, phase.Interrupted, or empty when Run returns a non-nil
// error. FinalPhase holds the authoritative phase returned by reporter.FinalizePhase
// (empty when upfront validation rejects the request). Pairs is nil if Run terminates
// before launching pair goroutines; otherwise it has one entry per configured pair
// ordered from index 0 to N-1.
type RunResult struct {
	Status     phase.Status
	FinalPhase telemetry.Phase
	Pairs      []PairResult
}

// Runner executes canonical FireSync pipeline presets across configured database pairs.
// A Runner returned by NewRunner holds an immutable copy of its PhaseRegistry and is
// safe for concurrent Run calls with isolated stores and reporters.
type Runner struct {
	registry PhaseRegistry
}

type validatedPlan struct {
	preset       Preset
	runSteps     []Step
	pairSteps    []Step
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

	// phaseMu guards pairStepIdx and lastPhase and is intentionally held across
	// reporter.SetPhase and reporter.ClearPairSources so concurrent transitions
	// stay linearized and cannot overwrite each other out of order. Lock order is
	// strictly phaseMu -> reporter lock, which is deadlock-free because
	// pkg/telemetry never calls back into internal/pipeline.
	phaseMu     sync.Mutex
	pairStepIdx []int           // length == len(pairs); pairStepNotStarted (-1) .. len(plan.pairSteps) (done)
	lastPhase   telemetry.Phase // last non-empty phase published via reporter.SetPhase
}

// NewRunner constructs a Runner holding a shallow defensive copy of registry so
// later caller mutations to the map cannot affect or race with active runs.
func NewRunner(registry PhaseRegistry) *Runner {
	copied := make(PhaseRegistry, len(registry))
	maps.Copy(copied, registry)
	return &Runner{registry: copied}
}

// Run validates req without side effects, executes run-scoped steps sequentially
// before initializing pair epochs, and then runs pair-scoped steps concurrently
// across all configured database pairs in every supported mode.
//
// Once validation succeeds, every terminal exit waits for any active context
// cancellation drain notification to complete before calling reporter.FinalizePhase.
// Parent context.Canceled maps to graceful interruption (Status phase.Interrupted,
// nil error); context.DeadlineExceeded and stray context.Canceled are always fatal.
func (r *Runner) Run(ctx context.Context, req RunRequest) (RunResult, error) {
	plan, err := validateRunRequest(r, ctx, req)
	if err != nil {
		return RunResult{}, err
	}

	pairs := slices.Clone(req.Config.DatabasePairs)
	baseEnv, reporter := newBaseExecutionEnv(req)

	stopDrainWait := func() {}
	finalize := func(candidate telemetry.Phase) telemetry.Phase {
		stopDrainWait()
		return reporter.FinalizePhase(candidate)
	}
	failRun := func(pairResults []PairResult, runErr error) (RunResult, error) {
		reporter.RecordFailure()
		return RunResult{FinalPhase: finalize(telemetry.PhaseFailed), Pairs: pairResults}, runErr
	}
	interruptRun := func(pairResults []PairResult) (RunResult, error) {
		stopDrainWait()
		reporter.MarkDraining()
		return RunResult{Status: phase.Interrupted, FinalPhase: finalize(telemetry.PhaseInterrupted), Pairs: pairResults}, nil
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
	// before run-scoped phases execute.
	if _, err := req.Store.EpochDir(0, 1); err != nil {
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

	lastPhase, runInterrupted, err := r.executeRunSteps(ctx, plan.runSteps, baseEnv, reporter)
	if err != nil {
		return failRun(nil, err)
	}
	if runInterrupted {
		return interruptRun(nil)
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	pairStepIdx := make([]int, len(pairs))
	for i := range pairStepIdx {
		pairStepIdx[i] = pairStepNotStarted
	}

	coord := &runCoordinator{
		registry:    r.registry,
		plan:        plan,
		baseEnv:     baseEnv,
		reporter:    reporter,
		parentCtx:   ctx,
		runCtx:      runCtx,
		cancelRun:   cancelRun,
		pairStepIdx: pairStepIdx,
		lastPhase:   lastPhase,
	}

	pairResults := make([]PairResult, len(pairs))
	var wg sync.WaitGroup
	for pairIndex, pair := range pairs {
		wg.Add(1)
		go func(idx int, p config.DatabasePair) {
			defer wg.Done()
			pairResults[idx] = (&pairExecution{
				coord:     coord,
				pairIndex: idx,
				res:       PairResult{PairIndex: idx},
			}).run(p)
		}(pairIndex, pair)
	}
	wg.Wait()

	var errs []error
	interrupted := false
	for _, pr := range pairResults {
		if pr.Err != nil {
			errs = append(errs, pr.Err)
		} else if pr.Status == phase.Interrupted {
			interrupted = true
		}
	}
	if len(errs) > 0 {
		return failRun(pairResults, errors.Join(errs...))
	}
	if interrupted {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return failRun(pairResults, fmt.Errorf("pipeline context expired: %w", ctx.Err()))
		}
		return interruptRun(pairResults)
	}
	return RunResult{
		Status:     phase.Completed,
		FinalPhase: finalize(telemetry.PhaseDone),
		Pairs:      pairResults,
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

	runSteps, pairSteps, restartIndex, err := partitionPresetSteps(preset)
	if err != nil {
		return validatedPlan{}, err
	}
	return validatedPlan{
		preset:       preset,
		runSteps:     runSteps,
		pairSteps:    pairSteps,
		restartIndex: restartIndex,
		budget:       budget,
	}, nil
}

func partitionPresetSteps(preset Preset) (runSteps, pairSteps []Step, restartIndex int, err error) {
	seenPairStep := false
	for _, step := range preset.Steps {
		switch step.Scope {
		case StepScopeRun:
			if seenPairStep {
				return nil, nil, -1, fmt.Errorf("preset %q step %q: run-scoped step cannot follow a pair-scoped step", preset.Mode, step.Name)
			}
			if step.PhaseID == "" || step.Gate != nil {
				return nil, nil, -1, fmt.Errorf("preset %q step %q: run-scoped step must define only a phase", preset.Mode, step.Name)
			}
			runSteps = append(runSteps, step)
		case StepScopePair:
			seenPairStep = true
			if (step.Gate != nil) == (step.PhaseID != "") {
				return nil, nil, -1, fmt.Errorf("preset %q step %q: pair-scoped step must define exactly one of gate or phase", preset.Mode, step.Name)
			}
			pairSteps = append(pairSteps, step)
		default:
			return nil, nil, -1, fmt.Errorf("preset %q step %q: unrecognized step scope %q", preset.Mode, step.Name, step.Scope)
		}
	}

	restartIndex = -1
	if preset.AllowEpochReset {
		if preset.RecoveryRestartStep == "" {
			return nil, nil, -1, fmt.Errorf("preset %q: recovery restart step is required when epoch reset is enabled", preset.Mode)
		}
		for i, step := range pairSteps {
			if step.PhaseID == preset.RecoveryRestartStep {
				restartIndex = i
				break
			}
		}
		if restartIndex < 0 {
			return nil, nil, -1, fmt.Errorf("preset %q: recovery restart step %q not found in pair steps", preset.Mode, preset.RecoveryRestartStep)
		}
	}
	return runSteps, pairSteps, restartIndex, nil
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
	pairIndex int,
	pair config.DatabasePair,
	epoch int,
	allowEpochReset bool,
	retry *phase.RetryOptions,
) *phase.ExecutionEnv {
	stepEnv := baseEnv.ForPair(pairIndex, pair, epoch, allowEpochReset)
	if retry != nil {
		retryCopy := *retry
		stepEnv.Retry = &retryCopy
	}
	return stepEnv
}

func verifyCompletedStepResumeToken(store *state.StateStore, pairIndex int, stepName string) error {
	hasToken, err := store.HasValidResumeToken(pairIndex)
	if err != nil {
		return fmt.Errorf("pair %d step %q: check resume token: %w", pairIndex, stepName, err)
	}
	if !hasToken {
		return fmt.Errorf("pair %d step %q: %w", pairIndex, stepName, ErrInvalidResumeState)
	}
	return nil
}

func (r *Runner) executeRunSteps(
	ctx context.Context,
	steps []Step,
	baseEnv *phase.ExecutionEnv,
	reporter telemetry.Reporter,
) (telemetry.Phase, bool, error) {
	var lastPhase telemetry.Phase
	for _, step := range steps {
		if errors.Is(ctx.Err(), context.Canceled) {
			return lastPhase, true, nil
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return lastPhase, false, fmt.Errorf("step %q: %w", step.Name, ctx.Err())
		}
		if step.TelemetryPhase != "" && step.TelemetryPhase != lastPhase {
			lastPhase = step.TelemetryPhase
			reporter.SetPhase(step.TelemetryPhase)
		}
		stepEnv := newStepExecutionEnv(baseEnv, -1, config.DatabasePair{}, 0, false, step.Retry)
		phaseRes, err := r.registry[step.PhaseID].Run(ctx, stepEnv)
		if err != nil {
			if errors.Is(err, context.Canceled) && errors.Is(ctx.Err(), context.Canceled) {
				return lastPhase, true, nil
			}
			return lastPhase, false, fmt.Errorf("step %q (%s): %w", step.Name, step.PhaseID, err)
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return lastPhase, false, fmt.Errorf("step %q (%s): %w", step.Name, step.PhaseID, ctx.Err())
		}
		if phaseRes.FailedCount < 0 {
			return lastPhase, false, fmt.Errorf("step %q (%s): invalid failed count %d: must be >= 0", step.Name, step.PhaseID, phaseRes.FailedCount)
		}
		if phaseRes.Signal == phase.SignalResetRecoveryEpoch {
			return lastPhase, false, fmt.Errorf("step %q (%s): %w", step.Name, step.PhaseID, ErrEpochResetNotAllowed)
		}
		if phaseRes.Signal != phase.SignalNone {
			return lastPhase, false, fmt.Errorf("step %q (%s): unrecognized control signal %q", step.Name, step.PhaseID, phaseRes.Signal)
		}
		switch phaseRes.Status {
		case phase.Completed, phase.Skipped:
		case phase.Interrupted:
			return lastPhase, true, nil
		default:
			return lastPhase, false, fmt.Errorf("step %q (%s): invalid phase status %q", step.Name, step.PhaseID, phaseRes.Status)
		}
	}
	return lastPhase, false, nil
}

// deriveAndPublishPhaseLocked computes the minimum active step index across all
// non-finished pairs and publishes its TelemetryPhase when it changes.
// Caller must hold c.phaseMu.
func (c *runCoordinator) deriveAndPublishPhaseLocked() {
	doneIdx := len(c.plan.pairSteps)
	minIdx := doneIdx
	for _, idx := range c.pairStepIdx {
		if idx < minIdx {
			minIdx = idx
		}
	}
	if minIdx < 0 || minIdx >= doneIdx {
		return
	}
	target := c.plan.pairSteps[minIdx].TelemetryPhase
	if target == "" || target == c.lastPhase {
		return
	}
	c.lastPhase = target
	c.reporter.SetPhase(target)
}

func (c *runCoordinator) setPairStep(pairIndex, stepIdx int) {
	c.phaseMu.Lock()
	defer c.phaseMu.Unlock()
	c.pairStepIdx[pairIndex] = stepIdx
	c.deriveAndPublishPhaseLocked()
}

func (c *runCoordinator) resetPairStep(pairIndex int) {
	c.phaseMu.Lock()
	defer c.phaseMu.Unlock()
	c.reporter.ClearPairSources(pairIndex)
	c.pairStepIdx[pairIndex] = c.plan.restartIndex
	c.deriveAndPublishPhaseLocked()
}

// markPairDone retires pairIndex from active minIdx derivation once its step
// loop finishes normally. It must only be called on normal pair completion,
// never on fail() or interrupt(), so a failing or interrupted slower pair never
// drops out of minIdx and emits a faster sibling's later phase.
func (c *runCoordinator) markPairDone(pairIndex int) {
	c.phaseMu.Lock()
	defer c.phaseMu.Unlock()
	c.pairStepIdx[pairIndex] = len(c.plan.pairSteps)
	c.deriveAndPublishPhaseLocked()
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

func (c *runCoordinator) resolvePairManifest(pairIndex int) (state.PairManifest, error) {
	if c.baseEnv.DryRun {
		manifest, ok := c.baseEnv.Store.PairManifest(pairIndex)
		if !ok {
			manifest = state.PairManifest{
				ActiveEpoch: 1,
				Steps:       make(map[string]state.StepRecord),
			}
		}
		if _, err := c.baseEnv.Store.EpochDir(pairIndex, manifest.ActiveEpoch); err != nil {
			return state.PairManifest{}, fmt.Errorf("pair %d: state store unavailable: %w", pairIndex, err)
		}
		return manifest, nil
	}
	manifest, err := c.baseEnv.Store.EnsurePairEpoch(pairIndex)
	if err != nil {
		return state.PairManifest{}, fmt.Errorf("pair %d: ensure active epoch: %w", pairIndex, err)
	}
	return manifest, nil
}

type pairExecution struct {
	coord     *runCoordinator
	pairIndex int
	manifest  state.PairManifest
	res       PairResult
}

func (p *pairExecution) fail(err error) PairResult {
	p.coord.reporter.RecordFailure()
	if p.coord.plan.preset.CancelSiblingsOnError {
		// Store before cancelRun so closing runCtx.Done establishes happens-before
		// for sibling goroutines inspecting siblingFailed.
		p.coord.siblingFailed.Store(true)
		p.coord.cancelRun()
	}
	p.res.Status = ""
	p.res.Err = err
	return p.res
}

func (p *pairExecution) interrupt(markDraining bool) PairResult {
	if markDraining {
		p.coord.reporter.MarkDraining()
	}
	p.res.Status = phase.Interrupted
	p.res.Err = nil
	return p.res
}

func (p *pairExecution) classifyError(wrappedErr error) PairResult {
	if markDraining, expected := p.coord.isExpectedCancel(wrappedErr); expected {
		return p.interrupt(markDraining)
	}
	return p.fail(wrappedErr)
}

func (p *pairExecution) checkStop() (PairResult, bool) {
	parentErr := p.coord.parentCtx.Err()
	if errors.Is(parentErr, context.DeadlineExceeded) {
		return p.fail(fmt.Errorf("pair %d: %w", p.pairIndex, parentErr)), true
	}
	if errors.Is(parentErr, context.Canceled) {
		return p.interrupt(true), true
	}
	if p.coord.siblingFailed.Load() {
		return p.interrupt(false), true
	}
	return PairResult{}, false
}

func (p *pairExecution) recordStep(stepName string, rec state.StepRecord) error {
	if p.coord.baseEnv.DryRun {
		return nil
	}
	if err := p.coord.baseEnv.Store.RecordStep(p.pairIndex, stepName, rec); err != nil {
		return fmt.Errorf("pair %d step %q: record step state %q: %w", p.pairIndex, stepName, rec.State, err)
	}
	refreshed, ok := p.coord.baseEnv.Store.PairManifest(p.pairIndex)
	if !ok {
		return fmt.Errorf("pair %d step %q: manifest missing after record", p.pairIndex, stepName)
	}
	p.manifest = refreshed
	return nil
}

func (p *pairExecution) run(pair config.DatabasePair) PairResult {
	if stopped, ok := p.checkStop(); ok {
		return stopped
	}

	resolved, err := p.coord.resolvePairManifest(p.pairIndex)
	if err != nil {
		return p.fail(err)
	}
	p.manifest = resolved
	p.res.Epoch = p.manifest.ActiveEpoch

	// Verify completed SkipOnManifestCompleted steps before step 0 so an earlier
	// capture-token step cannot mint a fresh post-backfill token and silently skip
	// backfill.
	for _, step := range p.coord.plan.pairSteps {
		if !step.SkipOnManifestCompleted {
			continue
		}
		if prev, ok := p.manifest.Steps[step.Name]; ok && prev.State.IsCompleted() {
			if err := verifyCompletedStepResumeToken(p.coord.baseEnv.Store, p.pairIndex, step.Name); err != nil {
				return p.fail(err)
			}
		}
	}

	for stepIdx := 0; stepIdx < len(p.coord.plan.pairSteps); {
		if stopped, ok := p.checkStop(); ok {
			return stopped
		}

		step := p.coord.plan.pairSteps[stepIdx]
		allowEpochReset := p.coord.plan.preset.AllowEpochReset && !p.coord.baseEnv.DryRun && p.res.EpochResets < p.coord.plan.budget
		stepEnv := newStepExecutionEnv(p.coord.baseEnv, p.pairIndex, pair, p.manifest.ActiveEpoch, allowEpochReset, step.Retry)

		if step.Gate != nil {
			p.coord.setPairStep(p.pairIndex, stepIdx)
			if err := step.Gate.Check(p.coord.runCtx, stepEnv); err != nil {
				return p.classifyError(fmt.Errorf("pair %d step %q: %w", p.pairIndex, step.Name, err))
			}
			if errors.Is(p.coord.parentCtx.Err(), context.DeadlineExceeded) {
				return p.fail(fmt.Errorf("pair %d step %q: %w", p.pairIndex, step.Name, p.coord.parentCtx.Err()))
			}
			stepIdx++
			continue
		}

		skip, done := p.checkAndRecordStepSkip(step)
		if done {
			return p.res
		}
		if skip {
			stepIdx++
			continue
		}

		p.coord.setPairStep(p.pairIndex, stepIdx)
		if err := p.recordStep(step.Name, state.StepRecord{State: state.StepInProgress}); err != nil {
			return p.fail(err)
		}

		phaseRes, err := p.coord.registry[step.PhaseID].Run(p.coord.runCtx, stepEnv)
		if err != nil {
			return p.classifyError(fmt.Errorf("pair %d step %q (%s): %w", p.pairIndex, step.Name, step.PhaseID, err))
		}
		if errors.Is(p.coord.parentCtx.Err(), context.DeadlineExceeded) {
			return p.fail(fmt.Errorf("pair %d step %q (%s): %w", p.pairIndex, step.Name, step.PhaseID, p.coord.parentCtx.Err()))
		}
		if phaseRes.FailedCount < 0 {
			return p.fail(fmt.Errorf("pair %d step %q (%s): invalid failed count %d: must be >= 0", p.pairIndex, step.Name, step.PhaseID, phaseRes.FailedCount))
		}
		switch phaseRes.Status {
		case "", phase.Completed, phase.Skipped, phase.Interrupted:
		default:
			return p.fail(fmt.Errorf("pair %d step %q (%s): invalid phase status %q", p.pairIndex, step.Name, step.PhaseID, phaseRes.Status))
		}
		if phaseRes.Signal == phase.SignalResetRecoveryEpoch {
			if !p.advanceRecoveryEpoch(step) {
				return p.res
			}
			stepIdx = p.coord.plan.restartIndex
			continue
		}
		if phaseRes.Signal != phase.SignalNone {
			return p.fail(fmt.Errorf("pair %d step %q (%s): unrecognized control signal %q", p.pairIndex, step.Name, step.PhaseID, phaseRes.Signal))
		}
		if !p.recordStepOutcome(step, phaseRes) {
			return p.res
		}
		stepIdx++
	}

	p.coord.markPairDone(p.pairIndex)
	p.res.Status = phase.Completed
	return p.res
}

// advanceRecoveryEpoch validates reset eligibility, rolls the pair manifest forward
// to a new epoch, and resets pair telemetry. On rejection or interruption it stores
// the terminal PairResult on p.res and returns false.
func (p *pairExecution) advanceRecoveryEpoch(step Step) bool {
	if _, ok := p.checkStop(); ok {
		return false
	}
	if !p.coord.plan.preset.AllowEpochReset {
		p.fail(fmt.Errorf("pair %d step %q (%s): %w", p.pairIndex, step.Name, step.PhaseID, ErrEpochResetNotAllowed))
		return false
	}
	if p.coord.baseEnv.DryRun {
		p.fail(fmt.Errorf("pair %d step %q (%s): %w", p.pairIndex, step.Name, step.PhaseID, ErrEpochResetDryRun))
		return false
	}
	if p.res.EpochResets >= p.coord.plan.budget {
		p.fail(fmt.Errorf("pair %d step %q (%s): %w (budget %d)", p.pairIndex, step.Name, step.PhaseID, ErrRecoveryEpochBudgetExhausted, p.coord.plan.budget))
		return false
	}
	nextManifest, err := p.coord.baseEnv.Store.AdvanceEpoch(p.pairIndex)
	if err != nil {
		p.fail(fmt.Errorf("pair %d step %q (%s): advance recovery epoch: %w", p.pairIndex, step.Name, step.PhaseID, err))
		return false
	}
	p.res.EpochResets++
	p.manifest = nextManifest
	p.res.Epoch = p.manifest.ActiveEpoch
	p.coord.resetPairStep(p.pairIndex)
	return true
}

// recordStepOutcome persists a completed or skipped non-signal PhaseResult. On
// interruption, empty status, or persistence failure it populates p.res and returns false.
func (p *pairExecution) recordStepOutcome(step Step, phaseRes phase.PhaseResult) bool {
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
		p.interrupt(true)
		return false
	default:
		p.fail(fmt.Errorf("pair %d step %q (%s): empty phase status without reset signal", p.pairIndex, step.Name, step.PhaseID))
		return false
	}
	if err := p.recordStep(step.Name, state.StepRecord{
		State:       stepState,
		FailedCount: phaseRes.FailedCount,
		Reason:      phaseRes.Reason,
	}); err != nil {
		p.fail(err)
		return false
	}
	return true
}

func (p *pairExecution) recordSkipped(stepName, reason string) (skip, done bool) {
	if err := p.recordStep(stepName, state.StepRecord{
		State:  state.StepSkipped,
		Reason: reason,
	}); err != nil {
		p.fail(err)
		return false, true
	}
	return true, false
}

// checkAndRecordStepSkip evaluates step skip rules prior to transitioning telemetry
// or recording StepInProgress. SkipIfValidResumeToken and OptionalAutoRetryDLQ persist
// StepSkipped via recordStep (no-op during dry run), while SkipOnManifestCompleted
// re-verifies the active resume token and preserves the existing StepRecord verbatim.
// When done is true, p.res holds the terminal PairResult.
func (p *pairExecution) checkAndRecordStepSkip(step Step) (skip, done bool) {
	if step.SkipIfValidResumeToken {
		hasToken, err := p.coord.baseEnv.Store.HasValidResumeToken(p.pairIndex)
		if err != nil {
			p.fail(fmt.Errorf("pair %d step %q: check resume token: %w", p.pairIndex, step.Name, err))
			return false, true
		}
		if hasToken {
			return p.recordSkipped(step.Name, "valid resume token already exists")
		}
	}

	if step.SkipOnManifestCompleted {
		if prev, ok := p.manifest.Steps[step.Name]; ok && prev.State.IsCompleted() {
			if err := verifyCompletedStepResumeToken(p.coord.baseEnv.Store, p.pairIndex, step.Name); err != nil {
				p.fail(err)
				return false, true
			}
			return true, false
		}
	}

	if step.OptionalAutoRetryDLQ {
		if p.coord.baseEnv.DryRun {
			return true, false
		}
		if !p.coord.baseEnv.AutoRetryBackfillDLQ {
			return p.recordSkipped(step.Name, "auto-retry backfill DLQ disabled")
		}
		if p.coord.baseEnv.DLQ == nil {
			p.fail(fmt.Errorf("pair %d step %q: DLQ inspector is nil", p.pairIndex, step.Name))
			return false, true
		}
		count, err := p.coord.baseEnv.DLQ.CountUnresolved(p.coord.runCtx, p.pairIndex, state.DLQPhaseBackfill)
		if err != nil {
			p.classifyError(fmt.Errorf("pair %d step %q: count unresolved backfill DLQ records: %w", p.pairIndex, step.Name, err))
			return false, true
		}
		if errors.Is(p.coord.parentCtx.Err(), context.DeadlineExceeded) {
			p.fail(fmt.Errorf("pair %d step %q: %w", p.pairIndex, step.Name, p.coord.parentCtx.Err()))
			return false, true
		}
		if count < 0 {
			p.fail(fmt.Errorf("pair %d step %q: invalid unresolved backfill DLQ count %d: must be >= 0", p.pairIndex, step.Name, count))
			return false, true
		}
		if count == 0 {
			return p.recordSkipped(step.Name, "no unresolved backfill DLQ records")
		}
	}

	return false, false
}

package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"

	"filippo.io/age"

	"github.com/a-jay98/sealpost/internal/config"
	"github.com/a-jay98/sealpost/internal/seal"
	"github.com/a-jay98/sealpost/plugin"
)

// Summary counts what one ship invocation did.
type Summary struct {
	Succeeded int // runs shipped
	Retrying  int // runs that failed and are scheduled for retry
	Failed    int // runs that failed finally
	Rejected  int // runs moved aside without being shipped (duplicates)
}

func (s *Summary) add(o Summary) {
	s.Succeeded += o.Succeeded
	s.Retrying += o.Retrying
	s.Failed += o.Failed
	s.Rejected += o.Rejected
}

// Ship drains the named jobs (all jobs if names is empty): it resumes
// in-flight and due runs, then claims everything in the source until it is
// empty. The returned error covers infrastructure problems; failed runs are
// counted in the Summary.
func (c *Core) Ship(ctx context.Context, names []string) (Summary, error) {
	if len(names) == 0 {
		names = c.cfg.JobNames()
	}
	for _, n := range names {
		if _, ok := c.jobs[n]; !ok {
			return Summary{}, fmt.Errorf("unknown job %q", n)
		}
	}
	c.emitInventory(ctx)
	var sum Summary
	var errs []error
	for _, n := range names {
		s, err := c.shipJob(ctx, c.jobs[n])
		sum.add(s)
		if err != nil {
			errs = append(errs, fmt.Errorf("job %s: %w", n, err))
		}
		if ctx.Err() != nil {
			break
		}
	}
	return sum, errors.Join(errs...)
}

func (c *Core) shipJob(ctx context.Context, j *jobRT) (Summary, error) {
	var sum Summary
	unlock, err := c.store.Lock(ctx, j.name, c.lockWait)
	if err != nil {
		return sum, err
	}
	defer unlock()

	claimed, err := j.src.Claimed(ctx)
	if err != nil {
		return sum, err
	}
	for _, ref := range claimed {
		if ctx.Err() != nil {
			return sum, ctx.Err()
		}
		if err := c.resume(ctx, j, ref, &sum); err != nil {
			return sum, err
		}
	}
	// Drain: keep asking until nothing new is pending. A run that cannot be
	// moved out of the pending set (see fresh) is only tried once per call.
	seen := map[string]bool{}
	for {
		pending, err := j.src.Pending(ctx)
		if err != nil {
			return sum, err
		}
		progress := false
		for _, ref := range pending {
			if seen[ref.ID] {
				continue
			}
			seen[ref.ID] = true
			progress = true
			if ctx.Err() != nil {
				return sum, ctx.Err()
			}
			if err := c.fresh(ctx, j, ref, &sum); err != nil {
				return sum, err
			}
		}
		if !progress {
			return sum, nil
		}
	}
}

// fresh handles a run found in the source's pending list.
func (c *Core) fresh(ctx context.Context, j *jobRT, ref plugin.RunRef, sum *Summary) error {
	rec, err := c.store.Load(j.name, ref.ID)
	if err != nil {
		return err
	}
	if rec != nil {
		c.log.Warn("rejecting run with an id that was already used", "job", j.name, "run", ref.ID)
		sum.Rejected++
		if err := j.src.Reject(ctx, ref, plugin.Errorf(plugin.CodeDuplicateRun, "run id %q was already used", ref.ID)); err != nil {
			c.log.Error("cannot move rejected run aside", "job", j.name, "run", ref.ID, "err", err)
		}
		return nil
	}
	rec = c.newRecord(j, ref)
	run, cerr := j.src.Claim(ctx, ref)
	if cerr != nil && !isRunError(cerr) {
		return cerr
	}
	if cerr != nil && !errors.Is(cerr, plugin.ErrDuplicate) && !c.isClaimed(ctx, j, ref) {
		// The source could not even take the run (for example a run directory
		// it may not rename). Nothing was moved, so keep no record: the run
		// stays pending and is tried again on the next invocation.
		c.log.Error("cannot claim run", "job", j.name, "run", ref.ID, "err", cerr)
		sum.Failed++
		return nil
	}
	if errors.Is(cerr, plugin.ErrDuplicate) {
		sum.Rejected++
		if err := j.src.Reject(ctx, ref, plugin.ErrDuplicate); err != nil {
			c.log.Error("cannot move rejected run aside", "job", j.name, "run", ref.ID, "err", err)
		}
		return nil
	}
	return c.attempt(ctx, j, rec, run, cerr, sum)
}

// resume handles a run that is already claimed (crash recovery, retries).
func (c *Core) resume(ctx context.Context, j *jobRT, ref plugin.RunRef, sum *Summary) error {
	rec, err := c.store.Load(j.name, ref.ID)
	if err != nil {
		return err
	}
	if rec == nil {
		rec = c.newRecord(j, ref)
	} else {
		switch rec.State {
		case plugin.StateSucceeded:
			c.store.RemoveRunFiles(j.name, ref.ID)
			return j.src.Release(ctx, ref, plugin.Outcome{Success: true})
		case plugin.StateFailed:
			c.store.RemoveRunFiles(j.name, ref.ID)
			return j.src.Release(ctx, ref, plugin.Outcome{Error: rec.Error})
		case plugin.StateRetrying:
			if rec.NextAttemptAt != nil && rec.NextAttemptAt.After(c.now()) {
				return nil
			}
		default: // claimed, sealing, uploading: left behind by a crash
			rec.Attempts++
			if rec.Attempts >= j.cfg.Retry.MaxAttempts {
				c.finishFailure(ctx, j, rec, plugin.Errorf(plugin.CodeInternal, "interrupted %d times", rec.Attempts), sum)
				return nil
			}
		}
	}
	run, cerr := j.src.Claim(ctx, ref)
	if cerr != nil && !isRunError(cerr) {
		return cerr
	}
	return c.attempt(ctx, j, rec, run, cerr, sum)
}

func (c *Core) newRecord(j *jobRT, ref plugin.RunRef) *plugin.RunRecord {
	now := c.now().UTC()
	return &plugin.RunRecord{Version: 1, Job: j.name, Run: ref.ID, State: plugin.StateClaimed, ClaimedAt: &now}
}

func (c *Core) isClaimed(ctx context.Context, j *jobRT, ref plugin.RunRef) bool {
	refs, err := j.src.Claimed(ctx)
	return err == nil && slices.Contains(refs, ref)
}

func isRunError(err error) bool {
	var re *plugin.RunError
	return errors.As(err, &re)
}

func asRunError(err error, code string) *plugin.RunError {
	var re *plugin.RunError
	if errors.As(err, &re) {
		return re
	}
	return plugin.Errorf(code, "%v", err)
}

// reconcileSinks aligns rec.Sinks with the configured sinks, keeping results.
func reconcileSinks(j *jobRT, rec *plugin.RunRecord) {
	old := map[string]plugin.SinkResult{}
	for _, s := range rec.Sinks {
		old[s.Name] = s
	}
	rec.Sinks = rec.Sinks[:0:0]
	add := func(name string, required bool) {
		s, ok := old[name]
		if !ok {
			s = plugin.SinkResult{Name: name, State: plugin.SinkPending}
		}
		s.Required = required
		rec.Sinks = append(rec.Sinks, s)
	}
	for _, n := range j.cfg.Sinks {
		add(n, true)
	}
	for _, n := range j.cfg.OptionalSinks {
		add(n, false)
	}
}

func (c *Core) resetSinks(rec *plugin.RunRecord) {
	for i := range rec.Sinks {
		rec.Sinks[i] = plugin.SinkResult{Name: rec.Sinks[i].Name, State: plugin.SinkPending, Required: rec.Sinks[i].Required}
	}
	m := c.store.checkpointGlob(rec.Job, rec.Run)
	for _, p := range m {
		_ = os.Remove(p)
	}
}

// attempt performs one shipping attempt of a claimed run.
func (c *Core) attempt(ctx context.Context, j *jobRT, rec *plugin.RunRecord, run plugin.Run, cerr error, sum *Summary) error {
	ref := plugin.RunRef{Job: j.name, ID: rec.Run}
	reconcileSinks(j, rec)
	rec.NextAttemptAt, rec.Error = nil, nil
	if err := c.store.Save(rec); err != nil {
		return err
	}
	c.emit(ctx, j, plugin.EventRunClaimed, rec, false)
	if cerr != nil {
		c.finishFailure(ctx, j, rec, asRunError(cerr, plugin.CodeSourceIO), sum)
		return nil
	}

	stg := c.store.Staging(j.name, rec.Run)
	if !c.stagedMatches(rec, stg) {
		rec.State = plugin.StateSealing
		if err := c.store.Save(rec); err != nil {
			return err
		}
		prevSHA := ""
		if rec.Seal != nil {
			prevSHA = rec.Seal.SHA256
		}
		recips, recipStrs, err := c.recipients(j)
		if err != nil {
			c.finishFailure(ctx, j, rec, asRunError(err, plugin.CodeSeal), sum)
			return nil
		}
		res, err := c.sealToStaging(ctx, j, run, stg, recips)
		if err != nil {
			if ctx.Err() != nil {
				return c.interrupted(rec)
			}
			c.finishFailure(ctx, j, rec, asRunError(err, plugin.CodeSeal), sum)
			return nil
		}
		if prevSHA != "" && prevSHA != hex.EncodeToString(res.SHA256[:]) {
			c.resetSinks(rec) // earlier uploads hold a different encryption of this run
		}
		rec.Plain = &res.Plain
		rec.Seal = &plugin.SealInfo{Format: seal.Format, Bytes: res.Bytes, SHA256: hex.EncodeToString(res.SHA256[:]), Recipients: recipStrs}
		if err := c.store.Save(rec); err != nil {
			return err
		}
		c.emit(ctx, j, plugin.EventRunSealed, rec, false)
	}

	rec.State = plugin.StateUploading
	if err := c.store.Save(rec); err != nil {
		return err
	}
	if err := c.upload(ctx, j, rec, stg); err != nil {
		if ctx.Err() != nil {
			return c.interrupted(rec)
		}
		return err
	}
	var failure *plugin.RunError
	for _, s := range rec.Sinks {
		if s.Required && s.State != plugin.SinkSucceeded {
			failure = s.Error
			if failure == nil {
				failure = plugin.Errorf(plugin.CodeInternal, "sink %s did not finish", s.Name)
			}
			break
		}
	}
	if failure != nil {
		c.finishFailure(ctx, j, rec, failure, sum)
		return nil
	}
	now := c.now().UTC()
	rec.State, rec.FinishedAt, rec.Error, rec.NextAttemptAt = plugin.StateSucceeded, &now, nil, nil
	if err := c.store.Save(rec); err != nil {
		return err
	}
	c.store.RemoveRunFiles(j.name, rec.Run)
	if err := j.src.Release(ctx, ref, plugin.Outcome{Success: true}); err != nil {
		c.log.Warn("release failed; it will be retried on the next ship", "job", j.name, "run", rec.Run, "err", err)
	}
	sum.Succeeded++
	c.emit(ctx, j, plugin.EventRunSucceeded, rec, true)
	return nil
}

// interrupted records a cancelled attempt as due for retry without counting it.
func (c *Core) interrupted(rec *plugin.RunRecord) error {
	now := c.now().UTC()
	rec.State, rec.NextAttemptAt = plugin.StateRetrying, &now
	_ = c.store.Save(rec)
	return context.Canceled
}

// finishFailure ends an attempt that failed: schedule a retry or fail finally.
func (c *Core) finishFailure(ctx context.Context, j *jobRT, rec *plugin.RunRecord, re *plugin.RunError, sum *Summary) {
	ref := plugin.RunRef{Job: j.name, ID: rec.Run}
	rec.Attempts++
	rec.Error = re
	now := c.now().UTC()
	if permanent(re.Code) || rec.Attempts >= j.cfg.Retry.MaxAttempts {
		rec.State, rec.FinishedAt, rec.NextAttemptAt = plugin.StateFailed, &now, nil
		_ = c.store.Save(rec)
		c.store.RemoveRunFiles(j.name, rec.Run)
		if err := j.src.Release(ctx, ref, plugin.Outcome{Error: re}); err != nil {
			c.log.Warn("release failed", "job", j.name, "run", rec.Run, "err", err)
		}
		sum.Failed++
		c.emit(ctx, j, plugin.EventRunFailed, rec, true)
		return
	}
	next := now.Add(j.cfg.Retry.Backoff.D())
	rec.State, rec.NextAttemptAt = plugin.StateRetrying, &next
	_ = c.store.Save(rec)
	sum.Retrying++
	c.emit(ctx, j, plugin.EventRunFailed, rec, false)
}

// permanent errors cannot be fixed by trying again.
func permanent(code string) bool {
	switch code {
	case plugin.CodeSourceInvalid, plugin.CodePermissions, plugin.CodeDuplicateRun, plugin.CodeTooLarge:
		return true
	}
	return false
}

func (c *Core) stagedMatches(rec *plugin.RunRecord, path string) bool {
	if rec.Seal == nil {
		return false
	}
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	return err == nil && n == rec.Seal.Bytes && hex.EncodeToString(h.Sum(nil)) == rec.Seal.SHA256
}

// recipients returns the job's configured recipients plus those in its
// recipients_file, read afresh so a rotated file applies to the next run. A
// missing, unreadable or empty file fails the run: nothing is sealed to a
// partial set.
func (c *Core) recipients(j *jobRT) ([]age.Recipient, []string, error) {
	recips, strs := slices.Clone(j.recipients), slices.Clone(j.recipStrs)
	if j.cfg.RecipientsFile == "" {
		return recips, strs, nil
	}
	b, err := c.secrets.ReadFile(j.cfg.RecipientsFile)
	if err != nil {
		return nil, nil, plugin.Errorf(plugin.CodeSeal, "recipients_file: %v", err)
	}
	more, err := config.ParseRecipientsFile(b)
	if err != nil {
		return nil, nil, plugin.Errorf(plugin.CodeSeal, "recipients_file: %v", err)
	}
	for _, s := range more {
		r, err := config.ParseRecipient(s)
		if err != nil {
			return nil, nil, plugin.Errorf(plugin.CodeSeal, "recipients_file: %v", err)
		}
		recips, strs = append(recips, r), append(strs, s)
	}
	return recips, strs, nil
}

func (c *Core) sealToStaging(ctx context.Context, j *jobRT, run plugin.Run, path string, recips []age.Recipient) (*seal.Result, error) {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, plugin.Errorf(plugin.CodeSeal, "staging: %v", err)
	}
	res, err := seal.Seal(ctx, run, f, seal.Options{
		Job: j.name, Run: run.Ref().ID, Recipients: recips, ZstdLevel: j.cfg.ZstdLevel,
		MaxPlainBytes: j.cfg.MaxPlainBytes, Tool: Version(), Now: c.now,
	})
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
		return nil, err
	}
	return res, nil
}

// upload puts the staged object to every sink that has not succeeded yet.
// Sink failures are recorded in rec; the error return is for context
// cancellation and local I/O problems.
func (c *Core) upload(ctx context.Context, j *jobRT, rec *plugin.RunRecord, stg string) error {
	f, err := os.Open(stg)
	if err != nil {
		return err
	}
	defer f.Close()
	var sha [32]byte
	b, _ := hex.DecodeString(rec.Seal.SHA256)
	copy(sha[:], b)
	obj := plugin.Object{Job: j.name, Run: rec.Run, Size: rec.Seal.Bytes, SHA256: sha, Body: f, Summary: plugin.Summary{
		Job: j.name, Run: rec.Run, Bytes: rec.Seal.Bytes, SHA256: rec.Seal.SHA256, Version: Version(),
	}}
	// rec.Sinks lists required sinks first, then optional ones (reconcileSinks).
	for i := range rec.Sinks {
		s := &rec.Sinks[i]
		if s.State == plugin.SinkSucceeded {
			continue
		}
		s.State = plugin.SinkUploading
		loc, err := c.sinks[s.Name].Put(ctx, obj, c.store.Checkpoint(j.name, rec.Run, s.Name))
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			s.State, s.Error = plugin.SinkFailed, &plugin.RunError{Code: plugin.CodeSinkPut, Message: err.Error(), Sink: s.Name}
			c.log.Warn("sink put failed", "job", j.name, "run", rec.Run, "sink", s.Name, "err", err)
		} else {
			s.State, s.Locator, s.Error = plugin.SinkSucceeded, &loc, nil
		}
		if err := c.store.Save(rec); err != nil {
			return err
		}
	}
	return nil
}

// Retry makes a finally failed run due again: its attempts, error and sink
// results are reset and the source puts it back in its claimed set.
func (c *Core) Retry(ctx context.Context, job, run string) error {
	j, ok := c.jobs[job]
	if !ok {
		return fmt.Errorf("unknown job %q", job)
	}
	if !plugin.RunIDRE.MatchString(run) {
		return fmt.Errorf("invalid run id %q", run)
	}
	rt, ok := j.src.(plugin.Retrier)
	if !ok {
		return fmt.Errorf("job %s: source type %q cannot retry runs", job, j.cfg.Source.Type)
	}
	unlock, err := c.store.Lock(ctx, job, c.lockWait)
	if err != nil {
		return err
	}
	defer unlock()
	rec, err := c.store.Load(job, run)
	if err != nil {
		return err
	}
	if rec != nil && rec.State != plugin.StateFailed {
		return fmt.Errorf("run %s/%s is %s, only failed runs can be retried", job, run, rec.State)
	}
	ref := plugin.RunRef{Job: job, ID: run}
	if err := rt.Retry(ctx, ref); err != nil {
		return err
	}
	if rec == nil {
		rec = c.newRecord(j, ref)
	}
	now := c.now().UTC()
	rec.State, rec.Attempts, rec.Error, rec.FinishedAt, rec.NextAttemptAt, rec.Seal = plugin.StateRetrying, 0, nil, nil, &now, nil
	reconcileSinks(j, rec)
	c.resetSinks(rec)
	c.store.RemoveRunFiles(job, run)
	return c.store.Save(rec)
}

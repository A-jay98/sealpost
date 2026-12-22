package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"time"

	"filippo.io/age"

	"github.com/a-jay98/sealpost/internal/config"
	"github.com/a-jay98/sealpost/internal/version"
	"github.com/a-jay98/sealpost/plugin"
)

// Options configure New.
type Options struct {
	Logger  *slog.Logger
	Secrets plugin.SecretResolver
	// Now overrides the clock (tests).
	Now func() time.Time
	// LockTimeout bounds the wait for another process holding a job lock
	// (default 30 minutes).
	LockTimeout time.Duration
}

// Core wires a config to plugin instances and runs the ship loop.
type Core struct {
	cfg       *config.Config
	log       *slog.Logger
	store     *Store
	now       func() time.Time
	lockWait  time.Duration
	sinks     map[string]plugin.Sink
	reporters map[string]plugin.Reporter
	jobs      map[string]*jobRT
	closers   []io.Closer
	pool      plugin.ClientPool
	secrets   plugin.SecretResolver
}

type jobRT struct {
	name       string
	cfg        config.Job
	src        plugin.Source
	recipients []age.Recipient
	recipStrs  []string
}

// New instantiates every configured plugin. Unknown types and invalid
// settings fail here, before any run is touched.
func New(cfg *config.Config, o Options) (*Core, error) {
	if o.Logger == nil {
		o.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.LockTimeout == 0 {
		o.LockTimeout = 30 * time.Minute
	}
	c := &Core{
		cfg: cfg, log: o.Logger, store: NewStore(cfg.StateDir), now: o.Now, lockWait: o.LockTimeout,
		secrets: o.Secrets, sinks: map[string]plugin.Sink{}, reporters: map[string]plugin.Reporter{}, jobs: map[string]*jobRT{},
	}
	deps := func(kind, name string) (plugin.Deps, error) {
		st, err := c.store.PluginDir(kind, name)
		if err != nil {
			return plugin.Deps{}, err
		}
		return plugin.Deps{Logger: o.Logger.With("plugin", kind+"/"+name), Secrets: o.Secrets, Clients: &c.pool, State: st, SpoolDir: cfg.SpoolDir, Instance: cfg.Instance, Controller: c}, nil
	}
	for _, name := range sortedKeys(cfg.Sinks) {
		d, err := deps("sink", name)
		if err != nil {
			return nil, err
		}
		s, err := plugin.NewSink(cfg.Sinks[name].Type, name, cfg.Sinks[name].Settings, d)
		if err != nil {
			return nil, fmt.Errorf("sink %q: %w", name, err)
		}
		c.sinks[name] = s
		c.track(s)
	}
	for _, name := range sortedKeys(cfg.Reporters) {
		d, err := deps("reporter", name)
		if err != nil {
			return nil, err
		}
		r, err := plugin.NewReporter(cfg.Reporters[name].Type, name, cfg.Reporters[name].Settings, d)
		if err != nil {
			return nil, fmt.Errorf("reporter %q: %w", name, err)
		}
		c.reporters[name] = r
		c.track(r)
	}
	for _, name := range cfg.JobNames() {
		jc := cfg.Jobs[name]
		d, err := deps("source", name)
		if err != nil {
			return nil, err
		}
		src, err := plugin.NewSource(jc.Source.Type, name, jc.Source.Settings, d)
		if err != nil {
			return nil, fmt.Errorf("job %q source: %w", name, err)
		}
		c.track(src)
		j := &jobRT{name: name, cfg: jc, src: src, recipStrs: jc.Recipients}
		for _, r := range jc.Recipients {
			rec, err := config.ParseRecipient(r)
			if err != nil {
				return nil, fmt.Errorf("job %q: %w", name, err)
			}
			j.recipients = append(j.recipients, rec)
		}
		c.jobs[name] = j
	}
	return c, nil
}

func (c *Core) track(v any) {
	if cl, ok := v.(io.Closer); ok {
		c.closers = append(c.closers, cl)
	}
}

// Close closes plugins that hold resources.
func (c *Core) Close() error {
	var errs []error
	for _, cl := range c.closers {
		errs = append(errs, cl.Close())
	}
	return errors.Join(errs...)
}

// Store exposes the state store (used by the CLI).
func (c *Core) Store() *Store { return c.store }

func sortedKeys[V any](m map[string]V) []string {
	k := make([]string, 0, len(m))
	for n := range m {
		k = append(k, n)
	}
	sort.Strings(k)
	return k
}

// ---- plugin.Controller ------------------------------------------------------

// Jobs lists the configured jobs.
func (c *Core) Jobs(ctx context.Context) ([]plugin.JobInfo, error) {
	var out []plugin.JobInfo
	for _, n := range c.cfg.JobNames() {
		j := c.cfg.Jobs[n]
		out = append(out, plugin.JobInfo{Name: n, Source: j.Source.Type, Sinks: j.Sinks, OptionalSinks: j.OptionalSinks, Reporters: j.Reporters})
	}
	return out, nil
}

// Runs returns up to limit records of a job, newest first.
func (c *Core) Runs(ctx context.Context, job string, limit int) ([]plugin.RunRecord, error) {
	if _, ok := c.jobs[job]; !ok {
		return nil, fmt.Errorf("unknown job %q", job)
	}
	recs, err := c.store.Records(job)
	if limit > 0 && len(recs) > limit {
		recs = recs[:limit]
	}
	return recs, err
}

// ErrNoControls is returned by Serve when no reporter offers controls.
var ErrNoControls = errors.New("no configured reporter offers controls")

// Serve hosts every reporter that implements plugin.Controls until ctx ends or
// one of them fails. It never writes run state.
func (c *Core) Serve(ctx context.Context) error {
	var hosted []string
	for _, n := range sortedKeys(c.reporters) {
		if _, ok := c.reporters[n].(plugin.Controls); ok {
			hosted = append(hosted, n)
		}
	}
	if len(hosted) == 0 {
		return ErrNoControls
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, len(hosted))
	for _, n := range hosted {
		go func() {
			err := c.reporters[n].(plugin.Controls).Serve(ctx, c)
			if err != nil {
				err = fmt.Errorf("reporter %q: %w", n, err)
			}
			errs <- err
		}()
	}
	var first error
	for range hosted {
		if err := <-errs; err != nil && first == nil {
			first = err
		}
		cancel() // one controls surface ending stops the rest
	}
	return first
}

// ---- events -----------------------------------------------------------------

func (c *Core) emit(ctx context.Context, j *jobRT, kind plugin.EventKind, rec *plugin.RunRecord, final bool) {
	ev := plugin.Event{Kind: kind, Instance: c.cfg.Instance, Time: c.now(), Job: j.name, Final: final}
	if rec != nil {
		ev.Record = rec.Clone()
	}
	for _, rn := range j.cfg.Reporters {
		if err := c.reporters[rn].Report(ctx, ev); err != nil {
			c.log.Warn("reporter failed", "reporter", rn, "event", kind, "job", j.name, "err", err)
		}
	}
}

func (c *Core) emitInventory(ctx context.Context) {
	jobs, _ := c.Jobs(ctx)
	for _, rn := range sortedKeys(c.reporters) {
		ev := plugin.Event{Kind: plugin.EventInventory, Instance: c.cfg.Instance, Time: c.now(), Jobs: jobs}
		if err := c.reporters[rn].Report(ctx, ev); err != nil {
			c.log.Warn("reporter failed", "reporter", rn, "event", ev.Kind, "err", err)
		}
	}
}

// Version is the tool version written to seal.json.
func Version() string { return version.Version }

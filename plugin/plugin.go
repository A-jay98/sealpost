// Package plugin defines the interfaces and shared types that sources, sinks
// and reporters implement, plus the registry they register with. It is public
// so that out-of-tree builds can add plugins.
package plugin

import (
	"context"
	"encoding/json"
	"io"
	"io/fs"
	"log/slog"
	"time"
)

// ---- Source ----------------------------------------------------------------

// Source produces runs. One Source instance serves exactly one job.
type Source interface {
	// Pending returns runs ready to claim, oldest first. Entries that can
	// never become valid runs (bad names, wrong file types) are moved aside by
	// the source itself so that a drain loop always terminates.
	Pending(ctx context.Context) ([]RunRef, error)
	// Claimed returns runs that were claimed but never released, oldest
	// first. It is how a restarted shipper finds in-flight and retrying runs.
	Claimed(ctx context.Context) ([]RunRef, error)
	// Claim takes exclusive ownership of a run so a producer can no longer
	// modify it, and returns a handle to read it. Claiming an already claimed
	// run reopens it. A *RunError describes a run that cannot be used; the
	// run stays claimed and the caller releases it with a failure outcome.
	// ErrDuplicate means a different run with this id is already claimed.
	Claim(ctx context.Context, ref RunRef) (Run, error)
	// Release finishes a claimed run. On success the source may delete it;
	// on final failure it must keep it for inspection.
	Release(ctx context.Context, ref RunRef, outcome Outcome) error
	// Reject moves an unclaimed run aside without reading it (for example a
	// duplicate id) so that it is no longer pending.
	Reject(ctx context.Context, ref RunRef, why *RunError) error
}

// Retrier is an optional Source capability: it makes a run that was finally
// released as failed claimable again (`sealpost retry`).
type Retrier interface {
	Retry(ctx context.Context, ref RunRef) error
}

// RunRef identifies a run.
type RunRef struct{ Job, ID string }

// Run is a claimed run.
type Run interface {
	Ref() RunRef
	// Manifest is the producer manifest, or nil if the producer wrote none.
	Manifest() *Manifest
	// Walk yields artifacts in stable lexical order of their path.
	Walk(ctx context.Context, fn func(Artifact) error) error
}

// Artifact is one regular file of a run.
type Artifact struct {
	Path    string // relative, slash-separated, canonical (see ValidArtifactPath)
	Size    int64
	Mode    fs.FileMode // permission bits only
	ModTime time.Time
	// Open returns the content. A reader must return a *RunError with code
	// "modified" instead of io.EOF when the file changed while it was read.
	Open func() (io.ReadCloser, error)
}

// Outcome tells a source how a run ended.
type Outcome struct {
	Success bool
	Error   *RunError // set when !Success
}

// ---- Sink ------------------------------------------------------------------

// Sink stores sealed objects. Splitting and cataloguing are its own business.
type Sink interface {
	// Put stores obj. It must be idempotent for the same (job, run): it uses
	// cp to resume a previous partial attempt and to skip work already done.
	// It retries transient errors itself and returns only on success or on a
	// permanent or exhausted error.
	Put(ctx context.Context, obj Object, cp Checkpoint) (Locator, error)
	// Open fetches a sealed object back as one verified stream.
	Open(ctx context.Context, loc Locator) (io.ReadCloser, error)
}

// Object is a sealed object staged on disk.
type Object struct {
	Job, Run string
	Size     int64
	SHA256   [32]byte
	Body     io.ReaderAt // re-readable: sinks may retry any byte range
	Summary  Summary     // non-secret metadata a sink may publish
}

// Summary is what a sink may publish next to the data (for example a caption).
// Artifact names and producer labels are never part of it.
type Summary struct {
	Job     string `json:"job"`
	Run     string `json:"run"`
	Bytes   int64  `json:"bytes"`
	SHA256  string `json:"sha256"`
	Version string `json:"version"`
}

// Locator is sink-specific JSON that is enough (with credentials) to fetch a
// sealed object back.
type Locator struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

// Checkpoint is a small per-(job, run, sink) store persisted by the core.
type Checkpoint interface {
	// Load decodes the saved value into v and reports whether one existed.
	Load(v any) (bool, error)
	Save(v any) error
}

// RefParser is an optional Sink capability: turn a human reference (a path, a
// URL, a key) into a Locator for restore.
type RefParser interface {
	ParseRef(ref string) (Locator, error)
}

// Lister is an optional Sink capability: discover runs of a job.
type Lister interface {
	List(ctx context.Context, job string) ([]Locator, error)
}

// ---- Reporter --------------------------------------------------------------

// Reporter receives run events and the job inventory.
type Reporter interface {
	// Report is best effort: an error is logged and never fails the run.
	Report(ctx context.Context, ev Event) error
}

// EventKind enumerates event kinds.
type EventKind string

const (
	EventRunClaimed   EventKind = "run.claimed"
	EventRunSealed    EventKind = "run.sealed"
	EventRunSucceeded EventKind = "run.succeeded"
	EventRunFailed    EventKind = "run.failed"
	EventInventory    EventKind = "inventory"
)

// Event is delivered to reporters.
type Event struct {
	Kind     EventKind
	Instance string // config "instance", for multi-host reporters
	Time     time.Time
	Job      string
	Record   *RunRecord // nil for inventory; a private snapshot
	Final    bool       // run.failed: no more automatic retries
	Jobs     []JobInfo  // inventory only
}

// JobInfo describes a configured job.
type JobInfo struct {
	Name          string   `json:"name"`
	Source        string   `json:"source"`
	Sinks         []string `json:"sinks"`
	OptionalSinks []string `json:"optional_sinks,omitempty"`
	Reporters     []string `json:"reporters,omitempty"`
}

// Controls is an optional Reporter capability: a long-running interactive
// surface hosted by `sealpost serve`.
type Controls interface {
	Serve(ctx context.Context, c Controller) error
}

// Controller is implemented by the core over the state directory (read-only).
type Controller interface {
	Jobs(ctx context.Context) ([]JobInfo, error)
	// Runs returns up to limit records of job, newest first.
	Runs(ctx context.Context, job string, limit int) ([]RunRecord, error)
}

// ---- Registry dependencies -------------------------------------------------

// Deps is handed to every plugin factory.
type Deps struct {
	Logger     *slog.Logger
	Secrets    SecretResolver
	Clients    *ClientPool
	State      string // private, persistent state dir for this plugin instance (may be empty in restore mode)
	SpoolDir   string // root of per-job spool directories (config spool_dir)
	Instance   string // config "instance"
	Controller Controller
}

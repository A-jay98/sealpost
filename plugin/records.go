package plugin

import (
	"encoding/json"
	"fmt"
	"time"
)

// Run states.
const (
	StateClaimed   = "claimed"
	StateSealing   = "sealing"
	StateUploading = "uploading"
	StateSucceeded = "succeeded"
	StateRetrying  = "retrying"
	StateFailed    = "failed"
)

// Per-sink states.
const (
	SinkPending   = "pending"
	SinkUploading = "uploading"
	SinkSucceeded = "succeeded"
	SinkFailed    = "failed"
)

// Error codes: a closed set (see docs/schemas/run-record.v1.schema.json).
const (
	CodeSourceInvalid = "source_invalid"
	CodePermissions   = "permissions"
	CodeModified      = "modified"
	CodeDuplicateRun  = "duplicate_run"
	CodeTooLarge      = "too_large"
	CodeSourceIO      = "source_io"
	CodeSeal          = "seal"
	CodeSinkPut       = "sink_put"
	CodeInternal      = "internal"
)

// RunError is a run failure with a stable code. It is an error and is stored
// in run records.
type RunError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Sink    string `json:"sink,omitempty"`
}

func (e *RunError) Error() string {
	if e.Sink != "" {
		return fmt.Sprintf("%s (%s): %s", e.Code, e.Sink, e.Message)
	}
	return e.Code + ": " + e.Message
}

// Errorf builds a RunError.
func Errorf(code, format string, args ...any) *RunError {
	return &RunError{Code: code, Message: fmt.Sprintf(format, args...)}
}

// ErrDuplicate may be returned by a Source.Claim that finds another run with
// the same id; the core then rejects the new run.
var ErrDuplicate = Errorf(CodeDuplicateRun, "a run with this id already exists")

// RunRecord is sealpost's record of one run (state/<job>/runs/<run>.json). The
// status files use the same shape.
type RunRecord struct {
	Version       int          `json:"version"`
	Job           string       `json:"job"`
	Run           string       `json:"run"`
	State         string       `json:"state"`
	Final         *bool        `json:"final,omitempty"` // status files only
	Attempts      int          `json:"attempts"`
	NextAttemptAt *time.Time   `json:"next_attempt_at"`
	ClaimedAt     *time.Time   `json:"claimed_at"`
	FinishedAt    *time.Time   `json:"finished_at"`
	Error         *RunError    `json:"error"`
	Plain         *PlainInfo   `json:"plain,omitempty"`
	Seal          *SealInfo    `json:"seal"`
	Sinks         []SinkResult `json:"sinks"`
}

// PlainInfo counts the unsealed content.
type PlainInfo struct {
	Artifacts int   `json:"artifacts"`
	Bytes     int64 `json:"bytes"`
}

// SealInfo describes the sealed object.
type SealInfo struct {
	Format     string   `json:"format"`
	Bytes      int64    `json:"bytes"`
	SHA256     string   `json:"sha256"`
	Recipients []string `json:"recipients,omitempty"`
}

// SinkResult is the per-sink part of a run record.
type SinkResult struct {
	Name     string    `json:"name"`
	State    string    `json:"state"`
	Required bool      `json:"required"`
	Locator  *Locator  `json:"locator"`
	Error    *RunError `json:"error"`
}

// Terminal reports whether the run needs no further work.
func (r *RunRecord) Terminal() bool {
	return r.State == StateSucceeded || r.State == StateFailed
}

// Clone returns a deep copy (via JSON, records are small).
func (r *RunRecord) Clone() *RunRecord {
	b, _ := json.Marshal(r)
	var c RunRecord
	_ = json.Unmarshal(b, &c)
	return &c
}

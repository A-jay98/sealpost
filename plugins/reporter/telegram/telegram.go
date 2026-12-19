// Package telegram is a reporter that keeps one pinned status message in a
// "Status" topic, posts final failures (and optionally per-run notices), and
// can answer /status and /jobs commands through `sealpost serve`. See
// docs/design.md section 8.2.
package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/a-jay98/sealpost/internal/fsutil"
	"github.com/a-jay98/sealpost/plugin"
	tg "github.com/a-jay98/sealpost/plugins/internal/telegram"
)

func init() { plugin.RegisterReporter("telegram", New) }

const (
	defaultStatusTopic = "Status"
	maxText            = 4000 // Bot API limit is 4096
	pollTimeout        = 30 * time.Second
)

// ControlsSettings configures the interactive commands.
type ControlsSettings struct {
	AllowedUserIDs []int64 `json:"allowed_user_ids"`
}

// Settings of the telegram reporter.
type Settings struct {
	BotTokenFile string `json:"bot_token_file"`
	ChatID       int64  `json:"chat_id"`
	APIURL       string `json:"api_url"`
	// StatusTopic is the name of the topic created for the status message.
	StatusTopic string `json:"status_topic"`
	// StatusTopicID uses an existing topic instead of creating one.
	StatusTopicID int64 `json:"status_topic_id"`
	// Topics maps a job to the topic for its failure messages and notices.
	// Jobs without an entry post into the status topic.
	Topics map[string]int64 `json:"topics"`
	// Notices posts a silent message for every finished run.
	Notices  bool              `json:"notices"`
	Controls *ControlsSettings `json:"controls"`
}

// Reporter implements plugin.Reporter.
type Reporter struct {
	set   Settings
	cl    *tg.Client
	log   *slog.Logger
	state string
	d     plugin.Deps
	now   func() time.Time
	mu    sync.Mutex
}

// controlled adds plugin.Controls to a Reporter that has controls configured.
type controlled struct {
	*Reporter
	allowed map[int64]bool
}

// New is the registry factory. The result also implements plugin.Controls when
// settings.controls is present.
func New(name string, cfg json.RawMessage, d plugin.Deps) (plugin.Reporter, error) {
	var s Settings
	if err := plugin.DecodeSettings(cfg, &s); err != nil {
		return nil, err
	}
	if s.BotTokenFile == "" {
		return nil, errors.New("settings: bot_token_file is required")
	}
	if s.ChatID == 0 {
		return nil, errors.New("settings: chat_id is required")
	}
	if s.StatusTopic == "" {
		s.StatusTopic = defaultStatusTopic
	}
	if d.State == "" {
		return nil, errors.New("telegram reporter needs a state dir")
	}
	cl, err := tg.Shared(d, s.BotTokenFile, s.APIURL)
	if err != nil {
		return nil, err
	}
	log := d.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	r := &Reporter{set: s, cl: cl, log: log, state: d.State, d: d, now: time.Now}
	if s.Controls == nil {
		return r, nil
	}
	if len(s.Controls.AllowedUserIDs) == 0 {
		return nil, errors.New("settings: controls.allowed_user_ids must not be empty")
	}
	c := &controlled{Reporter: r, allowed: map[int64]bool{}}
	for _, id := range s.Controls.AllowedUserIDs {
		c.allowed[id] = true
	}
	return c, nil
}

// ---- state --------------------------------------------------------------------

type chatState struct {
	TopicID   int64 `json:"topic_id"`
	MessageID int64 `json:"message_id"`
	Pinned    bool  `json:"pinned"`
}

// lockState takes the in-process and cross-process lock for status.json.
func (r *Reporter) lockState() (func(), error) {
	r.mu.Lock()
	lk, err := os.OpenFile(filepath.Join(r.state, "status.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		r.mu.Unlock()
		return nil, err
	}
	if err := unix.Flock(int(lk.Fd()), unix.LOCK_EX); err != nil {
		lk.Close()
		r.mu.Unlock()
		return nil, err
	}
	return func() {
		_ = unix.Flock(int(lk.Fd()), unix.LOCK_UN)
		lk.Close()
		r.mu.Unlock()
	}, nil
}

func (r *Reporter) statePath() string { return filepath.Join(r.state, "status.json") }

func (r *Reporter) loadState() (chatState, error) {
	all := map[string]chatState{}
	b, err := os.ReadFile(r.statePath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return chatState{}, nil
		}
		return chatState{}, err
	}
	if err := json.Unmarshal(b, &all); err != nil {
		return chatState{}, fmt.Errorf("corrupt %s: %w", r.statePath(), err)
	}
	return all[strconv.FormatInt(r.set.ChatID, 10)], nil
}

func (r *Reporter) saveState(st chatState) error {
	all := map[string]chatState{}
	if b, err := os.ReadFile(r.statePath()); err == nil {
		_ = json.Unmarshal(b, &all)
	}
	all[strconv.FormatInt(r.set.ChatID, 10)] = st
	b, _ := json.MarshalIndent(all, "", "  ")
	return fsutil.WriteAtomic(r.statePath(), append(b, '\n'), 0o600)
}

// ---- Report -------------------------------------------------------------------

// Report refreshes the pinned status message and posts failures and notices.
func (r *Reporter) Report(ctx context.Context, ev plugin.Event) error {
	var errs []error
	if err := r.refreshStatus(ctx, ev); err != nil {
		errs = append(errs, fmt.Errorf("status message: %w", err))
	}
	if text, silent := r.notice(ev); text != "" {
		if _, err := r.cl.SendMessage(ctx, r.set.ChatID, r.jobTopic(ev.Job), text, silent); err != nil {
			errs = append(errs, fmt.Errorf("notice: %w", err))
		}
	}
	return errors.Join(errs...)
}

func (r *Reporter) notice(ev plugin.Event) (text string, silent bool) {
	rec := ev.Record
	if rec == nil {
		return "", true
	}
	switch {
	case ev.Kind == plugin.EventRunFailed && ev.Final:
		return fmt.Sprintf("❌ %s: run %s failed for good\n%s", rec.Job, rec.Run, errText(rec)), false
	case ev.Kind == plugin.EventRunFailed && r.set.Notices:
		return fmt.Sprintf("⚠️ %s: run %s failed, will retry (attempt %d)\n%s", rec.Job, rec.Run, rec.Attempts, errText(rec)), true
	case ev.Kind == plugin.EventRunSucceeded && r.set.Notices:
		return fmt.Sprintf("✅ %s: run %s sealed %s", rec.Job, rec.Run, sealedSize(rec)), true
	}
	return "", true
}

func errText(rec *plugin.RunRecord) string {
	if rec.Error == nil {
		return "no error recorded"
	}
	return rec.Error.Error()
}

// jobTopic is where a job's failures and notices go: its configured topic,
// else the status topic.
func (r *Reporter) jobTopic(job string) int64 {
	if id := r.set.Topics[job]; id != 0 {
		return id
	}
	unlock, err := r.lockState()
	if err != nil {
		return r.set.StatusTopicID
	}
	defer unlock()
	if st, err := r.loadState(); err == nil && st.TopicID != 0 {
		return st.TopicID
	}
	return r.set.StatusTopicID
}

// refreshStatus renders all jobs and edits (or first creates and pins) the
// status message.
func (r *Reporter) refreshStatus(ctx context.Context, ev plugin.Event) error {
	unlock, err := r.lockState()
	if err != nil {
		return err
	}
	defer unlock()
	text, err := r.render(ctx, ev.Record)
	if err != nil {
		return err
	}
	st, err := r.loadState()
	if err != nil {
		return err
	}
	if st.TopicID == 0 {
		st.TopicID = r.set.StatusTopicID
	}
	for try := 0; try < 3; try++ {
		if st.TopicID == 0 {
			id, err := r.cl.CreateForumTopic(ctx, r.set.ChatID, r.set.StatusTopic)
			if err != nil {
				return fmt.Errorf("create topic %q (does the chat have topics enabled and may the bot manage them?): %w", r.set.StatusTopic, err)
			}
			st.TopicID = id
			if err := r.saveState(st); err != nil {
				return err
			}
		}
		if st.MessageID == 0 {
			m, err := r.cl.SendMessage(ctx, r.set.ChatID, st.TopicID, text, true)
			if err != nil {
				if gone(err, "thread not found") && r.set.StatusTopicID == 0 {
					st = chatState{}
					continue
				}
				return err
			}
			st.MessageID, st.Pinned = m.MessageID, false
			if err := r.saveState(st); err != nil {
				return err
			}
		} else if err := r.cl.EditMessageText(ctx, r.set.ChatID, st.MessageID, text); err != nil {
			switch {
			case gone(err, "message to edit not found"), gone(err, "MESSAGE_ID_INVALID"):
				st.MessageID, st.Pinned = 0, false
			case gone(err, "thread not found") && r.set.StatusTopicID == 0:
				st = chatState{}
			default:
				return err
			}
			continue
		}
		if !st.Pinned {
			if err := r.cl.PinChatMessage(ctx, r.set.ChatID, st.MessageID); err != nil {
				return fmt.Errorf("pin: %w", err)
			}
			st.Pinned = true
			return r.saveState(st)
		}
		return nil
	}
	return errors.New("status message could not be recreated")
}

func gone(err error, what string) bool {
	var ae *tg.APIError
	return errors.As(err, &ae) && ae.Code == 400 && strings.Contains(ae.Description, what)
}

// ---- rendering ----------------------------------------------------------------

// render builds the summary of every job. overlay (an event's record, which may
// be newer than what the controller sees) replaces or extends its job's runs.
func (r *Reporter) render(ctx context.Context, overlay *plugin.RunRecord) (string, error) {
	jobs, err := r.d.Controller.Jobs(ctx)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	fmt.Fprintf(&b, "sealpost status")
	if r.d.Instance != "" {
		fmt.Fprintf(&b, " (%s)", r.d.Instance)
	}
	fmt.Fprintf(&b, "\nas of %s\n", r.now().UTC().Format("2006-01-02 15:04Z"))
	if len(jobs) == 0 {
		b.WriteString("\nno jobs configured")
	}
	for _, j := range jobs {
		recs, err := r.d.Controller.Runs(ctx, j.Name, 1)
		if err != nil {
			return "", err
		}
		if overlay != nil && overlay.Job == j.Name && (len(recs) == 0 || recs[0].Run == overlay.Run || newer(overlay, &recs[0])) {
			recs = []plugin.RunRecord{*overlay}
		}
		b.WriteString("\n" + r.jobLine(j.Name, recs))
	}
	return clip(b.String()), nil
}

func newer(a, b *plugin.RunRecord) bool {
	return a.ClaimedAt != nil && (b.ClaimedAt == nil || a.ClaimedAt.After(*b.ClaimedAt))
}

func clip(s string) string {
	if len(s) <= maxText {
		return s
	}
	s = s[:maxText]
	for len(s) > 0 && s[len(s)-1]&0xC0 == 0x80 { // do not cut a UTF-8 sequence
		s = s[:len(s)-1]
	}
	if i := strings.LastIndex(s, "\n"); i > 0 {
		s = s[:i]
	}
	return s + "\n…"
}

func (r *Reporter) jobLine(job string, recs []plugin.RunRecord) string {
	if len(recs) == 0 {
		return "⚪ " + job + ": no runs yet"
	}
	rec := recs[0]
	icon, what := "🔄", rec.State
	switch rec.State {
	case plugin.StateSucceeded:
		icon, what = "✅", "ok"
	case plugin.StateFailed:
		icon, what = "❌", "FAILED"
		if rec.Error != nil {
			what += " (" + rec.Error.Code + ")"
		}
	case plugin.StateRetrying:
		icon, what = "⚠️", "retrying"
		if rec.Error != nil {
			what += " (" + rec.Error.Code + ")"
		}
	}
	line := fmt.Sprintf("%s %s: %s %s", icon, job, what, r.age(rec))
	if rec.State == plugin.StateSucceeded {
		line += ", " + sealedSize(&rec)
	}
	return line
}

func (r *Reporter) age(rec plugin.RunRecord) string {
	t := rec.FinishedAt
	if t == nil {
		t = rec.ClaimedAt
	}
	if t == nil {
		return ""
	}
	d := r.now().Sub(*t)
	switch {
	case d < time.Minute:
		return "just now"
	case d < time.Hour:
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	case d < 48*time.Hour:
		return fmt.Sprintf("%dh ago", int(d.Hours()))
	}
	return fmt.Sprintf("%dd ago", int(d.Hours()/24))
}

func sealedSize(rec *plugin.RunRecord) string {
	if rec.Seal == nil {
		return "size unknown"
	}
	return humanBytes(rec.Seal.Bytes)
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGT"[exp])
}

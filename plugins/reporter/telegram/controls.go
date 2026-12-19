package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/a-jay98/sealpost/internal/fsutil"
	"github.com/a-jay98/sealpost/plugin"
	tg "github.com/a-jay98/sealpost/plugins/internal/telegram"
)

const helpText = "/status [job] - last runs\n/jobs - configured jobs"

// Serve long-polls for commands until ctx ends. Only one process may poll per
// bot token, which is why `sealpost ship` never calls it.
func (c *controlled) Serve(ctx context.Context, ctl plugin.Controller) error {
	offset := c.loadOffset()
	backoff := time.Second
	for ctx.Err() == nil {
		ups, err := c.cl.GetUpdates(ctx, offset, pollTimeout)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			var ae *tg.APIError
			if errors.As(err, &ae) && (ae.Code == 401 || ae.Code == 403 || ae.Code == 404) {
				return fmt.Errorf("telegram rejected the bot token: %w", err) // permanent: let the unit fail visibly
			}
			c.log.Warn("getUpdates failed", "err", err, "retry_in", backoff)
			if !sleep(ctx, backoff) {
				break
			}
			backoff = min(backoff*2, time.Minute)
			continue
		}
		backoff = time.Second
		for _, u := range ups {
			offset = max(offset, u.UpdateID+1)
			if u.Message != nil {
				c.handle(ctx, ctl, u.Message)
			}
		}
		if len(ups) > 0 {
			c.saveOffset(offset)
		}
	}
	return nil
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (c *controlled) offsetPath() string { return filepath.Join(c.state, "offset.json") }

func (c *controlled) loadOffset() int64 {
	var v struct {
		Offset int64 `json:"offset"`
	}
	if b, err := os.ReadFile(c.offsetPath()); err == nil {
		_ = json.Unmarshal(b, &v)
	}
	return v.Offset
}

func (c *controlled) saveOffset(o int64) {
	b, _ := json.Marshal(map[string]int64{"offset": o})
	if err := fsutil.WriteAtomic(c.offsetPath(), b, 0o600); err != nil {
		c.log.Warn("cannot save update offset", "err", err)
	}
}

// authorized accepts only the configured chat and the allowed users.
func (c *controlled) authorized(m *tg.Message) bool {
	return m.Chat.ID == c.set.ChatID && m.From != nil && c.allowed[m.From.ID]
}

func (c *controlled) handle(ctx context.Context, ctl plugin.Controller, m *tg.Message) {
	if !c.authorized(m) {
		c.log.Debug("ignoring message from unauthorised chat or user")
		return
	}
	cmd, arg, ok := parseCommand(m.Text)
	if !ok {
		return
	}
	var text string
	var err error
	switch cmd {
	case "status":
		text, err = c.statusReply(ctx, ctl, arg)
	case "jobs":
		text, err = c.jobsReply(ctx, ctl)
	case "start", "help":
		text = helpText
	default:
		text = "unknown command\n" + helpText
	}
	if err != nil {
		c.log.Warn("command failed", "command", cmd, "err", err)
		text = "error: " + err.Error()
	}
	var thread int64
	if m.IsTopicMessage {
		thread = m.MessageThreadID
	}
	if _, err := c.cl.SendMessage(ctx, c.set.ChatID, thread, clip(text), true); err != nil {
		c.log.Warn("cannot send reply", "err", err)
	}
}

// parseCommand splits "/status@bot arg" into ("status", "arg").
func parseCommand(text string) (cmd, arg string, ok bool) {
	text = strings.TrimSpace(text)
	if !strings.HasPrefix(text, "/") {
		return "", "", false
	}
	first, rest, _ := strings.Cut(text[1:], " ")
	first, _, _ = strings.Cut(first, "@")
	return strings.ToLower(first), strings.TrimSpace(rest), first != ""
}

func (c *controlled) statusReply(ctx context.Context, ctl plugin.Controller, job string) (string, error) {
	if job == "" {
		return c.render(ctx, nil)
	}
	recs, err := ctl.Runs(ctx, job, 5)
	if err != nil {
		return "", err
	}
	if len(recs) == 0 {
		return job + ": no runs yet", nil
	}
	var b strings.Builder
	b.WriteString(c.jobLine(job, recs[:1]))
	for _, rec := range recs {
		fmt.Fprintf(&b, "\n- %s: %s", rec.Run, rec.State)
		if rec.Seal != nil {
			b.WriteString(", " + humanBytes(rec.Seal.Bytes))
		}
		if a := c.age(rec); a != "" {
			b.WriteString(", " + a)
		}
		if rec.Error != nil {
			b.WriteString("\n    " + rec.Error.Error())
		}
	}
	return b.String(), nil
}

func (c *controlled) jobsReply(ctx context.Context, ctl plugin.Controller) (string, error) {
	jobs, err := ctl.Jobs(ctx)
	if err != nil {
		return "", err
	}
	if len(jobs) == 0 {
		return "no jobs configured", nil
	}
	var b strings.Builder
	for i, j := range jobs {
		if i > 0 {
			b.WriteString("\n")
		}
		fmt.Fprintf(&b, "%s: source %s, sinks %s", j.Name, j.Source, strings.Join(j.Sinks, ", "))
		if len(j.OptionalSinks) > 0 {
			fmt.Fprintf(&b, " (optional: %s)", strings.Join(j.OptionalSinks, ", "))
		}
	}
	return b.String(), nil
}

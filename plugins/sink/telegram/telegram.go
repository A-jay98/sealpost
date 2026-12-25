// Package telegram is a sink that stores sealed objects in a Telegram forum
// supergroup or a private chat: one topic per job and one document per run. An
// object over the upload limit is cut into parts, followed by a small JSON
// index document that makes it restorable. See docs/design.md section 8.1.
package telegram

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sys/unix"

	"github.com/a-jay98/sealpost/internal/fsutil"
	"github.com/a-jay98/sealpost/plugin"
	tg "github.com/a-jay98/sealpost/plugins/internal/telegram"
)

func init() { plugin.RegisterSink("telegram", New) }

const (
	defaultPartBytes = 19 << 20
	maxPartBytes     = tg.MaxDownload
	// Bots may upload 50 MB; leave room for the rest of the request.
	defaultSingleBytes = 49_000_000
	// A local Bot API server (api_url, run with --local) takes 2000 MB.
	maxSingleBytes = 2_000_000_000
	maxIndexBytes  = 8 << 20
)

// Settings of the telegram sink.
type Settings struct {
	BotTokenFile string           `json:"bot_token_file"`
	ChatID       int64            `json:"chat_id"` // required to store; restore reads it from the locator
	APIURL       string           `json:"api_url"`
	SingleBytes  int64            `json:"single_bytes"` // largest object sent as one document
	PartBytes    int64            `json:"part_bytes"`   // part size of larger objects
	Topics       map[string]int64 `json:"topics"`       // job -> existing topic id
}

// Sink implements plugin.Sink and plugin.RefParser.
type Sink struct {
	set    Settings
	cl     *tg.Client
	log    *slog.Logger
	state  string
	topics sync.Mutex
}

// New is the registry factory.
func New(name string, cfg json.RawMessage, d plugin.Deps) (plugin.Sink, error) {
	var s Settings
	if err := plugin.DecodeSettings(cfg, &s); err != nil {
		return nil, err
	}
	if s.BotTokenFile == "" {
		return nil, errors.New("settings: bot_token_file is required")
	}
	if s.SingleBytes == 0 {
		s.SingleBytes = defaultSingleBytes
		if s.PartBytes != 0 {
			s.SingleBytes = s.PartBytes
		}
	}
	if s.SingleBytes < 1 || s.SingleBytes > maxSingleBytes {
		return nil, fmt.Errorf("settings: single_bytes must be between 1 and %d (bots can upload at most 2000 MB)", maxSingleBytes)
	}
	if s.SingleBytes > defaultSingleBytes && (s.APIURL == "" || strings.TrimRight(s.APIURL, "/") == tg.DefaultAPIURL) {
		return nil, fmt.Errorf("settings: single_bytes over %d needs api_url to name a local Bot API server (%s takes at most 50 MB)", defaultSingleBytes, tg.DefaultAPIURL)
	}
	if s.PartBytes == 0 {
		s.PartBytes = defaultPartBytes
	}
	if s.PartBytes < 1 || s.PartBytes > maxPartBytes {
		return nil, fmt.Errorf("settings: part_bytes must be between 1 and %d (getFile serves at most 20 MB)", maxPartBytes)
	}
	cl, err := tg.Shared(d, s.BotTokenFile, s.APIURL)
	if err != nil {
		return nil, err
	}
	log := d.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Sink{set: s, cl: cl, log: log, state: d.State}, nil
}

// ---- documents -------------------------------------------------------------

type indexPart struct {
	N         int    `json:"n"`
	Bytes     int64  `json:"bytes"`
	SHA256    string `json:"sha256"`
	MessageID int64  `json:"message_id"`
	FileID    string `json:"file_id"`
}

type indexSealed struct {
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

type indexDoc struct {
	Version int         `json:"version"`
	Job     string      `json:"job"`
	Run     string      `json:"run"`
	ChatID  int64       `json:"chat_id"`
	TopicID int64       `json:"topic_id"`
	Sealed  indexSealed `json:"sealed"`
	Parts   []indexPart `json:"parts"`
}

type locData struct {
	ChatID         int64  `json:"chat_id"`
	TopicID        int64  `json:"topic_id"`
	IndexMessageID int64  `json:"index_message_id,omitempty"`
	IndexFileID    string `json:"index_file_id,omitempty"`
	// Index replaces the index message: for an object sent as one document,
	// which has none, and for an index saved by hand (see index.go).
	Index *indexDoc `json:"index,omitempty"`
}

// checkpoint is what Put persists after every sent part.
type checkpoint struct {
	SHA256    string      `json:"sha256"` // of the sealed object this belongs to
	ChatID    int64       `json:"chat_id"`
	PartBytes int64       `json:"part_bytes"`
	TopicID   int64       `json:"topic_id"`
	Parts     []indexPart `json:"parts"`
	IndexMsg  int64       `json:"index_message_id,omitempty"`
	IndexFile string      `json:"index_file_id,omitempty"`
}

func locator(l locData) plugin.Locator {
	b, _ := json.Marshal(l)
	return plugin.Locator{Type: "telegram", Data: b}
}

// ---- Put ---------------------------------------------------------------------

func (s *Sink) Put(ctx context.Context, obj plugin.Object, cp plugin.Checkpoint) (plugin.Locator, error) {
	if s.set.ChatID == 0 {
		return plugin.Locator{}, errors.New("settings: chat_id is required to store objects")
	}
	if obj.Size <= 0 {
		return plugin.Locator{}, errors.New("empty sealed object")
	}
	want := hex.EncodeToString(obj.SHA256[:])
	partBytes := s.set.PartBytes
	single := obj.Size <= s.set.SingleBytes
	if single {
		partBytes = obj.Size
	}
	var st checkpoint
	if _, err := cp.Load(&st); err != nil {
		return plugin.Locator{}, err
	}
	if st.SHA256 != want || st.PartBytes != partBytes || st.ChatID != s.set.ChatID {
		st = checkpoint{SHA256: want, PartBytes: partBytes, ChatID: s.set.ChatID} // different object or layout: start over
	}
	if st.IndexMsg != 0 {
		return locator(locData{ChatID: s.set.ChatID, TopicID: st.TopicID, IndexMessageID: st.IndexMsg, IndexFileID: st.IndexFile}), nil
	}
	if st.TopicID == 0 {
		t, err := s.topicFor(ctx, obj.Job)
		if err != nil {
			return plugin.Locator{}, err
		}
		st.TopicID = t
		if err := cp.Save(&st); err != nil {
			return plugin.Locator{}, err
		}
	}
	n := int((obj.Size + partBytes - 1) / partBytes)
	st.Parts = st.Parts[:min(len(st.Parts), n)]
	for i := len(st.Parts); i < n; i++ {
		off := int64(i) * partBytes
		size := min(partBytes, obj.Size-off)
		body := io.NewSectionReader(obj.Body, off, size)
		h := sha256.New()
		if _, err := io.CopyN(h, body, size); err != nil {
			return plugin.Locator{}, fmt.Errorf("read part %d: %w", i+1, err)
		}
		doc := tg.SendDocumentParams{ChatID: s.set.ChatID, ThreadID: st.TopicID, Silent: true, Body: body, Size: size, Filename: partName(obj.Job, obj.Run, i+1, n)}
		if single {
			doc.Filename, doc.Silent, doc.Caption = singleName(obj.Job, obj.Run), false, caption(obj, n)
		}
		msg, err := s.cl.SendDocument(ctx, doc)
		if err != nil {
			return plugin.Locator{}, fmt.Errorf("send part %d/%d: %w", i+1, n, err)
		}
		if msg.Document == nil {
			return plugin.Locator{}, fmt.Errorf("send part %d/%d: reply has no document", i+1, n)
		}
		st.Parts = append(st.Parts, indexPart{N: i + 1, Bytes: size, SHA256: hex.EncodeToString(h.Sum(nil)), MessageID: msg.MessageID, FileID: msg.Document.FileID})
		if err := cp.Save(&st); err != nil {
			return plugin.Locator{}, err
		}
	}
	doc := indexDoc{Version: 1, Job: obj.Job, Run: obj.Run, ChatID: s.set.ChatID, TopicID: st.TopicID,
		Sealed: indexSealed{Bytes: obj.Size, SHA256: want}, Parts: st.Parts}
	if single {
		return locator(locData{ChatID: s.set.ChatID, TopicID: st.TopicID, Index: &doc}), nil
	}
	b, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return plugin.Locator{}, err
	}
	b = append(b, '\n')
	msg, err := s.cl.SendDocument(ctx, tg.SendDocumentParams{
		ChatID: s.set.ChatID, ThreadID: st.TopicID, Body: bytes.NewReader(b), Size: int64(len(b)),
		Filename: fmt.Sprintf("%s-%s.index.json", obj.Job, obj.Run), Caption: caption(obj, n),
	})
	if err != nil {
		return plugin.Locator{}, fmt.Errorf("send index: %w", err)
	}
	if msg.Document == nil {
		return plugin.Locator{}, errors.New("send index: reply has no document")
	}
	st.IndexMsg, st.IndexFile = msg.MessageID, msg.Document.FileID
	if err := cp.Save(&st); err != nil {
		return plugin.Locator{}, err
	}
	return locator(locData{ChatID: s.set.ChatID, TopicID: st.TopicID, IndexMessageID: st.IndexMsg, IndexFileID: st.IndexFile}), nil
}

func caption(obj plugin.Object, parts int) string {
	sm := obj.Summary
	if sm.Job == "" {
		sm = plugin.Summary{Job: obj.Job, Run: obj.Run, Bytes: obj.Size, SHA256: hex.EncodeToString(obj.SHA256[:])}
	}
	size, save := humanBytes(sm.Bytes), "this file"
	if parts > 1 {
		size += fmt.Sprintf(" in %d parts", parts)
		save = "this file and its parts to one folder"
	}
	c := fmt.Sprintf("%s %s\n%s\nsha256 %s", sm.Job, sm.Run, size, sm.SHA256)
	if sm.Version != "" {
		c += "\nsealpost " + sm.Version
	}
	c += "\n\nTo restore: save " + save + ", then run\nsealpost restore --identity <age key file> <this file>\nhttps://github.com/a-jay98/sealpost#restore"
	return c
}

func humanBytes(n int64) string {
	const u = "KMGT"
	if n < 1024 {
		return strconv.FormatInt(n, 10) + " B"
	}
	f, i := float64(n)/1024, 0
	for f >= 1024 && i < len(u)-1 {
		f /= 1024
		i++
	}
	return fmt.Sprintf("%.1f %ciB", f, u[i])
}

// topicFor returns the topic of a job: the settings override, the cache in the
// plugin state dir, or a newly created one (cached under a file lock, since
// several ship processes may share the state dir).
func (s *Sink) topicFor(ctx context.Context, job string) (int64, error) {
	if id := s.set.Topics[job]; id != 0 {
		return id, nil
	}
	if s.state == "" {
		return 0, errors.New("no state dir to cache topic ids; set topics.<job> in settings")
	}
	s.topics.Lock()
	defer s.topics.Unlock()
	lk, err := os.OpenFile(filepath.Join(s.state, "topics.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return 0, err
	}
	defer lk.Close()
	if err := unix.Flock(int(lk.Fd()), unix.LOCK_EX); err != nil {
		return 0, err
	}
	defer func() { _ = unix.Flock(int(lk.Fd()), unix.LOCK_UN) }()

	path := filepath.Join(s.state, "topics.json")
	cache := map[string]map[string]int64{} // chat id -> job -> topic
	if b, err := os.ReadFile(path); err == nil {
		if err := json.Unmarshal(b, &cache); err != nil {
			return 0, fmt.Errorf("corrupt %s: %w", path, err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return 0, err
	}
	chat := strconv.FormatInt(s.set.ChatID, 10)
	if id := cache[chat][job]; id != 0 {
		return id, nil
	}
	id, err := s.cl.CreateForumTopic(ctx, s.set.ChatID, job)
	if err != nil {
		return 0, fmt.Errorf("create topic %q (is the chat a forum and the bot allowed to manage topics?): %w", job, err)
	}
	if cache[chat] == nil {
		cache[chat] = map[string]int64{}
	}
	cache[chat][job] = id
	b, _ := json.MarshalIndent(cache, "", "  ")
	if err := fsutil.WriteAtomic(path, append(b, '\n'), 0o600); err != nil {
		return 0, err
	}
	return id, nil
}

// ---- Open ------------------------------------------------------------------

// ageMagic starts every (binary) age file.
const ageMagic = "age-encryption.org/v1\n"

var (
	hexRe = regexp.MustCompile(`^[0-9a-f]{64}$`)
	// https://t.me/c/<chat>/<topic>/<msg> or https://t.me/c/<chat>/<msg>
	linkRe = regexp.MustCompile(`^https?://(?:www\.)?t\.me/c/(\d+)/(\d+)(?:/(\d+))?/?(?:\?.*)?$`)
)

func (s *Sink) Open(ctx context.Context, loc plugin.Locator) (io.ReadCloser, error) {
	if loc.Type != "telegram" {
		return nil, fmt.Errorf("locator type %q is not a telegram locator", loc.Type)
	}
	var l locData
	if err := json.Unmarshal(loc.Data, &l); err != nil || l.ChatID == 0 || (l.IndexMessageID == 0 && l.Index == nil) {
		return nil, errors.New("bad telegram locator")
	}
	doc := l.Index
	if doc == nil {
		rc, err := s.open(ctx, l.ChatID, l.IndexMessageID, l.IndexFileID)
		if err != nil {
			return nil, fmt.Errorf("fetch index: %w", err)
		}
		br := bufio.NewReader(rc)
		if head, _ := br.Peek(len(ageMagic)); string(head) == ageMagic {
			// A link to a run sent as one document. No hash is known here, but
			// age authenticates the content when it is decrypted.
			return struct {
				io.Reader
				io.Closer
			}{br, rc}, nil
		}
		raw, err := io.ReadAll(io.LimitReader(br, maxIndexBytes+1))
		rc.Close()
		if err != nil {
			return nil, fmt.Errorf("fetch index: %w", err)
		}
		if len(raw) > maxIndexBytes {
			return nil, errors.New("fetch index: document too large")
		}
		doc = &indexDoc{}
		if err := json.Unmarshal(raw, doc); err != nil {
			return nil, fmt.Errorf("bad index document: %w", err)
		}
	}
	sum, err := validateIndex(doc, l)
	if err != nil {
		return nil, fmt.Errorf("bad index document: %w", err)
	}
	pr := &partReader{doc: doc, open: func(p indexPart) (io.ReadCloser, error) {
		if p.Bytes > tg.MaxDownload {
			return nil, fmt.Errorf("%s in message %d is over the 20 MB that bots can download: save it from the chat by hand, then run sealpost restore <file>", singleName(doc.Job, doc.Run), p.MessageID)
		}
		return s.open(ctx, doc.ChatID, p.MessageID, p.FileID)
	}}
	return plugin.VerifiedReader(pr, doc.Sealed.Bytes, sum), nil
}

func validateIndex(d *indexDoc, l locData) (sum [32]byte, err error) {
	if d.Version != 1 {
		return sum, fmt.Errorf("unsupported version %d", d.Version)
	}
	if l.TopicID != 0 && d.TopicID != l.TopicID {
		return sum, fmt.Errorf("index belongs to topic %d, not %d", d.TopicID, l.TopicID)
	}
	if d.ChatID != l.ChatID {
		return sum, fmt.Errorf("index belongs to chat %d, not %d", d.ChatID, l.ChatID)
	}
	if !hexRe.MatchString(d.Sealed.SHA256) {
		return sum, errors.New("bad sealed sha256")
	}
	if len(d.Parts) == 0 {
		return sum, errors.New("no parts")
	}
	var total int64
	for i, p := range d.Parts {
		switch {
		case p.N != i+1:
			return sum, fmt.Errorf("part %d out of order", p.N)
		case p.Bytes < 1 || p.Bytes > maxSingleBytes:
			return sum, fmt.Errorf("part %d has bad size %d", p.N, p.Bytes)
		case !hexRe.MatchString(p.SHA256) || p.MessageID == 0:
			return sum, fmt.Errorf("part %d is malformed", p.N)
		}
		total += p.Bytes
	}
	if total != d.Sealed.Bytes {
		return sum, fmt.Errorf("parts add up to %d bytes, sealed size is %d", total, d.Sealed.Bytes)
	}
	b, _ := hex.DecodeString(d.Sealed.SHA256)
	copy(sum[:], b)
	return sum, nil
}

// open downloads a document by file_id; if the file_id is empty or rejected
// (it belongs to another bot) it recovers a fresh one by forwarding the
// message into the chat's General topic and deleting the copy.
func (s *Sink) open(ctx context.Context, chatID, msgID int64, fileID string) (io.ReadCloser, error) {
	var f *tg.File
	var err error
	if fileID != "" {
		f, err = s.cl.GetFile(ctx, fileID)
		var ae *tg.APIError
		if err != nil && (!errors.As(err, &ae) || ae.Code != 400) {
			return nil, err
		}
	}
	if f == nil {
		if f, err = s.recover(ctx, chatID, msgID); err != nil {
			return nil, err
		}
	}
	return s.cl.Download(ctx, f.FilePath)
}

func (s *Sink) recover(ctx context.Context, chatID, msgID int64) (*tg.File, error) {
	fw, err := s.cl.ForwardMessage(ctx, chatID, 0, chatID, msgID, true)
	if err != nil {
		return nil, fmt.Errorf("file_id not usable and forwarding message %d failed (bot must be a group admin and the group must allow saving content; without the original bot, save the files from the chat by hand and restore from those): %w", msgID, err)
	}
	defer func() {
		if derr := s.cl.DeleteMessage(context.WithoutCancel(ctx), chatID, fw.MessageID); derr != nil {
			s.log.Warn("could not delete forwarded copy", "message_id", fw.MessageID, "err", derr)
		}
	}()
	if fw.Document == nil {
		return nil, fmt.Errorf("message %d has no document", msgID)
	}
	return s.cl.GetFile(ctx, fw.Document.FileID)
}

// partReader streams the parts one after another, verifying each part's size
// and sha256 as it ends.
type partReader struct {
	open func(indexPart) (io.ReadCloser, error)
	doc  *indexDoc
	next int
	cur  io.ReadCloser
	h    interface {
		io.Writer
		Sum([]byte) []byte
	}
	n int64
}

func (r *partReader) Read(p []byte) (int, error) {
	for {
		if r.cur == nil {
			if r.next >= len(r.doc.Parts) {
				return 0, io.EOF
			}
			part := r.doc.Parts[r.next]
			rc, err := r.open(part)
			if err != nil {
				return 0, fmt.Errorf("part %d: %w", part.N, err)
			}
			r.cur, r.h, r.n = struct {
				io.Reader
				io.Closer
			}{io.LimitReader(rc, part.Bytes+1), rc}, sha256.New(), 0
		}
		n, err := r.cur.Read(p)
		_, _ = r.h.Write(p[:n])
		r.n += int64(n)
		if err == io.EOF {
			part := r.doc.Parts[r.next]
			r.cur.Close()
			r.cur = nil
			if r.n != part.Bytes || hex.EncodeToString(r.h.Sum(nil)) != part.SHA256 {
				return n, fmt.Errorf("part %d does not match its recorded size/sha256 (read %d bytes, want %d)", part.N, r.n, part.Bytes)
			}
			r.next++
			if n > 0 {
				return n, nil
			}
			continue
		}
		return n, err
	}
}

func (r *partReader) Close() error {
	if r.cur != nil {
		return r.cur.Close()
	}
	return nil
}

// ParseRef accepts a link to the index message, or to a run sent as one
// document.
func (s *Sink) ParseRef(ref string) (plugin.Locator, error) {
	m := linkRe.FindStringSubmatch(ref)
	if m == nil {
		return plugin.Locator{}, fmt.Errorf("%q is not a t.me/c/<chat>/[<topic>/]<message> link", ref)
	}
	chat, err := strconv.ParseInt("-100"+m[1], 10, 64)
	if err != nil {
		return plugin.Locator{}, fmt.Errorf("bad chat id in %q", ref)
	}
	var topic, msg int64
	if m[3] != "" {
		topic, _ = strconv.ParseInt(m[2], 10, 64)
		msg, _ = strconv.ParseInt(m[3], 10, 64)
	} else {
		msg, _ = strconv.ParseInt(m[2], 10, 64)
	}
	return locator(locData{ChatID: chat, TopicID: topic, IndexMessageID: msg}), nil
}

// Package memory is an in-memory sink for tests. It is not part of
// plugins/all; tests import it for its side effect and reach instances with
// Instance. It simulates multi-part uploads with a checkpoint and scripted
// failures.
package memory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/a-jay98/sealpost/plugin"
)

func init() { plugin.RegisterSink("memory", New) }

// Settings of the memory sink.
type Settings struct {
	ID       string `json:"id"`        // instance id, to find it from tests
	PartSize int64  `json:"part_size"` // default 1024
	// FailAtPart > 0 makes the first FailPuts calls to Put fail just before
	// writing that (1-based) part.
	FailAtPart int `json:"fail_at_part"`
	FailPuts   int `json:"fail_puts"`
	// FailAlways makes every Put fail immediately.
	FailAlways bool `json:"fail_always"`
}

// Sink is the in-memory sink.
type Sink struct {
	mu         sync.Mutex
	set        Settings
	Objects    map[string][]byte // key "<job>/<run>"
	PartWrites int               // parts written over all attempts
	PutCalls   int
}

var (
	regMu     sync.Mutex
	instances = map[string]*Sink{}
)

// Instance returns the sink created for settings id, or nil.
func Instance(id string) *Sink {
	regMu.Lock()
	defer regMu.Unlock()
	return instances[id]
}

// Reset forgets all instances.
func Reset() {
	regMu.Lock()
	defer regMu.Unlock()
	instances = map[string]*Sink{}
}

// New is the registry factory. A second factory call with the same id returns
// the same instance, so a "restarted" core sees the old data.
func New(name string, cfg json.RawMessage, d plugin.Deps) (plugin.Sink, error) {
	var s Settings
	if err := plugin.DecodeSettings(cfg, &s); err != nil {
		return nil, err
	}
	if s.PartSize == 0 {
		s.PartSize = 1024
	}
	regMu.Lock()
	defer regMu.Unlock()
	if s.ID != "" {
		if old, ok := instances[s.ID]; ok {
			return old, nil
		}
	}
	m := &Sink{set: s, Objects: map[string][]byte{}}
	if s.ID != "" {
		instances[s.ID] = m
	}
	return m, nil
}

type ckpt struct {
	Parts int `json:"parts"`
}

func (m *Sink) Put(ctx context.Context, obj plugin.Object, cp plugin.Checkpoint) (plugin.Locator, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.PutCalls++
	if m.set.FailAlways {
		return plugin.Locator{}, errors.New("memory sink: scripted permanent failure")
	}
	var st ckpt
	if _, err := cp.Load(&st); err != nil {
		return plugin.Locator{}, err
	}
	key := obj.Job + "/" + obj.Run
	buf := m.Objects[key]
	nparts := int((obj.Size + m.set.PartSize - 1) / m.set.PartSize)
	for i := st.Parts; i < nparts; i++ {
		if m.set.FailAtPart == i+1 && m.PutCalls <= m.set.FailPuts {
			return plugin.Locator{}, fmt.Errorf("memory sink: scripted failure at part %d", i+1)
		}
		off := int64(i) * m.set.PartSize
		n := min(m.set.PartSize, obj.Size-off)
		part := make([]byte, n)
		if _, err := obj.Body.ReadAt(part, off); err != nil && err != io.EOF {
			return plugin.Locator{}, err
		}
		if int64(len(buf)) != off {
			buf = buf[:min(int64(len(buf)), off)]
		}
		buf = append(buf, part...)
		m.Objects[key] = buf
		m.PartWrites++
		st.Parts = i + 1
		if err := cp.Save(st); err != nil {
			return plugin.Locator{}, err
		}
	}
	m.Objects[key] = buf
	data, _ := json.Marshal(map[string]string{"key": key})
	return plugin.Locator{Type: "memory", Data: data}, nil
}

func (m *Sink) Open(ctx context.Context, loc plugin.Locator) (io.ReadCloser, error) {
	var d struct{ Key string }
	if err := json.Unmarshal(loc.Data, &d); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.Objects[d.Key]
	if !ok {
		return nil, fmt.Errorf("memory sink: %q not found", d.Key)
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

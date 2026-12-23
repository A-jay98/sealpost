package telegram

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/a-jay98/sealpost/plugin"
)

func init() { plugin.RegisterIndexParser("telegram", parseIndex) }

// parseIndex recognises an index document saved from the chat, so a restore
// can start from it with neither the shipping host nor, when the parts were
// saved too, the bot.
func parseIndex(b []byte) (*plugin.IndexFile, error) {
	var probe struct {
		ChatID int64           `json:"chat_id"`
		Parts  json.RawMessage `json:"parts"`
	}
	if err := json.Unmarshal(b, &probe); err != nil || probe.ChatID == 0 || probe.Parts == nil {
		return nil, nil // not ours
	}
	var d indexDoc
	if err := json.Unmarshal(b, &d); err != nil {
		return nil, err
	}
	l := locData{ChatID: d.ChatID, TopicID: d.TopicID, Index: &d}
	sum, err := validateIndex(&d, l)
	if err != nil {
		return nil, err
	}
	return &plugin.IndexFile{
		Locator: locator(l),
		OpenDir: func(ctx context.Context, dir string) (io.ReadCloser, error) {
			paths, err := findParts(ctx, dir, &d)
			if err != nil {
				return nil, err
			}
			pr := &partReader{doc: &d, open: func(p indexPart) (io.ReadCloser, error) { return os.Open(paths[p.SHA256]) }}
			return plugin.VerifiedReader(pr, d.Sealed.Bytes, sum), nil
		},
	}, nil
}

// findParts maps each part's sha256 to a file in dir. Files are matched by
// content, because clients rename downloads ("name (1)").
func findParts(ctx context.Context, dir string, d *indexDoc) (map[string]string, error) {
	sizes, want := map[int64]bool{}, map[string]bool{}
	for _, p := range d.Parts {
		sizes[p.Bytes], want[p.SHA256] = true, true
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	found := map[string]string{}
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(found) == len(want) {
			break
		}
		path := filepath.Join(dir, e.Name())
		fi, err := os.Stat(path)
		if err != nil || !fi.Mode().IsRegular() || !sizes[fi.Size()] {
			continue
		}
		sum, err := hashFile(path)
		if errors.Is(err, os.ErrPermission) {
			continue // an unrelated file; if it is a part, it is reported missing
		}
		if err != nil {
			return nil, err
		}
		if want[sum] {
			found[sum] = path
		}
	}
	miss := &plugin.MissingFilesError{Dir: dir, Total: len(d.Parts)}
	for _, p := range d.Parts {
		if found[p.SHA256] == "" {
			miss.Names = append(miss.Names, partName(d.Job, d.Run, p.N, len(d.Parts)))
		}
	}
	if len(miss.Names) > 0 {
		return nil, miss
	}
	return found, nil
}

func hashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func singleName(job, run string) string { return job + "-" + run + ".age" }

func partName(job, run string, n, total int) string {
	return fmt.Sprintf("%s-%s.part%04dof%04d", job, run, n, total)
}

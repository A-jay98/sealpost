package config_test

import (
	"strings"
	"testing"
	"time"

	"filippo.io/age"

	"github.com/a-jay98/sealpost/internal/config"
	_ "github.com/a-jay98/sealpost/plugins/all"
	_ "github.com/a-jay98/sealpost/plugins/sink/memory"
)

func TestParse(t *testing.T) {
	id, _ := age.GenerateX25519Identity()
	rcp := id.Recipient().String()
	base := func(job string) string {
		return `{"version":1,"state_dir":"/s","spool_dir":"/p",
		 "sinks":{"a":{"type":"local","settings":{"dir":"/o"}},"b":{"type":"memory"}},
		 "reporters":{"st":{"type":"status-file"}},
		 "jobs":{"app":` + strings.ReplaceAll(job, "RCP", rcp) + `}}`
	}
	good := `{"recipients":["RCP"],"sinks":["a"]}`
	tests := []struct {
		name, in, err string
	}{
		{"minimal", base(good), ""},
		{"all fields", base(`{"source":{"type":"spool","settings":{"keep_succeeded":1}},"recipients":["RCP"],"sinks":["a"],"optional_sinks":["b"],"reporters":["st"],"zstd_level":9,"max_plain_bytes":10,"retry":{"max_attempts":2,"backoff":"30m"}}`), ""},
		{"bad json", `{`, "unexpected"},
		{"unknown top field", `{"version":1,"state_dir":"/s","bogus":1}`, "unknown field"},
		{"unknown job field", base(`{"recipients":["RCP"],"sinks":["a"],"bogus":1}`), "unknown field"},
		{"wrong version", `{"version":2,"state_dir":"/s"}`, "unsupported config version"},
		{"no state dir", `{"version":1}`, "state_dir is required"},
		{"relative state dir", `{"version":1,"state_dir":"s"}`, "absolute"},
		{"relative spool dir", `{"version":1,"state_dir":"/s","spool_dir":"p"}`, "absolute"},
		{"unknown sink type", `{"version":1,"state_dir":"/s","sinks":{"a":{"type":"nope"}}}`, `unknown type "nope"`},
		{"unknown reporter type", `{"version":1,"state_dir":"/s","reporters":{"a":{"type":"nope"}}}`, `unknown type "nope"`},
		{"unknown source type", base(`{"source":{"type":"nope"},"recipients":["RCP"],"sinks":["a"]}`), "unknown source type"},
		{"bad sink name", `{"version":1,"state_dir":"/s","sinks":{"Bad Name":{"type":"memory"}}}`, "invalid name"},
		{"bad job name", strings.Replace(base(good), `"app"`, `"App"`, 1), "invalid name"},
		{"no recipients", base(`{"sinks":["a"]}`), "recipient"},
		{"recipients file only", base(`{"recipients_file":"recipients","sinks":["a"]}`), ""},
		{"bad recipient", base(`{"recipients":["age1nope"],"sinks":["a"]}`), "recipient"},
		{"no sinks", base(`{"recipients":["RCP"]}`), "at least one required sink"},
		{"undefined sink", base(`{"recipients":["RCP"],"sinks":["zzz"]}`), `unknown sink "zzz"`},
		{"sink twice", base(`{"recipients":["RCP"],"sinks":["a"],"optional_sinks":["a"]}`), "twice"},
		{"undefined reporter", base(`{"recipients":["RCP"],"sinks":["a"],"reporters":["zzz"]}`), "unknown reporter"},
		{"zstd out of range", base(`{"recipients":["RCP"],"sinks":["a"],"zstd_level":23}`), "zstd_level"},
		{"negative max bytes", base(`{"recipients":["RCP"],"sinks":["a"],"max_plain_bytes":-1}`), "max_plain_bytes"},
		{"bad backoff", base(`{"recipients":["RCP"],"sinks":["a"],"retry":{"backoff":"soon"}}`), "invalid duration"},
		{"numeric backoff", base(`{"recipients":["RCP"],"sinks":["a"],"retry":{"backoff":3600}}`), "duration"},
		{"zero attempts is default, negative is not", base(`{"recipients":["RCP"],"sinks":["a"],"retry":{"max_attempts":-1}}`), "max_attempts"},
		{"spool needs spool_dir", strings.Replace(base(good), `"spool_dir":"/p",`, "", 1), "needs spool_dir"},
		{"trailing data", base(good) + `{}`, "trailing"},
	}
	for _, tc := range tests {
		c, err := config.Parse([]byte(tc.in))
		if tc.err == "" {
			if err != nil {
				t.Errorf("%s: %v", tc.name, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), tc.err) {
			t.Errorf("%s: got %v, want %q (cfg %v)", tc.name, err, tc.err, c != nil)
		}
	}
}

func TestDefaults(t *testing.T) {
	id, _ := age.GenerateX25519Identity()
	c, err := config.Parse([]byte(`{"version":1,"state_dir":"/s","spool_dir":"/p","sinks":{"a":{"type":"memory"}},
	  "jobs":{"app":{"recipients":["` + id.Recipient().String() + `"],"sinks":["a"]}}}`))
	if err != nil {
		t.Fatal(err)
	}
	j := c.Jobs["app"]
	if j.Source.Type != "spool" || j.ZstdLevel != 3 || j.Retry.MaxAttempts != 5 || j.Retry.Backoff.D() != time.Hour || c.Instance == "" {
		t.Fatalf("%+v instance=%q", j, c.Instance)
	}
	if string(j.Source.Settings) != "{}" || string(c.Sinks["a"].Settings) != "{}" {
		t.Fatal("empty settings should default to {}")
	}
}

func TestParseRecipientKinds(t *testing.T) {
	x, _ := age.GenerateX25519Identity()
	h, err := age.GenerateHybridIdentity()
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []string{x.Recipient().String(), h.Recipient().String()} {
		if _, err := config.ParseRecipient(r); err != nil {
			t.Errorf("%s: %v", r, err)
		}
	}
	if _, err := config.ParseRecipient("age1pq1nope"); err == nil {
		t.Error("bad hybrid accepted")
	}
}

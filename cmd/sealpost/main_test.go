package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	tests := []struct {
		args     []string
		code     int
		contains string
	}{
		{nil, 2, "usage:"},
		{[]string{"help"}, 0, "ship"},
		{[]string{"bogus"}, 2, "unknown command"},
		{[]string{"ship"}, 1, "not implemented"},
		{[]string{"restore"}, 1, "not implemented"},
		{[]string{"bot"}, 1, "not implemented"},
	}
	for _, tc := range tests {
		var out, errb bytes.Buffer
		code := run(tc.args, &out, &errb)
		if code != tc.code {
			t.Errorf("%v: code %d, want %d", tc.args, code, tc.code)
		}
		if !strings.Contains(out.String()+errb.String(), tc.contains) {
			t.Errorf("%v: output missing %q", tc.args, tc.contains)
		}
	}
}

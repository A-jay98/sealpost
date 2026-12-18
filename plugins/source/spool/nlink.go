package spool

import (
	"io/fs"
	"syscall"
)

// linked reports whether a regular file has more than one hard link, so its
// content could change through a path outside the run.
func linked(fi fs.FileInfo) bool {
	st, ok := fi.Sys().(*syscall.Stat_t)
	return ok && uint64(st.Nlink) > 1 //nolint:unconvert // width differs per OS
}

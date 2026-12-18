package plugin

import (
	"crypto/sha256"
	"fmt"
	"hash"
	"io"
)

// VerifiedReader wraps rc so that reaching EOF fails unless exactly size bytes
// with the given sha256 were read. Sinks use it to return "verified" streams
// from Open.
func VerifiedReader(rc io.ReadCloser, size int64, sum [32]byte) io.ReadCloser {
	return &verified{rc: rc, size: size, sum: sum, h: sha256.New()}
}

type verified struct {
	rc   io.ReadCloser
	size int64
	sum  [32]byte
	h    hash.Hash
	n    int64
}

func (v *verified) Read(p []byte) (int, error) {
	n, err := v.rc.Read(p)
	v.h.Write(p[:n])
	v.n += int64(n)
	if err == io.EOF {
		var got [32]byte
		copy(got[:], v.h.Sum(nil))
		if v.n != v.size || got != v.sum {
			return n, fmt.Errorf("sealed object does not match its recorded size/sha256 (read %d bytes, want %d)", v.n, v.size)
		}
	}
	return n, err
}

func (v *verified) Close() error { return v.rc.Close() }

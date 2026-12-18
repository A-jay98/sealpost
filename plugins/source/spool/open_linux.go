package spool

import (
	"errors"

	"golang.org/x/sys/unix"
)

// openBeneath opens rel (slash-separated, no symlinks allowed) below dirfd for
// reading. It prefers openat2 with RESOLVE_BENEATH|RESOLVE_NO_SYMLINKS and
// falls back to component-wise openat(O_NOFOLLOW) where openat2 is missing or
// filtered.
func openBeneath(dirfd int, rel string) (int, error) {
	how := &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	}
	for {
		fd, err := unix.Openat2(dirfd, rel, how)
		switch {
		case err == nil:
			return fd, nil
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.ENOSYS), errors.Is(err, unix.EPERM), errors.Is(err, unix.EINVAL):
			return openComponents(dirfd, rel)
		}
		return -1, err
	}
}

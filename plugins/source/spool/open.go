package spool

import (
	"errors"
	"strings"

	"golang.org/x/sys/unix"
)

const openFlags = unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK

// openComponents walks rel one component at a time, refusing symlinks.
func openComponents(dirfd int, rel string) (int, error) {
	parts := strings.Split(rel, "/")
	cur := dirfd
	for i, p := range parts {
		if p == "" || p == "." || p == ".." {
			closeIfNot(cur, dirfd)
			return -1, unix.EINVAL
		}
		flags := openFlags
		if i < len(parts)-1 {
			flags |= unix.O_DIRECTORY
		}
		var fd int
		for {
			var err error
			fd, err = unix.Openat(cur, p, flags, 0)
			if errors.Is(err, unix.EINTR) {
				continue
			}
			if err != nil {
				closeIfNot(cur, dirfd)
				return -1, err
			}
			break
		}
		closeIfNot(cur, dirfd)
		cur = fd
	}
	return cur, nil
}

func closeIfNot(fd, keep int) {
	if fd != keep {
		_ = unix.Close(fd)
	}
}

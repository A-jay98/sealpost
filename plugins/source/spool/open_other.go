//go:build !linux

package spool

// openBeneath: component-wise openat(O_NOFOLLOW) where openat2 does not exist.
func openBeneath(dirfd int, rel string) (int, error) { return openComponents(dirfd, rel) }

//go:build !linux && !darwin && !freebsd

package std

// Without a queryable ceiling, use the socket setter and ENOBUFS backoff.
func udpBufferSizes(requested int) (int, int) { return requested, requested }

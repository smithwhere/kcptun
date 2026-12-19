//go:build windows

package main

import (
	"errors"
	"syscall"

	"golang.org/x/sys/windows"
)

// AcceptEx and socket creation return native Winsock or Win32 errors.
// The POSIX errno constants in the common retry list have different values.
func retryNativeAccept(err error) bool {
	var code syscall.Errno
	if !errors.As(err, &code) {
		return false
	}
	switch code {
	case windows.WSAEMFILE, windows.WSAENOBUFS, windows.WSAEINTR, windows.WSAECONNABORTED,
		windows.ERROR_NOT_ENOUGH_MEMORY, windows.ERROR_NO_SYSTEM_RESOURCES, windows.ERROR_OUTOFMEMORY:
		return true
	}
	return false
}

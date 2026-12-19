//go:build !windows

package main

func retryNativeAccept(error) bool { return false }

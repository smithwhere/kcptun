package windows

import (
	"slices"
	"strings"
	"testing"
)

func TestTypedWindowsResults(t *testing.T) {
	if GetCommandLine() == nil {
		t.Fatal("process has no command line")
	}
	env, err := GetEnvironmentStrings()
	if err != nil {
		t.Fatal(err)
	}
	if err := FreeEnvironmentStrings(env); err != nil {
		t.Fatal(err)
	}
	// Exercise argument validation without issuing network lookups.
	if p, err := GetHostByName("bad\x00host"); err == nil || p != nil {
		t.Fatal("invalid host was accepted")
	}
	if p, err := GetProtoByName("bad\x00proto"); err == nil || p != nil {
		t.Fatal("invalid protocol was accepted")
	}
	if p, err := GetServByName("bad\x00service", "tcp"); err == nil || p != nil {
		t.Fatal("invalid service was accepted")
	}
}

func TestTypedWindowsCommandLine(t *testing.T) {
	for _, args := range [][]string{
		{"kcptun", "含空格 的路径", "", "a\"b", "path\\"},
		strings.Fields(strings.Repeat("arg ", 8200)),
	} {
		got, err := DecomposeCommandLine(ComposeCommandLine(args))
		if err != nil || !slices.Equal(got, args) {
			t.Fatalf("command line round trip returned %d of %d arguments: %v", len(got), len(args), err)
		}
	}
}

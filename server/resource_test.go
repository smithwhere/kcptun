package main

import (
	"bytes"
	"log"
	"strings"
	"testing"

	"github.com/smithwhere/kcptun/std"
)

func TestWarnListenerSocketBudget(t *testing.T) {
	previous := log.Writer()
	defer log.SetOutput(previous)
	var output bytes.Buffer
	log.SetOutput(&output)

	warnListenerSocketBudget(&std.MultiPort{Host: "", MinPort: 600, MaxPort: 700}, 16<<20)
	if !strings.Contains(output.String(), "opens 101 UDP sockets") {
		t.Fatalf("missing listener warning: %q", output.String())
	}
	if !strings.Contains(output.String(), "3232 MiB") {
		t.Fatalf("missing aggregate buffer estimate: %q", output.String())
	}
}

func TestWarnListenerSocketBudgetSkipsSinglePort(t *testing.T) {
	previous := log.Writer()
	defer log.SetOutput(previous)
	var output bytes.Buffer
	log.SetOutput(&output)

	warnListenerSocketBudget(&std.MultiPort{Host: "", MinPort: 600, MaxPort: 600}, 16<<20)
	if output.Len() != 0 {
		t.Fatalf("unexpected warning for one port: %q", output.String())
	}
}

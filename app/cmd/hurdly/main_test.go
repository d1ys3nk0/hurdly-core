package main

import (
	"os/exec"
	"strings"
	"testing"
)

func TestVersionCommand(t *testing.T) {
	cmd := exec.Command("go", "run", ".", "version")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("version command: %v: %s", err, out)
	}
	if strings.TrimSpace(string(out)) != "dev" {
		t.Fatalf("version = %q, want dev", out)
	}
}

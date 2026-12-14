package main

import (
	"testing"
	"time"
)

func TestStartupTimeout(t *testing.T) {
	for input, want := range map[string]time.Duration{"": 3 * time.Minute, "7m": 7 * time.Minute, "0": 0, "-1m": 0, "bad": 0} {
		got, err := startupTimeout(input)
		if got != want || (err != nil) != (want == 0) {
			t.Errorf("startupTimeout(%q) = %v, %v", input, got, err)
		}
	}
}

func TestRunRequiresSingleRole(t *testing.T) {
	for _, role := range []string{"", "all", "other"} {
		if err := run(role); err == nil || err.Error() != "set --role=api or --role=controller" {
			t.Errorf("run(%q): %v", role, err)
		}
	}
}

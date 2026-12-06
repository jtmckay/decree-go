package main

import (
	"os"
	"testing"
)

// childEnv, set to 1, makes the test binary run decree-go itself instead
// of the tests: the end-to-end test starts decree-go as a process of its
// own this way, so it can kill it with SIGKILL and start it again.
const childEnv = "DECREE_GO_TEST_CHILD"

func TestMain(m *testing.M) {
	if os.Getenv(childEnv) == "1" {
		os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
	}
	os.Exit(m.Run())
}

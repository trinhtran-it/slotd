package scheduler

import (
	"fmt"
	"os"
	"testing"

	"go.uber.org/goleak"
)

// TestMain fails the package if any test leaves a goroutine behind: a
// scheduler that does not stop every fetcher, worker, reaper and timer on
// shutdown would leak them in every process that restarts it.
func TestMain(m *testing.M) {
	teardown, err := setup() // a no-op for unit tests; starts Postgres for integration tests
	if err != nil {
		fmt.Fprintln(os.Stderr, "setup:", err)
		os.Exit(1)
	}
	// Goroutines alive now belong to the test infrastructure (pool, container
	// client), not to the code under test.
	ignore := goleak.IgnoreCurrent()
	code := m.Run()
	if code == 0 {
		if err := goleak.Find(ignore); err != nil {
			fmt.Fprintln(os.Stderr, "goleak:", err)
			code = 1
		}
	}
	teardown()
	os.Exit(code)
}

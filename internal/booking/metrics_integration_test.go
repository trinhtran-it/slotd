//go:build integration

package booking

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// TestOutcomes_Counted is not parallel: the counter is process-wide, and
// parallel tests start only after the sequential ones finish.
func TestOutcomes_Counted(t *testing.T) {
	svc, providerID := newIntegrationService(t)
	store := NewPostgresStore(testPool)
	ctx := t.Context()
	count := func(o string) float64 { return testutil.ToFloat64(outcomes.WithLabelValues(o)) }
	before := map[string]float64{}
	for _, o := range []string{OutcomeWon, OutcomeConflict, OutcomeExpired, OutcomeConfirmed, OutcomeCancelled} {
		before[o] = count(o)
	}

	req := HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: slotStart, Duration: time.Hour}
	won, err := svc.Hold(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Hold(ctx, req); !errors.Is(err, ErrSlotTaken) {
		t.Fatalf("second hold = %v", err)
	}
	lapse(t, won.ID)
	if _, _, err = store.ExpireHold(ctx, won.ID); err != nil {
		t.Fatal(err)
	}
	other, err := svc.Hold(ctx, HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: slotStart.Add(2 * time.Hour), Duration: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Confirm(ctx, other.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Cancel(ctx, other.ID); err != nil {
		t.Fatal(err)
	}

	want := map[string]float64{OutcomeWon: 2, OutcomeConflict: 1, OutcomeExpired: 1, OutcomeConfirmed: 1, OutcomeCancelled: 1}
	for o, n := range want {
		if got := count(o) - before[o]; got != n {
			t.Errorf("%s: +%v, want +%v", o, got, n)
		}
	}
}

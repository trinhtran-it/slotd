//go:build integration

package booking

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/trinhtran-it/slotd/internal/availability"
)

// slotStart is a fixed future instant inside the always-open availability
// below; every test gets its own provider, so slots never collide across tests
// or across -count repetitions.
var slotStart = time.Date(2030, 3, 4, 10, 0, 0, 0, time.UTC)

// newIntegrationService returns a Service on the real test database and a
// fresh provider that is available around the clock.
func newIntegrationService(t *testing.T) (*Service, uuid.UUID) {
	t.Helper()
	svc := NewService(NewPostgresStore(testPool), 10*time.Minute)
	p, err := svc.CreateProvider(t.Context(), "Stress", "UTC")
	if err != nil {
		t.Fatal(err)
	}
	rules := make([]availability.Rule, 0, 7)
	for wd := time.Sunday; wd <= time.Saturday; wd++ {
		rules = append(rules, availability.Rule{Weekday: wd, Start: 0, End: availability.EndOfDay})
	}
	if _, err := svc.SetAvailability(t.Context(), p.ID, rules); err != nil {
		t.Fatal(err)
	}
	return svc, p.ID
}

// TestHold_ConcurrentSameSlot_ExactlyOneWins is the headline proof: 1000
// goroutines released at once try to hold the same slot; exactly one succeeds
// and every other gets ErrSlotTaken. Nothing else (no deadlock, no other error).
func TestHold_ConcurrentSameSlot_ExactlyOneWins(t *testing.T) {
	svc, providerID := newIntegrationService(t)
	ctx := t.Context()
	sameSlotRequest := func() HoldRequest {
		return HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: slotStart, Duration: time.Hour}
	}

	const n = 1000
	start := make(chan struct{})
	var won, conflict atomic.Int64
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			<-start
			_, err := svc.Hold(ctx, sameSlotRequest())
			switch {
			case err == nil:
				won.Add(1)
			case errors.Is(err, ErrSlotTaken):
				conflict.Add(1)
			default:
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
	close(start)
	wg.Wait()

	if won.Load() != 1 || conflict.Load() != n-1 {
		t.Fatalf("won=%d conflict=%d, want 1 and %d", won.Load(), conflict.Load(), n-1)
	}
}

// TestHold_ConcurrentOverlappingRanges checks the invariant itself rather than
// a count: 200 holds with different, partially overlapping ranges race; however
// many win, no two active bookings of the provider may overlap.
func TestHold_ConcurrentOverlappingRanges_NoOverlapPersisted(t *testing.T) {
	svc, providerID := newIntegrationService(t)
	ctx := t.Context()

	const n = 200
	start := make(chan struct{})
	var won atomic.Int64
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			<-start
			// Starts every 5 minutes over ~16h, lengths 30-90 minutes.
			req := HoldRequest{
				ProviderID: providerID,
				CustomerID: uuid.New(),
				Start:      slotStart.Add(time.Duration(i*5) * time.Minute),
				Duration:   time.Duration(30+(i%3)*30) * time.Minute,
			}
			_, err := svc.Hold(ctx, req)
			switch {
			case err == nil:
				won.Add(1)
			case !errors.Is(err, ErrSlotTaken):
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
	close(start)
	wg.Wait()

	var overlaps int
	err := testPool.QueryRow(ctx, `
		SELECT count(*) FROM bookings a JOIN bookings b
		  ON a.provider_id = b.provider_id AND a.id < b.id AND a.during && b.during
		WHERE a.provider_id = $1
		  AND a.status IN ('held','confirmed') AND b.status IN ('held','confirmed')`,
		providerID).Scan(&overlaps)
	if err != nil {
		t.Fatal(err)
	}
	if overlaps != 0 {
		t.Fatalf("%d overlapping active booking pairs persisted", overlaps)
	}
	if won.Load() < 2 {
		t.Fatalf("only %d holds won; non-overlapping ranges should succeed in parallel", won.Load())
	}
}

// TestConfirm_Concurrent_ExactlyOneWins: the conditional UPDATE lets exactly
// one of many concurrent confirms through; the rest see invalid_transition.
func TestConfirm_Concurrent_ExactlyOneWins(t *testing.T) {
	svc, providerID := newIntegrationService(t)
	ctx := t.Context()
	b, err := svc.Hold(ctx, HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: slotStart, Duration: time.Hour})
	if err != nil {
		t.Fatal(err)
	}

	const n = 100
	start := make(chan struct{})
	var won, rejected atomic.Int64
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			<-start
			_, err := svc.Confirm(ctx, b.ID)
			switch {
			case err == nil:
				won.Add(1)
			case errors.Is(err, ErrInvalidTransition):
				rejected.Add(1)
			default:
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
	close(start)
	wg.Wait()

	if won.Load() != 1 || rejected.Load() != n-1 {
		t.Fatalf("won=%d rejected=%d, want 1 and %d", won.Load(), rejected.Load(), n-1)
	}
}

// TestConfirmVsCancel_Race: racing confirm and cancel on one hold may end
// either way, but never in an illegal state: the booking always ends
// cancelled, and confirm can only have succeeded if it ran first.
func TestConfirmVsCancel_Race(t *testing.T) {
	svc, providerID := newIntegrationService(t)
	ctx := t.Context()

	for i := range 50 {
		b, err := svc.Hold(ctx, HoldRequest{
			ProviderID: providerID, CustomerID: uuid.New(),
			Start: slotStart.Add(time.Duration(i) * time.Hour), Duration: time.Hour,
		})
		if err != nil {
			t.Fatal(err)
		}

		start := make(chan struct{})
		var confirmErr, cancelErr error
		var wg sync.WaitGroup
		wg.Go(func() { <-start; _, confirmErr = svc.Confirm(ctx, b.ID) })
		wg.Go(func() { <-start; _, cancelErr = svc.Cancel(ctx, b.ID) })
		close(start)
		wg.Wait()

		if cancelErr != nil {
			t.Fatalf("cancel lost (confirm err %v): %v; cancel is valid from held and confirmed", confirmErr, cancelErr)
		}
		if confirmErr != nil && !errors.Is(confirmErr, ErrInvalidTransition) {
			t.Fatalf("confirm failed with %v, want nil or ErrInvalidTransition", confirmErr)
		}
		final, err := svc.GetBooking(ctx, b.ID)
		if err != nil || final.Status != StatusCancelled {
			t.Fatalf("final status = %s (%v), want cancelled", final.Status, err)
		}
	}
}

func TestConfirmAndCancel_ExpiredHold(t *testing.T) {
	svc, providerID := newIntegrationService(t)
	ctx := t.Context()
	req := HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: slotStart, Duration: time.Hour}
	b, err := svc.Hold(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = testPool.Exec(ctx, `UPDATE bookings SET hold_expires_at = now() - interval '1 second' WHERE id = $1`, b.ID); err != nil {
		t.Fatal(err)
	}

	if _, err = svc.Confirm(ctx, b.ID); !errors.Is(err, ErrHoldExpired) {
		t.Fatalf("Confirm(lapsed) = %v, want ErrHoldExpired", err)
	}
	if _, err = svc.Cancel(ctx, b.ID); !errors.Is(err, ErrHoldExpired) {
		t.Fatalf("Cancel(lapsed) = %v, want ErrHoldExpired", err)
	}

	// A lapsed hold no longer blocks: it is listed free and can be re-held,
	// which marks the old hold expired in the same transaction.
	list, err := svc.ListSlots(ctx, providerID, slotStart, slotStart.Add(time.Hour), time.Hour)
	if err != nil || len(list.Slots) != 1 {
		t.Fatalf("lapsed hold still blocks listing: %+v, %v", list.Slots, err)
	}
	req.CustomerID = uuid.New()
	if _, err = svc.Hold(ctx, req); err != nil {
		t.Fatalf("re-hold over lapsed hold: %v", err)
	}
	old, err := svc.GetBooking(ctx, b.ID)
	if err != nil || old.Status != StatusExpired {
		t.Fatalf("old hold status = %s (%v), want expired", old.Status, err)
	}
	if _, err := svc.Confirm(ctx, b.ID); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("Confirm(expired) = %v, want ErrInvalidTransition", err)
	}
}

func TestCancel_FreesSlot(t *testing.T) {
	svc, providerID := newIntegrationService(t)
	ctx := t.Context()
	req := HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: slotStart, Duration: time.Hour}
	b, err := svc.Hold(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Confirm(ctx, b.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Hold(ctx, req); !errors.Is(err, ErrSlotTaken) {
		t.Fatalf("hold over confirmed = %v, want ErrSlotTaken", err)
	}
	if _, err := svc.Cancel(ctx, b.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Hold(ctx, req); err != nil {
		t.Fatalf("hold after cancel: %v", err)
	}
}

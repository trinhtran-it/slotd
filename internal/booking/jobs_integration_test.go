//go:build integration

package booking

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/trinhtran-it/slotd/internal/scheduler"
)

type scheduledJob struct {
	RunAt    time.Time
	DedupKey string
	Status   string
}

// jobsFor returns the jobs of kind scheduled for a booking.
func jobsFor(t *testing.T, kind string, bookingID uuid.UUID) []scheduledJob {
	t.Helper()
	rows, err := testPool.Query(t.Context(),
		`SELECT run_at, dedup_key, status FROM jobs WHERE kind = $1 AND payload->>'booking_id' = $2`,
		kind, bookingID.String())
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []scheduledJob
	for rows.Next() {
		var j scheduledJob
		if err := rows.Scan(&j.RunAt, &j.DedupKey, &j.Status); err != nil {
			t.Fatal(err)
		}
		out = append(out, j)
	}
	return out
}

func lapse(t *testing.T, id uuid.UUID) {
	t.Helper()
	if _, err := testPool.Exec(t.Context(),
		`UPDATE bookings SET hold_expires_at = now() - interval '1 second' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
}

func TestJobs_HoldSchedulesExpiry(t *testing.T) {
	t.Parallel()
	svc, providerID := newIntegrationService(t)
	b, err := svc.Hold(t.Context(), HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: slotStart, Duration: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	jobs := jobsFor(t, KindExpireHold, b.ID)
	if len(jobs) != 1 || !jobs[0].RunAt.Equal(*b.HoldExpiresAt) || jobs[0].DedupKey != "expire_hold:"+b.ID.String() {
		t.Fatalf("expire_hold jobs = %+v, want one at %s", jobs, b.HoldExpiresAt)
	}
}

func TestJobs_ExpireHold_Idempotent(t *testing.T) {
	t.Parallel()
	svc, providerID := newIntegrationService(t)
	store := NewPostgresStore(testPool)
	b, err := svc.Hold(t.Context(), HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: slotStart, Duration: time.Hour})
	if err != nil {
		t.Fatal(err)
	}

	if _, ok, eerr := store.ExpireHold(t.Context(), b.ID); eerr != nil || ok {
		t.Fatalf("ExpireHold before the hold lapsed = %v, %v; want a no-op", ok, eerr)
	}
	lapse(t, b.ID)
	got, ok, err := store.ExpireHold(t.Context(), b.ID)
	if err != nil || !ok || got.Status != StatusExpired {
		t.Fatalf("ExpireHold = %+v, %v, %v", got, ok, err)
	}
	if _, ok, err = store.ExpireHold(t.Context(), b.ID); err != nil || ok {
		t.Fatalf("second ExpireHold = %v, %v; want a no-op", ok, err)
	}
	if types := fmt.Sprint(outboxTypes(t, b.ID)); types != "[booking.held booking.expired]" {
		t.Fatalf("events = %s, want one booking.expired", types)
	}
}

func TestJobs_ExpireHold_NoopOnceConfirmed(t *testing.T) {
	t.Parallel()
	svc, providerID := newIntegrationService(t)
	store := NewPostgresStore(testPool)
	b, err := svc.Hold(t.Context(), HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: slotStart, Duration: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Confirm(t.Context(), b.ID); err != nil {
		t.Fatal(err)
	}
	lapse(t, b.ID) // hold_expires_at is irrelevant once confirmed
	if _, ok, err := store.ExpireHold(t.Context(), b.ID); err != nil || ok {
		t.Fatalf("ExpireHold on a confirmed booking = %v, %v; want a no-op", ok, err)
	}
	if got, _ := store.GetBooking(t.Context(), b.ID); got.Status != StatusConfirmed {
		t.Fatalf("status = %s", got.Status)
	}
}

func TestJobs_ConfirmSchedulesReminder(t *testing.T) {
	t.Parallel()
	svc, providerID := newIntegrationService(t)
	ctx := t.Context()

	far, err := svc.Hold(ctx, HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: slotStart, Duration: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	soonStart := time.Now().Add(2 * time.Hour).Truncate(time.Minute)
	soon, err := svc.Hold(ctx, HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: soonStart, Duration: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if len(jobsFor(t, KindSendReminder, far.ID)) != 0 {
		t.Fatal("a hold must not schedule a reminder; only confirmation does")
	}
	for _, id := range []uuid.UUID{far.ID, soon.ID} {
		if _, err = svc.Confirm(ctx, id); err != nil {
			t.Fatal(err)
		}
	}

	jobs := jobsFor(t, KindSendReminder, far.ID)
	if len(jobs) != 1 || !jobs[0].RunAt.Equal(slotStart.Add(-ReminderLead)) {
		t.Fatalf("reminder jobs = %+v, want one at %s", jobs, slotStart.Add(-ReminderLead))
	}
	if jobs := jobsFor(t, KindSendReminder, soon.ID); len(jobs) != 0 {
		t.Fatalf("booking starting in 2h got reminder jobs %+v; the confirmation is its last notice", jobs)
	}
}

func TestJobs_SendReminder_OnceAndOnlyWhileConfirmed(t *testing.T) {
	t.Parallel()
	svc, providerID := newIntegrationService(t)
	store := NewPostgresStore(testPool)
	ctx := t.Context()
	newConfirmed := func(start time.Time) uuid.UUID {
		b, err := svc.Hold(ctx, HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: start, Duration: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = svc.Confirm(ctx, b.ID); err != nil {
			t.Fatal(err)
		}
		return b.ID
	}

	id := newConfirmed(slotStart)
	for i, want := range []bool{true, false} {
		if sent, err := store.SendReminder(ctx, id); err != nil || sent != want {
			t.Fatalf("SendReminder #%d = %v, %v; want %v", i+1, sent, err, want)
		}
	}
	if types := fmt.Sprint(outboxTypes(t, id)); types != "[booking.held booking.confirmed booking.reminder_due]" {
		t.Fatalf("events = %s", types)
	}

	cancelled := newConfirmed(slotStart.Add(2 * time.Hour))
	if _, err := svc.Cancel(ctx, cancelled); err != nil {
		t.Fatal(err)
	}
	if sent, err := store.SendReminder(ctx, cancelled); err != nil || sent {
		t.Fatalf("SendReminder for a cancelled booking = %v, %v; want nothing sent", sent, err)
	}
}

// TestJobs_ExpiryRunsThroughScheduler: end to end, a hold with a 1s TTL is
// expired by the expire_hold job, without anyone touching its range.
func TestJobs_ExpiryRunsThroughScheduler(t *testing.T) {
	t.Parallel()
	_, providerID := newIntegrationService(t)
	store := NewPostgresStore(testPool)
	svc := NewService(store, time.Second)
	b, err := svc.Hold(t.Context(), HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: slotStart, Duration: time.Hour})
	if err != nil {
		t.Fatal(err)
	}

	sched, err := scheduler.New(testPool, store.JobHandlers(), slog.New(slog.NewTextHandler(io.Discard, nil)),
		scheduler.Options{PollInterval: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sched.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run() = %v", err)
		}
	}()

	deadline := time.Now().Add(10 * time.Second)
	for {
		jobs := jobsFor(t, KindExpireHold, b.ID)
		if len(jobs) == 1 && jobs[0].Status == "succeeded" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expire_hold not done within 10s: %+v", jobs)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if got, _ := store.GetBooking(t.Context(), b.ID); got.Status != StatusExpired {
		t.Fatalf("status = %s, want expired", got.Status)
	}
	if types := fmt.Sprint(outboxTypes(t, b.ID)); types != "[booking.held booking.expired]" {
		t.Fatalf("events = %s", types)
	}
}

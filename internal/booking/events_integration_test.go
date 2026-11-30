//go:build integration

package booking

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
)

// outboxTypes lists event types recorded for one booking, in order.
func outboxTypes(t *testing.T, bookingID uuid.UUID) []string {
	t.Helper()
	rows, err := testPool.Query(t.Context(),
		`SELECT payload->>'type' FROM outbox WHERE aggregate_id = $1 ORDER BY id`, bookingID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var types []string
	for rows.Next() {
		var typ string
		if err := rows.Scan(&typ); err != nil {
			t.Fatal(err)
		}
		types = append(types, typ)
	}
	return types
}

func TestEvents_WrittenWithEachTransition(t *testing.T) {
	svc, providerID := newIntegrationService(t)
	ctx := t.Context()

	b, err := svc.Hold(ctx, HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: slotStart, Duration: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Confirm(ctx, b.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Confirm(ctx, b.ID); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("second confirm = %v", err)
	}
	if _, err = svc.Cancel(ctx, b.ID); err != nil {
		t.Fatal(err)
	}

	want := "[booking.held booking.confirmed booking.cancelled]"
	if got := fmt.Sprint(outboxTypes(t, b.ID)); got != want {
		t.Fatalf("events = %s, want %s (a rejected transition must emit nothing)", got, want)
	}

	var payloadStatus, topic string
	err = testPool.QueryRow(ctx, `SELECT payload->'data'->>'status', topic FROM outbox
		WHERE aggregate_id = $1 ORDER BY id DESC LIMIT 1`, b.ID).Scan(&payloadStatus, &topic)
	if err != nil || payloadStatus != "cancelled" || topic != "booking.cancelled.v1" {
		t.Fatalf("last event status=%q topic=%q err=%v", payloadStatus, topic, err)
	}
}

func TestEvents_NoneWhenHoldRejected(t *testing.T) {
	svc, providerID := newIntegrationService(t)
	ctx := t.Context()
	req := HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: slotStart, Duration: time.Hour}
	if _, err := svc.Hold(ctx, req); err != nil {
		t.Fatal(err)
	}

	var before, after int
	count := `SELECT count(*) FROM outbox o JOIN bookings b ON b.id = o.aggregate_id WHERE b.provider_id = $1`
	if err := testPool.QueryRow(ctx, count, providerID).Scan(&before); err != nil {
		t.Fatal(err)
	}
	req.CustomerID = uuid.New()
	if _, err := svc.Hold(ctx, req); !errors.Is(err, ErrSlotTaken) {
		t.Fatalf("second hold = %v, want ErrSlotTaken", err)
	}
	if err := testPool.QueryRow(ctx, count, providerID).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if before != 1 || after != 1 {
		t.Fatalf("outbox rows before=%d after=%d, want 1 and 1", before, after)
	}
}

func TestEvents_LazyExpiryEmitsExpired(t *testing.T) {
	svc, providerID := newIntegrationService(t)
	ctx := t.Context()
	req := HoldRequest{ProviderID: providerID, CustomerID: uuid.New(), Start: slotStart, Duration: time.Hour}
	old, err := svc.Hold(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, `UPDATE bookings SET hold_expires_at = now() - interval '1 second' WHERE id = $1`, old.ID); err != nil {
		t.Fatal(err)
	}
	req.CustomerID = uuid.New()
	if _, err := svc.Hold(ctx, req); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(outboxTypes(t, old.ID)); got != "[booking.held booking.expired]" {
		t.Fatalf("events for lapsed hold = %s", got)
	}
}

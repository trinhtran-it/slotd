package booking

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/trinhtran-it/slotd/internal/events"
	"github.com/trinhtran-it/slotd/internal/platform/db"
	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
	"github.com/trinhtran-it/slotd/internal/scheduler"
)

// Job kinds owned by the booking module.
const (
	KindExpireHold   = "expire_hold"
	KindSendReminder = "send_reminder"
)

// ReminderLead is how long before a confirmed booking starts its reminder is
// sent.
const ReminderLead = 24 * time.Hour

// jobPayload is the payload of both booking jobs. Jobs carry only the ID and
// re-read current state when they run: a booking may have changed since.
type jobPayload struct {
	BookingID uuid.UUID `json:"booking_id"`
}

// JobHandlers returns the handlers for the booking job kinds.
func (s *PostgresStore) JobHandlers() map[string]scheduler.Handler {
	return map[string]scheduler.Handler{
		KindExpireHold: scheduler.JSON(func(ctx context.Context, p jobPayload) error {
			_, _, err := s.ExpireHold(ctx, p.BookingID)
			return err
		}),
		KindSendReminder: scheduler.JSON(func(ctx context.Context, p jobPayload) error {
			_, err := s.SendReminder(ctx, p.BookingID)
			return err
		}),
	}
}

// enqueueExpiry schedules expiry of a new hold at its hold_expires_at. Without
// it a lapsed hold only expires lazily, when someone holds an overlapping
// range, and booking.expired would fire late or never.
func enqueueExpiry(ctx context.Context, q *sqlc.Queries, b Booking) error {
	if b.HoldExpiresAt == nil {
		return fmt.Errorf("hold %s has no expiry", b.ID)
	}
	_, err := scheduler.Enqueue(ctx, q, scheduler.NewJob{
		Kind:     KindExpireHold,
		Payload:  jobPayload{BookingID: b.ID},
		RunAt:    *b.HoldExpiresAt,
		DedupKey: KindExpireHold + ":" + b.ID.String(),
	})
	return err
}

// enqueueReminder schedules the reminder ReminderLead before the booking
// starts. If that moment has already passed, the confirmation itself is the
// last notice and no reminder is scheduled. "Now" is the database's clock at
// the confirmation (UpdatedAt), the same clock the queue runs on.
func enqueueReminder(ctx context.Context, q *sqlc.Queries, b Booking) error {
	at := b.Start.Add(-ReminderLead)
	if !at.After(b.UpdatedAt) {
		return nil
	}
	_, err := scheduler.Enqueue(ctx, q, scheduler.NewJob{
		Kind:     KindSendReminder,
		Payload:  jobPayload{BookingID: b.ID},
		RunAt:    at,
		DedupKey: KindSendReminder + ":" + b.ID.String(),
	})
	return err
}

// ExpireHold expires a lapsed hold and records booking.expired, in one
// transaction. ok is false when there is nothing to do (confirmed, cancelled,
// already expired, or not lapsed), so running it twice is harmless.
func (s *PostgresStore) ExpireHold(ctx context.Context, id uuid.UUID) (b Booking, ok bool, err error) {
	err = db.WithTx(ctx, s.pool, func(q *sqlc.Queries) error {
		row, qerr := q.ExpireHold(ctx, id)
		switch {
		case errors.Is(qerr, pgx.ErrNoRows):
			return nil
		case qerr != nil:
			return fmt.Errorf("expire hold %s: %w", id, qerr)
		}
		b, ok = toBooking(sqlc.GetBookingRow(row)), true
		return emit(ctx, q, events.TypeBookingExpired, b)
	})
	if err != nil {
		return Booking{}, false, err
	}
	if ok {
		outcomes.WithLabelValues(OutcomeExpired).Inc()
	}
	return b, ok, nil
}

// SendReminder records booking.reminder_due for a confirmed booking that has
// not started and has not been reminded, marking it reminded in the same
// transaction. sent is false otherwise (cancelled, started, or already
// reminded), so a repeated run sends nothing.
func (s *PostgresStore) SendReminder(ctx context.Context, id uuid.UUID) (sent bool, err error) {
	err = db.WithTx(ctx, s.pool, func(q *sqlc.Queries) error {
		row, qerr := q.MarkReminderSent(ctx, id)
		switch {
		case errors.Is(qerr, pgx.ErrNoRows):
			return nil
		case qerr != nil:
			return fmt.Errorf("mark reminder sent %s: %w", id, qerr)
		}
		b := toBooking(sqlc.GetBookingRow{
			ID: row.ID, ProviderID: row.ProviderID, CustomerID: row.CustomerID,
			StartAt: row.StartAt, EndAt: row.EndAt, Status: row.Status,
			HoldExpiresAt: row.HoldExpiresAt, CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
		})
		sent = true
		// The event occurred when the reminder was marked, not at the last status change.
		return emitAt(ctx, q, events.TypeBookingReminderDue, b, row.ReminderSentAt)
	})
	return sent, err
}

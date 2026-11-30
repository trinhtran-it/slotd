// Package events defines the integration events slotd publishes and the
// envelope they travel in. It is shared by producers (the booking store, via
// the outbox) and consumers, and has no dependencies on either.
//
// Compatibility rule: within a version, fields may be added but never removed
// or changed in meaning. Breaking changes get a new version (and subject).
package events

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Event types. The NATS subject is "<type>.v<version>", e.g. booking.held.v1.
const (
	TypeBookingHeld      = "booking.held"
	TypeBookingConfirmed = "booking.confirmed"
	TypeBookingCancelled = "booking.cancelled"
	TypeBookingExpired   = "booking.expired"
	// TypeBookingReminderDue: a confirmed booking starts within 24 hours.
	// Emitted at most once per booking, by the send_reminder job.
	TypeBookingReminderDue = "booking.reminder_due"
)

// BookingSubjects matches every booking event subject.
const BookingSubjects = "booking.>"

// Envelope wraps every event.
type Envelope struct {
	ID         uuid.UUID       `json:"id"` // unique per event; consumers deduplicate on it
	Type       string          `json:"type"`
	Version    int             `json:"version"`
	OccurredAt time.Time       `json:"occurred_at"`
	Data       json.RawMessage `json:"data"`
}

// Subject is the NATS subject the event is published on.
func (e Envelope) Subject() string {
	return fmt.Sprintf("%s.v%d", e.Type, e.Version)
}

// New builds a v1 envelope with a fresh time-ordered ID.
func New(eventType string, occurredAt time.Time, data any) (Envelope, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return Envelope{}, fmt.Errorf("event id: %w", err)
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return Envelope{}, fmt.Errorf("encode %s data: %w", eventType, err)
	}
	return Envelope{ID: id, Type: eventType, Version: 1, OccurredAt: occurredAt.UTC(), Data: raw}, nil
}

// Booking is the data of every booking.*.v1 event: the booking's state right
// after the change, so consumers rarely need to call back.
type Booking struct {
	BookingID     uuid.UUID  `json:"booking_id"`
	ProviderID    uuid.UUID  `json:"provider_id"`
	CustomerID    uuid.UUID  `json:"customer_id"`
	Start         time.Time  `json:"start"`
	End           time.Time  `json:"end"`
	Status        string     `json:"status"`
	HoldExpiresAt *time.Time `json:"hold_expires_at,omitempty"`
}

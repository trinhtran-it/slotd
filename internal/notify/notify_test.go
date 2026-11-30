package notify

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/trinhtran-it/slotd/internal/events"
)

func TestNotificationFor(t *testing.T) {
	exp := time.Date(2030, 1, 7, 9, 10, 0, 0, time.UTC)
	data := events.Booking{BookingID: uuid.New(), CustomerID: uuid.New(), Status: "held",
		Start: time.Date(2030, 1, 7, 10, 0, 0, 0, time.UTC), End: time.Date(2030, 1, 7, 11, 0, 0, 0, time.UTC), HoldExpiresAt: &exp}
	held, err := events.New(events.TypeBookingHeld, time.Now(), data)
	if err != nil {
		t.Fatal(err)
	}
	data.Status = "confirmed"
	reminder, err := events.New(events.TypeBookingReminderDue, time.Now(), data)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name    string
		env     events.Envelope
		wantOK  bool
		wantErr bool
		check   func(t *testing.T, n Notification)
	}{
		{name: "held mentions confirm deadline", env: held, wantOK: true, check: func(t *testing.T, n Notification) {
			if n.CustomerID != data.CustomerID || n.EventID != held.ID || !strings.Contains(n.Body, "Confirm before 2030-01-07T09:10:00Z") {
				t.Fatalf("notification = %+v", n)
			}
		}},
		{name: "reminder names the start", env: reminder, wantOK: true, check: func(t *testing.T, n Notification) {
			if !strings.HasPrefix(n.Subject, "Reminder") || !strings.Contains(n.Body, "starts at 2030-01-07T10:00:00Z") {
				t.Fatalf("notification = %+v", n)
			}
		}},
		{name: "unknown type ignored", env: events.Envelope{ID: uuid.New(), Type: "booking.rescheduled", Version: 1}},
		{name: "newer version ignored", env: events.Envelope{ID: uuid.New(), Type: events.TypeBookingHeld, Version: 2}},
		{name: "bad data is permanent", env: events.Envelope{ID: uuid.New(), Type: events.TypeBookingHeld, Version: 1, Data: json.RawMessage(`"x"`)}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, ok, err := notificationFor(tt.env)
			if (err != nil) != tt.wantErr || ok != tt.wantOK {
				t.Fatalf("ok=%v err=%v, want ok=%v err=%v", ok, err, tt.wantOK, tt.wantErr)
			}
			if tt.check != nil {
				tt.check(t, n)
			}
		})
	}
}

func TestBackoff(t *testing.T) {
	c := &Consumer{opts: Options{Backoff: []time.Duration{time.Second, 5 * time.Second}}}
	for delivered, want := range map[uint64]time.Duration{1: time.Second, 2: 5 * time.Second, 3: 5 * time.Second, 10: 5 * time.Second} {
		if got := c.backoff(delivered); got != want {
			t.Errorf("backoff(%d) = %s, want %s", delivered, got, want)
		}
	}
}

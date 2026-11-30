package events

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestNew(t *testing.T) {
	at := time.Date(2030, 1, 7, 9, 0, 0, 0, time.FixedZone("x", 3600))
	data := Booking{BookingID: uuid.New(), Status: "held", Start: at, End: at.Add(time.Hour)}

	env, err := New(TypeBookingHeld, at, data)
	if err != nil {
		t.Fatal(err)
	}
	if env.ID.Version() != 7 || env.Version != 1 || env.Type != TypeBookingHeld {
		t.Fatalf("envelope = %+v", env)
	}
	if env.Subject() != "booking.held.v1" {
		t.Fatalf("Subject() = %q", env.Subject())
	}
	if env.OccurredAt.Location() != time.UTC || !env.OccurredAt.Equal(at) {
		t.Fatalf("OccurredAt = %s, want %s in UTC", env.OccurredAt, at)
	}

	// Round trip through JSON, as it travels.
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	var back Envelope
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	var got Booking
	if err := json.Unmarshal(back.Data, &got); err != nil {
		t.Fatal(err)
	}
	if back.ID != env.ID || got.BookingID != data.BookingID || got.Status != "held" {
		t.Fatalf("round trip lost data: %+v / %+v", back, got)
	}
}

func TestEnvelopeWireFormat(t *testing.T) {
	env := Envelope{ID: uuid.Nil, Type: TypeBookingConfirmed, Version: 1,
		OccurredAt: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC), Data: json.RawMessage(`{}`)}
	raw, _ := json.Marshal(env)
	want := `{"id":"00000000-0000-0000-0000-000000000000","type":"booking.confirmed","version":1,"occurred_at":"2030-01-01T00:00:00Z","data":{}}`
	if string(raw) != want {
		t.Fatalf("wire format changed:\n got %s\nwant %s", raw, want)
	}
}

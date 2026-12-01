package booking

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Outcome label values of slotd_booking_outcomes_total.
const (
	OutcomeWon       = "won"       // hold created
	OutcomeConflict  = "conflict"  // hold rejected: the slot was taken
	OutcomeExpired   = "expired"   // hold lapsed unconfirmed (by the expire_hold job or lazily)
	OutcomeConfirmed = "confirmed" // hold confirmed
	OutcomeCancelled = "cancelled" // booking cancelled
)

// outcomes counts what happened to bookings. Each outcome is recorded once,
// after the transaction that decided it committed; the api and worker
// processes each count their own (sum them in queries).
var outcomes = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "slotd_booking_outcomes_total",
	Help: "Booking outcomes: won, conflict, expired, confirmed, cancelled.",
}, []string{"outcome"})

func init() {
	// Export every series from the start, so rate() works before the first event.
	for _, o := range []string{OutcomeWon, OutcomeConflict, OutcomeExpired, OutcomeConfirmed, OutcomeCancelled} {
		outcomes.WithLabelValues(o)
	}
}

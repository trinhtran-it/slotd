package availability

import (
	"fmt"
	"testing"
	"time"
)

// benchInput is a busy provider in Europe/Berlin: weekdays 08:00-12:00 and
// 13:00-20:00, asked for 30-minute slots over 31 days (the API's maximum
// range), with `booked` of its ~460 slots already taken.
func benchInput(b *testing.B, booked int) (windows []Interval, from, to time.Time, busy []Interval) {
	b.Helper()
	loc, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		b.Fatal(err)
	}
	var rules []Rule
	for wd := time.Monday; wd <= time.Friday; wd++ {
		rules = append(rules, Rule{Weekday: wd, Start: 8 * 60, End: 12 * 60}, Rule{Weekday: wd, Start: 13 * 60, End: 20 * 60})
	}
	from = time.Date(2030, 3, 1, 0, 0, 0, 0, time.UTC)
	to = from.Add(31 * 24 * time.Hour)
	windows = Windows(rules, loc, from, to)
	all := Slots(windows, from, to, 30*time.Minute, nil)
	if booked > len(all) {
		b.Fatalf("only %d slots", len(all))
	}
	// Spread the bookings evenly; ListBusyIntervals returns them sorted by start.
	for i := range booked {
		busy = append(busy, all[i*len(all)/booked])
	}
	return windows, from, to, busy
}

func BenchmarkSlots(b *testing.B) {
	for _, booked := range []int{0, 50, 250, 450} {
		b.Run(fmt.Sprintf("booked=%d", booked), func(b *testing.B) {
			windows, from, to, busy := benchInput(b, booked)
			b.ReportAllocs()
			for b.Loop() {
				Slots(windows, from, to, 30*time.Minute, busy)
			}
		})
	}
}

func BenchmarkWindows(b *testing.B) {
	loc, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		b.Fatal(err)
	}
	var rules []Rule
	for wd := time.Monday; wd <= time.Friday; wd++ {
		rules = append(rules, Rule{Weekday: wd, Start: 8 * 60, End: 12 * 60}, Rule{Weekday: wd, Start: 13 * 60, End: 20 * 60})
	}
	from := time.Date(2030, 3, 1, 0, 0, 0, 0, time.UTC)
	to := from.Add(31 * 24 * time.Hour)
	b.ReportAllocs()
	for b.Loop() {
		Windows(rules, loc, from, to)
	}
}

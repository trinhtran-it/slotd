package booking

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/trinhtran-it/slotd/internal/availability"
	"github.com/trinhtran-it/slotd/internal/events"
	"github.com/trinhtran-it/slotd/internal/outbox"
	"github.com/trinhtran-it/slotd/internal/platform/db"
	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
)

// PostgresStore is the Store backed by Postgres via sqlc-generated queries.
type PostgresStore struct {
	pool *pgxpool.Pool
	q    *sqlc.Queries
}

var _ Store = (*PostgresStore)(nil)

// NewPostgresStore returns a store using pool.
func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{pool: pool, q: sqlc.New(pool)}
}

// CreateProvider inserts p.
func (s *PostgresStore) CreateProvider(ctx context.Context, p Provider) (Provider, error) {
	row, err := s.q.CreateProvider(ctx, sqlc.CreateProviderParams{ID: p.ID, Name: p.Name, Timezone: p.Timezone})
	if err != nil {
		return Provider{}, fmt.Errorf("create provider: %w", err)
	}
	return toProvider(row), nil
}

// GetProvider returns ErrNotFound if id does not exist.
func (s *PostgresStore) GetProvider(ctx context.Context, id uuid.UUID) (Provider, error) {
	row, err := s.q.GetProvider(ctx, id)
	if err != nil {
		return Provider{}, mapErr(err, "provider", id)
	}
	return toProvider(row), nil
}

// ReplaceRules atomically swaps a provider's rules. The provider row is locked
// first so concurrent replacements serialize instead of interleaving.
func (s *PostgresStore) ReplaceRules(ctx context.Context, providerID uuid.UUID, rules []availability.Rule) error {
	return db.WithTx(ctx, s.pool, func(q *sqlc.Queries) error {
		if _, err := q.LockProvider(ctx, providerID); err != nil {
			return mapErr(err, "provider", providerID)
		}
		if err := q.DeleteAvailabilityRules(ctx, providerID); err != nil {
			return fmt.Errorf("delete rules: %w", err)
		}
		if len(rules) == 0 {
			return nil
		}
		params := make([]sqlc.InsertAvailabilityRulesParams, len(rules))
		for i, r := range rules {
			params[i] = sqlc.InsertAvailabilityRulesParams{
				ProviderID: providerID,
				Weekday:    smallint(int(r.Weekday)),
				StartMin:   smallint(int(r.Start)),
				EndMin:     smallint(int(r.End)),
			}
		}
		if _, err := q.InsertAvailabilityRules(ctx, params); err != nil {
			return fmt.Errorf("insert rules: %w", err)
		}
		return nil
	})
}

// Rules returns a provider's weekly rules ordered by weekday and start.
func (s *PostgresStore) Rules(ctx context.Context, providerID uuid.UUID) ([]availability.Rule, error) {
	rows, err := s.q.ListAvailabilityRules(ctx, providerID)
	if err != nil {
		return nil, fmt.Errorf("list rules: %w", err)
	}
	rules := make([]availability.Rule, len(rows))
	for i, r := range rows {
		rules[i] = availability.Rule{
			Weekday: time.Weekday(r.Weekday),
			Start:   availability.Clock(r.StartMin),
			End:     availability.Clock(r.EndMin),
		}
	}
	return rules, nil
}

// BusyIntervals returns active bookings overlapping [from, to), ordered by start.
func (s *PostgresStore) BusyIntervals(ctx context.Context, providerID uuid.UUID, from, to time.Time) ([]availability.Interval, error) {
	rows, err := s.q.ListBusyIntervals(ctx, sqlc.ListBusyIntervalsParams{ProviderID: providerID, FromAt: from, ToAt: to})
	if err != nil {
		return nil, fmt.Errorf("list busy intervals: %w", err)
	}
	out := make([]availability.Interval, len(rows))
	for i, r := range rows {
		out[i] = availability.Interval{Start: r.StartAt, End: r.EndAt}
	}
	return out, nil
}

// InsertHold inserts b as held, expiring ttl after the database's now().
// In the same transaction it first expires lapsed holds overlapping b, so they
// stop blocking, records booking.expired / booking.held events in the outbox,
// and schedules the expire_hold job for the new hold. It returns ErrSlotTaken if an active booking overlaps; then nothing
// (including the expirations) is committed.
func (s *PostgresStore) InsertHold(ctx context.Context, b Booking, ttl time.Duration) (Booking, error) {
	var out Booking
	var lazilyExpired int
	err := db.WithTx(ctx, s.pool, func(q *sqlc.Queries) error {
		expired, err := q.ExpireLapsedHolds(ctx, sqlc.ExpireLapsedHoldsParams{
			ProviderID: b.ProviderID, StartAt: b.Start, EndAt: b.End,
		})
		if err != nil {
			return fmt.Errorf("expire lapsed holds: %w", err)
		}
		lazilyExpired = len(expired)
		for _, row := range expired {
			// ExpireLapsedHoldsRow and GetBookingRow select the same columns.
			if err = emit(ctx, q, events.TypeBookingExpired, toBooking(sqlc.GetBookingRow(row))); err != nil {
				return err
			}
		}

		row, err := q.InsertHold(ctx, sqlc.InsertHoldParams{
			ID:             b.ID,
			ProviderID:     b.ProviderID,
			CustomerID:     b.CustomerID,
			StartAt:        b.Start,
			EndAt:          b.End,
			HoldTtlSeconds: ttl.Seconds(),
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrSlotTaken // ON CONFLICT DO NOTHING: an active booking overlaps
		}
		if err != nil {
			return mapErr(err, "provider", b.ProviderID)
		}
		out = toBooking(sqlc.GetBookingRow(row))
		if err = emit(ctx, q, events.TypeBookingHeld, out); err != nil {
			return err
		}
		return enqueueExpiry(ctx, q, out)
	})
	if errors.Is(err, ErrSlotTaken) {
		outcomes.WithLabelValues(OutcomeConflict).Inc() // the lazy expirations rolled back too
	}
	if err != nil {
		return Booking{}, err
	}
	outcomes.WithLabelValues(OutcomeWon).Inc()
	outcomes.WithLabelValues(OutcomeExpired).Add(float64(lazilyExpired))
	return out, nil
}

// ConfirmHold moves a held, unexpired booking to confirmed in one conditional
// UPDATE, records booking.confirmed and schedules the send_reminder job, all in
// one transaction. ok is false if no row matched (missing, expired or wrong
// status); then nothing is written.
func (s *PostgresStore) ConfirmHold(ctx context.Context, id uuid.UUID) (Booking, bool, error) {
	return s.transition(ctx, id, events.TypeBookingConfirmed, func(q *sqlc.Queries) (sqlc.GetBookingRow, error) {
		row, err := q.ConfirmHold(ctx, id)
		return sqlc.GetBookingRow(row), err
	}, enqueueReminder, OutcomeConfirmed)
}

// CancelBooking moves a confirmed or unexpired held booking to cancelled in one
// conditional UPDATE and records booking.cancelled. ok is false if no row matched.
func (s *PostgresStore) CancelBooking(ctx context.Context, id uuid.UUID) (Booking, bool, error) {
	return s.transition(ctx, id, events.TypeBookingCancelled, func(q *sqlc.Queries) (sqlc.GetBookingRow, error) {
		row, err := q.CancelBooking(ctx, id)
		return sqlc.GetBookingRow(row), err
	}, nil, OutcomeCancelled)
}

func (s *PostgresStore) transition(
	ctx context.Context, id uuid.UUID, eventType string,
	update func(*sqlc.Queries) (sqlc.GetBookingRow, error),
	then func(context.Context, *sqlc.Queries, Booking) error, // optional, in the same transaction
	outcome string,
) (b Booking, ok bool, err error) {
	err = db.WithTx(ctx, s.pool, func(q *sqlc.Queries) error {
		row, uerr := update(q)
		switch {
		case errors.Is(uerr, pgx.ErrNoRows):
			return nil // not allowed; the service explains why
		case uerr != nil:
			return fmt.Errorf("booking %s: %w", id, uerr)
		}
		b, ok = toBooking(row), true
		if eerr := emit(ctx, q, eventType, b); eerr != nil {
			return eerr
		}
		if then != nil {
			return then(ctx, q, b)
		}
		return nil
	})
	if err != nil {
		return Booking{}, false, err
	}
	if ok {
		outcomes.WithLabelValues(outcome).Inc()
	}
	return b, ok, nil
}

// emit records an event about b in the outbox, inside the caller's transaction.
// OccurredAt is the row's updated_at, i.e. the database's clock at the change.
func emit(ctx context.Context, q *sqlc.Queries, eventType string, b Booking) error {
	return emitAt(ctx, q, eventType, b, b.UpdatedAt)
}

func emitAt(ctx context.Context, q *sqlc.Queries, eventType string, b Booking, occurredAt time.Time) error {
	env, err := events.New(eventType, occurredAt, events.Booking{
		BookingID:     b.ID,
		ProviderID:    b.ProviderID,
		CustomerID:    b.CustomerID,
		Start:         b.Start,
		End:           b.End,
		Status:        string(b.Status),
		HoldExpiresAt: b.HoldExpiresAt,
	})
	if err != nil {
		return err
	}
	return outbox.Enqueue(ctx, q, b.ID, env)
}

// GetBooking returns ErrNotFound if id does not exist.
func (s *PostgresStore) GetBooking(ctx context.Context, id uuid.UUID) (Booking, error) {
	row, err := s.q.GetBooking(ctx, id)
	if err != nil {
		return Booking{}, mapErr(err, "booking", id)
	}
	return toBooking(row), nil
}

// mapErr translates Postgres errors into domain errors.
func mapErr(err error, entity string, id uuid.UUID) error {
	var pgErr *pgconn.PgError
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return fmt.Errorf("%s %s: %w", entity, id, ErrNotFound)
	case errors.As(err, &pgErr) && pgErr.Code == db.CodeExclusionViolation:
		return ErrSlotTaken
	case errors.As(err, &pgErr) && pgErr.Code == db.CodeForeignKeyViolation:
		return fmt.Errorf("%s %s: %w", entity, id, ErrNotFound)
	default:
		return fmt.Errorf("%s %s: %w", entity, id, err)
	}
}

func toBooking(r sqlc.GetBookingRow) Booking {
	return Booking{
		ID:            r.ID,
		ProviderID:    r.ProviderID,
		CustomerID:    r.CustomerID,
		Start:         r.StartAt.UTC(),
		End:           r.EndAt.UTC(),
		Status:        Status(r.Status),
		HoldExpiresAt: r.HoldExpiresAt,
		CreatedAt:     r.CreatedAt,
		UpdatedAt:     r.UpdatedAt,
	}
}

func toProvider(r sqlc.Provider) Provider {
	return Provider{ID: r.ID, Name: r.Name, Timezone: r.Timezone, CreatedAt: r.CreatedAt}
}

// smallint narrows values the domain has already range-checked
// (weekday 0-6, minutes 0-1440) to the smallint columns.
func smallint(v int) int16 {
	if v < 0 || v > 1440 {
		panic(fmt.Sprintf("smallint: %d out of validated range", v))
	}
	return int16(v) //nolint:gosec // range checked above
}

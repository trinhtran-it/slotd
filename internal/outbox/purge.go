package outbox

import (
	"context"
	"time"

	"github.com/trinhtran-it/slotd/internal/platform/db"
	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
)

// Retention of relayed events and consumer inbox rows.
//
// An inbox row only matters while its event can still be redelivered. The
// BOOKINGS stream keeps messages for 7 days, so 14 days leaves a margin.
const (
	PublishedRetention = 7 * 24 * time.Hour
	InboxRetention     = 14 * 24 * time.Hour
)

// Purge deletes published outbox rows and inbox rows past their retention and
// returns how many of each it deleted. Unpublished rows are never touched.
func Purge(ctx context.Context, q *sqlc.Queries) (outbox, inbox int64, err error) {
	outbox, err = db.DeleteInBatches(ctx, func(ctx context.Context, batch int32) (int64, error) {
		return q.PurgePublishedOutbox(ctx, sqlc.PurgePublishedOutboxParams{
			OlderThanSeconds: PublishedRetention.Seconds(), BatchSize: batch,
		})
	})
	if err != nil {
		return outbox, 0, err
	}
	inbox, err = db.DeleteInBatches(ctx, func(ctx context.Context, batch int32) (int64, error) {
		return q.PurgeInbox(ctx, sqlc.PurgeInboxParams{OlderThanSeconds: InboxRetention.Seconds(), BatchSize: batch})
	})
	return outbox, inbox, err
}

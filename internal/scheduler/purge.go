package scheduler

import (
	"context"
	"time"

	"github.com/trinhtran-it/slotd/internal/platform/db"
	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
)

// Retention of finished jobs. Dead jobs are kept longer: someone has to look
// at them.
const (
	SucceededRetention = 7 * 24 * time.Hour
	DeadRetention      = 30 * 24 * time.Hour
)

// PurgeFinished deletes succeeded and dead jobs past their retention and
// returns how many it deleted.
func PurgeFinished(ctx context.Context, q *sqlc.Queries) (int64, error) {
	return db.DeleteInBatches(ctx, func(ctx context.Context, batch int32) (int64, error) {
		return q.PurgeFinishedJobs(ctx, sqlc.PurgeFinishedJobsParams{
			SucceededOlderThanSeconds: SucceededRetention.Seconds(),
			DeadOlderThanSeconds:      DeadRetention.Seconds(),
			BatchSize:                 batch,
		})
	})
}

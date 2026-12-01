package scheduler

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
)

// jobDuration is how long handlers take, by kind and what happened next
// (succeeded, retry, dead, released).
var jobDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "slotd_job_duration_seconds",
	Help:    "Job handler duration by kind and outcome.",
	Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
}, []string{"kind", "outcome"})

// QueueCollector reports the job queue per kind, read from the database at
// scrape time (so the numbers cover every worker, and are right even with
// none running):
//
//   - slotd_job_queue_depth{kind,state}: due (waiting to be claimed),
//     scheduled (run_at in the future), running, dead;
//   - slotd_job_queue_lag_seconds{kind}: how overdue the most overdue due job
//     is. It stays below the poll interval while workers keep up.
type QueueCollector struct {
	q     *sqlc.Queries
	depth *prometheus.Desc
	lag   *prometheus.Desc
}

var _ prometheus.Collector = (*QueueCollector)(nil)

// NewQueueCollector returns a collector querying pool.
func NewQueueCollector(pool *pgxpool.Pool) *QueueCollector {
	return &QueueCollector{
		q:     sqlc.New(pool),
		depth: prometheus.NewDesc("slotd_job_queue_depth", "Jobs by kind and state (due, scheduled, running, dead).", []string{"kind", "state"}, nil),
		lag:   prometheus.NewDesc("slotd_job_queue_lag_seconds", "How long the most overdue due job has waited, by kind.", []string{"kind"}, nil),
	}
}

// Describe implements prometheus.Collector.
func (c *QueueCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.depth
	ch <- c.lag
}

// Collect implements prometheus.Collector.
func (c *QueueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	rows, err := c.q.JobQueueStats(ctx)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(c.depth, err)
		return
	}
	for _, r := range rows {
		for state, n := range map[string]int64{"due": r.Due, "scheduled": r.Scheduled, "running": r.Running, "dead": r.Dead} {
			ch <- prometheus.MustNewConstMetric(c.depth, prometheus.GaugeValue, float64(n), r.Kind, state)
		}
		ch <- prometheus.MustNewConstMetric(c.lag, prometheus.GaugeValue, r.LagSeconds, r.Kind)
	}
}

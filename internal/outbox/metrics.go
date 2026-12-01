package outbox

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
)

var publishedTotal = promauto.NewCounter(prometheus.CounterOpts{
	Name: "slotd_outbox_published_total",
	Help: "Outbox rows published to the broker and marked published.",
})

// BacklogCollector reports the outbox backlog, read from the database at
// scrape time so it is correct whichever relay (or none) is running:
//
//   - slotd_outbox_unpublished: events waiting to be published;
//   - slotd_outbox_lag_seconds: how long the oldest of them has waited. Near
//     zero normally; it grows if the relay is down or the broker unreachable.
type BacklogCollector struct {
	q           *sqlc.Queries
	unpublished *prometheus.Desc
	lag         *prometheus.Desc
}

var _ prometheus.Collector = (*BacklogCollector)(nil)

// NewBacklogCollector returns a collector querying pool.
func NewBacklogCollector(pool *pgxpool.Pool) *BacklogCollector {
	return &BacklogCollector{
		q:           sqlc.New(pool),
		unpublished: prometheus.NewDesc("slotd_outbox_unpublished", "Outbox rows not yet published.", nil, nil),
		lag:         prometheus.NewDesc("slotd_outbox_lag_seconds", "Age of the oldest unpublished outbox row.", nil, nil),
	}
}

// Describe implements prometheus.Collector.
func (c *BacklogCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.unpublished
	ch <- c.lag
}

// Collect implements prometheus.Collector.
func (c *BacklogCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	b, err := c.q.OutboxBacklog(ctx)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(c.lag, err)
		return
	}
	ch <- prometheus.MustNewConstMetric(c.unpublished, prometheus.GaugeValue, float64(b.Unpublished))
	ch <- prometheus.MustNewConstMetric(c.lag, prometheus.GaugeValue, b.LagSeconds)
}

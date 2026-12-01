package db

import (
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

// PoolCollector exports pgxpool statistics. Acquire wait time is the signal to
// watch under load: requests queuing for a connection show up there before
// they show up as database latency.
type PoolCollector struct {
	pool                                   *pgxpool.Pool
	acquired, idle, total, maxConns        *prometheus.Desc
	acquireCount, emptyAcquire, acquireDur *prometheus.Desc
}

var _ prometheus.Collector = (*PoolCollector)(nil)

// NewPoolCollector returns a collector for pool.
func NewPoolCollector(pool *pgxpool.Pool) *PoolCollector {
	d := func(name, help string) *prometheus.Desc {
		return prometheus.NewDesc("slotd_db_pool_"+name, help, nil, nil)
	}
	return &PoolCollector{
		pool:         pool,
		acquired:     d("acquired_conns", "Connections currently checked out."),
		idle:         d("idle_conns", "Idle connections."),
		total:        d("total_conns", "Open connections."),
		maxConns:     d("max_conns", "Pool size limit."),
		acquireCount: d("acquires_total", "Successful connection acquires."),
		emptyAcquire: d("empty_acquires_total", "Acquires that had to wait because no connection was idle."),
		acquireDur:   d("acquire_wait_seconds_total", "Total time spent acquiring connections."),
	}
}

// Describe implements prometheus.Collector.
func (c *PoolCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.acquired, c.idle, c.total, c.maxConns, c.acquireCount, c.emptyAcquire, c.acquireDur} {
		ch <- d
	}
}

// Collect implements prometheus.Collector.
func (c *PoolCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.pool.Stat()
	gauge := func(d *prometheus.Desc, v float64) { ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v) }
	counter := func(d *prometheus.Desc, v float64) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, v)
	}
	gauge(c.acquired, float64(s.AcquiredConns()))
	gauge(c.idle, float64(s.IdleConns()))
	gauge(c.total, float64(s.TotalConns()))
	gauge(c.maxConns, float64(s.MaxConns()))
	counter(c.acquireCount, float64(s.AcquireCount()))
	counter(c.emptyAcquire, float64(s.EmptyAcquireCount()))
	counter(c.acquireDur, s.AcquireDuration().Seconds())
}

// Package scheduler is a Postgres-backed delayed-job queue (see ADR-004).
//
// Jobs are rows in the jobs table. Producers call [Enqueue] with a
// *sqlc.Queries, usually inside the transaction that makes the job necessary,
// so a job exists if and only if its cause committed. A [Scheduler] claims due
// jobs with FOR UPDATE SKIP LOCKED, holds each under a lease and runs it on a
// pool of goroutines:
//
//   - success marks the job succeeded;
//   - failure retries it with exponential backoff and jitter;
//   - after max_attempts, or on a [Permanent] error, the job is dead (kept for
//     inspection, never silently dropped);
//   - a worker that dies loses its lease, and the reaper requeues the job.
//
// Delivery is at-least-once: a worker can finish a job's work and die before
// recording it, so the job runs again. Handlers must be idempotent; the
// booking handlers use conditional UPDATEs, so a second run matches no row.
package scheduler

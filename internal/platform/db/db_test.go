package db

import "testing"

func TestQueryName(t *testing.T) {
	tests := map[string]string{
		"-- name: InsertHold :one\nINSERT INTO bookings ...": "InsertHold",
		"  -- name: ClaimJobs :many\nWITH next AS ...":       "ClaimJobs",
		"SELECT 1":                      "SELECT",
		"-- a comment\nupdate jobs set": "UPDATE",
		"LISTEN outbox":                 "LISTEN",
	}
	for sql, want := range tests {
		if got := QueryName(sql); got != want {
			t.Errorf("QueryName(%q) = %q, want %q", sql, got, want)
		}
	}
}

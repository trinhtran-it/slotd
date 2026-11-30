//go:build integration

// Package natstest starts a throwaway NATS server with JetStream for
// integration tests.
package natstest

import (
	"context"
	"fmt"
	"io"
	"log"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"

	"github.com/trinhtran-it/slotd/internal/platform/natsx"
)

// Server is a running NATS with the slotd streams declared.
type Server struct {
	URL string
	NC  *nats.Conn
	JS  jetstream.JetStream

	terminate func()
}

// Close disconnects and removes the container.
func (s *Server) Close() {
	s.NC.Close()
	s.terminate()
}

// Start runs NATS (JetStream enabled) in a container and declares the streams.
func Start(ctx context.Context) (*Server, error) {
	ctr, err := tcnats.Run(ctx, "nats:2.15-alpine", testcontainers.WithLogger(log.New(io.Discard, "", 0)))
	if err != nil {
		return nil, fmt.Errorf("start nats container: %w", err)
	}
	terminate := func() { _ = testcontainers.TerminateContainer(ctr) }

	url, err := ctr.ConnectionString(ctx)
	if err != nil {
		terminate()
		return nil, fmt.Errorf("nats url: %w", err)
	}
	nc, err := nats.Connect(url)
	if err != nil {
		terminate()
		return nil, fmt.Errorf("connect nats: %w", err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		terminate()
		return nil, err
	}
	if err := natsx.EnsureStreams(ctx, js); err != nil {
		nc.Close()
		terminate()
		return nil, err
	}
	return &Server{URL: url, NC: nc, JS: js, terminate: terminate}, nil
}

// Reset purges the slotd streams so a test starts from empty.
func (s *Server) Reset(ctx context.Context) error {
	for _, name := range []string{natsx.StreamBookings, natsx.StreamDLQ} {
		st, err := s.JS.Stream(ctx, name)
		if err != nil {
			return err
		}
		if err := st.Purge(ctx); err != nil {
			return err
		}
	}
	return nil
}

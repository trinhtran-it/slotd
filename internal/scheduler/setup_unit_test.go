//go:build !integration

package scheduler

func setup() (teardown func(), err error) { return func() {}, nil }

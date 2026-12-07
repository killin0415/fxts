package main

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"
)

type checkProvision func(context.Context, uuid.UUID) (bool, error)

func (f checkProvision) IsProvisioned(ctx context.Context, id uuid.UUID) (bool, error) {
	return f(ctx, id)
}

func TestConfirmationDeadlineReachesTheRead(t *testing.T) {
	err := reportProvisioned(context.Background(), checkProvision(func(ctx context.Context, _ uuid.UUID) (bool, error) {
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > provisionWait {
			t.Error("database read lacks confirmation deadline")
		}
		return true, nil
	}), uuid.New())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = reportProvisioned(ctx, checkProvision(func(c context.Context, _ uuid.UUID) (bool, error) { return false, c.Err() }), uuid.New())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("caller cancellation = %v", err)
	}
}

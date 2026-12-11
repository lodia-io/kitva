package ledger

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestOnlyACancellationAfterTheEndOfCtxIsWhatTheEndMadeOfACall(t *testing.T) {
	live := context.Background()
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tt := range []struct {
		name string
		ctx  context.Context
		err  error
		want bool
	}{
		{"a cancellation after the end", ended, fmt.Errorf("get: %w", context.Canceled), true},
		{"gRPC's Canceled after the end", ended, status.Error(codes.Canceled, "context canceled"), true},
		{"a cancellation while ctx lives", live, fmt.Errorf("get: %w", context.Canceled), false},
		{"gRPC's Canceled while ctx lives", live, status.Error(codes.Canceled, "the provider gave up"), false},
		{"a deadline after the end", ended, context.DeadlineExceeded, false},
		{"gRPC's DeadlineExceeded after the end", ended, status.Error(codes.DeadlineExceeded, "too slow"), false},
		{"a failure after the end", ended, errors.New("the lock does not parse"), false},
		{"no error after the end", ended, nil, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := Canceled(tt.ctx, tt.err); got != tt.want {
				t.Errorf("Canceled = %v, want %v", got, tt.want)
			}
		})
	}
}

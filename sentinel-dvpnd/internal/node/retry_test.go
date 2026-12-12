//go:build linux

package node_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sentinel-official/sentinel-dvpnd/internal/node"
)

var errRateLimited = errors.New("rpc error 429")

// failing returns fn that fails `fails` times, then succeeds; calls counts every call.
func failing(fails int, calls *int) func(context.Context) error {
	return func(context.Context) error {
		*calls++
		if *calls <= fails {
			return errRateLimited
		}

		return nil
	}
}

func TestRetryAfter_SucceedsAfterTransientFailures(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		calls, retries := 0, 0
		start := time.Now()
		err := node.RetryAfter(t.Context(), []time.Duration{15 * time.Second, 30 * time.Second, 60 * time.Second},
			failing(2, &calls), func(error, time.Duration) { retries++ })

		require.NoError(t, err)
		require.Equal(t, 3, calls)
		require.Equal(t, 2, retries)
		require.Equal(t, 45*time.Second, time.Since(start))
	})
}

func TestRetryAfter_NoRetryOnSuccess(t *testing.T) {
	t.Parallel()

	calls := 0
	err := node.RetryAfter(t.Context(), []time.Duration{time.Hour}, failing(0, &calls), func(error, time.Duration) {
		t.Fatal("no retry expected")
	})

	require.NoError(t, err)
	require.Equal(t, 1, calls)
}

func TestRetryAfter_GivesUpWithLastError(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		calls := 0
		err := node.RetryAfter(t.Context(), []time.Duration{time.Second, time.Second}, failing(10, &calls), func(error, time.Duration) {})

		require.ErrorIs(t, err, errRateLimited)
		require.Equal(t, 3, calls)
	})
}

func TestRetryAfter_StopsWhenCancelled(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		start := time.Now()

		go func() {
			time.Sleep(5 * time.Second)
			cancel()
		}()

		err := node.RetryAfter(ctx, []time.Duration{time.Minute}, failing(10, &calls), func(error, time.Duration) {})

		require.ErrorIs(t, err, errRateLimited)
		require.Equal(t, 1, calls)
		require.Equal(t, 5*time.Second, time.Since(start))
	})
}

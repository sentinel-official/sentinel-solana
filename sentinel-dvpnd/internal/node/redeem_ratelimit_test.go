//go:build linux

package node_test

import (
	"testing"
	"time"

	"github.com/solana-foundation/solana-go/v2"
	"github.com/stretchr/testify/require"

	"github.com/sentinel-official/sentinel-dvpnd/internal/node"
	"github.com/sentinel-official/sentinel-dvpnd/internal/testutil"
	"github.com/sentinel-official/sentinel-go-sdk/v3/sdktest"
	"github.com/sentinel-official/sentinel-programs/clients/go/dvpn"
)

// These tests are not parallel: they shorten the package's redeem waits.

const testRetries = 4

func rateLimitedRuntime(t *testing.T, channels int) (*node.Runtime, testutil.Home, uint64) {
	t.Helper()

	delays := make([]time.Duration, testRetries)
	for i := range delays {
		delays[i] = time.Millisecond
	}

	t.Cleanup(node.SetRedeemRetryDelays(delays))

	r, home, _ := newRuntime(t)
	cumulative := home.Loaded.Node.Redeem.ThresholdBaseUnits * 2

	for range channels {
		owner, err := solana.NewRandomPrivateKey()
		require.NoError(t, err)

		address := seedChannel(t, r, home, owner, dvpn.PositionModeVoucher)
		seedPosition(t, r, home, address, cumulative)
	}

	home.RPC.Simulate = func(*solana.Transaction) sdktest.SimulateResult {
		return sdktest.SimulateResult{UnitsConsumed: 5_000}
	}

	return r, home, cumulative
}

func redeemedCount(t *testing.T, home testutil.Home, cumulative uint64) int64 {
	t.Helper()

	var count int64
	require.NoError(t, home.DB.Model(&node.Position{}).Where("redeemed = ?", cumulative).Count(&count).Error)

	return count
}

// A rate limited transaction is sent again as the same batch, not split into singles.
func TestRuntime_Redeem_WaitsOutRateLimitWithoutSplitting(t *testing.T) { //nolint:paralleltest
	r, home, cumulative := rateLimitedRuntime(t, 3)
	home.RPC.RateLimited = map[string]int{"getLatestBlockhash": 2}

	require.NoError(t, node.Redeem(t.Context(), r))
	require.Len(t, home.RPC.Sent(), 1)
	require.Equal(t, int64(3), redeemedCount(t, home, cumulative))

	var rows []node.Redemption
	require.NoError(t, home.DB.Find(&rows).Error)
	require.Len(t, rows, 1)
	require.Equal(t, node.RedemptionStatusConfirmed, rows[0].Status)
}

// While the RPC stays unavailable the pass makes a bounded number of calls, records one failure and
// keeps every voucher for the next pass.
func TestRuntime_Redeem_StopsPassWhileRateLimited(t *testing.T) { //nolint:paralleltest
	const limited = 100

	r, home, cumulative := rateLimitedRuntime(t, 20)
	home.RPC.RateLimited = map[string]int{"getLatestBlockhash": limited}

	require.NoError(t, node.Redeem(t.Context(), r))
	require.Empty(t, home.RPC.Sent())
	require.Equal(t, testRetries+1, limited-home.RPC.RateLimited["getLatestBlockhash"])

	var failed int64
	require.NoError(t, home.DB.Model(&node.Redemption{}).Count(&failed).Error)
	require.Equal(t, int64(1), failed)

	home.RPC.RateLimited = nil

	require.NoError(t, node.Redeem(t.Context(), r))
	require.Equal(t, int64(20), redeemedCount(t, home, cumulative))
}

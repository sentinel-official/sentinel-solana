//go:build linux

package node

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/solana-foundation/solana-go/v2"

	"github.com/sentinel-official/sentinel-go-sdk/v3/service"
	"github.com/sentinel-official/sentinel-go-sdk/v3/tx"
	"github.com/sentinel-official/sentinel-programs/clients/go/dvpn"
)

func (r *Runtime) sendHeartbeat(ctx context.Context) error {
	chainCfg, node := r.chainState()

	remaining := node.ListedAt + int64(chainCfg.NodeListingTTLSeconds) - time.Now().Unix()
	if node.Status == dvpn.ListingStatusListed && remaining > int64(sendHeartbeatInterval.Seconds()) {
		return nil
	}

	grant, err := r.programClient.GrantAddress(ctx, r.owner, r.signer, dvpn.PermListNode, r.address)
	if err != nil {
		return err
	}

	instruction, err := dvpn.BuildListNodeInstruction(r.programClient.ProgramID, dvpn.ListNodeParams{
		Grant:  grant,
		Node:   r.address,
		Signer: r.signer,
	})
	if err != nil {
		return err
	}

	_, err = r.sender.Send(ctx, r.privateKey, []solana.Instruction{instruction}, tx.WithLabel("list_node"))
	if err != nil {
		return err
	}

	return r.syncChain(ctx)
}

// syncConfigRetryDelays: a failed listing sync (an RPC 429 at start-up, typically) is retried this
// soon instead of waiting the full syncConfigInterval, so a changed config (protocols, prices, uri)
// reaches the chain within about two minutes. The delays add up to well under the interval.
var syncConfigRetryDelays = []time.Duration{15 * time.Second, 30 * time.Second, 60 * time.Second}

// syncConfigWithRetry is the sync_config job: syncConfig, retried after each delay while it fails.
func (r *Runtime) syncConfigWithRetry(ctx context.Context) error {
	return retryAfter(ctx, syncConfigRetryDelays, r.syncConfig, func(err error, wait time.Duration) {
		r.log.Warn().Err(err).Dur("retry_in", wait).Msg("listing sync failed; retrying")
	})
}

// retryAfter runs fn, and again after each delay while it keeps failing. It returns nil on the first
// success, else the last error; a cancelled ctx ends the wait and returns the error so far.
func retryAfter(ctx context.Context, delays []time.Duration, fn func(context.Context) error, onRetry func(error, time.Duration)) error {
	err := fn(ctx)
	for _, wait := range delays {
		if err == nil {
			return nil
		}

		onRetry(err, wait)

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()

			return err
		case <-timer.C:
		}

		err = fn(ctx)
	}

	return err
}

func (r *Runtime) syncConfig(ctx context.Context) error {
	if err := r.syncChain(ctx); err != nil {
		return err
	}

	_, node := r.chainState()

	protocols, err := protocolMask(r.cfg.ServiceNames())
	if err != nil {
		return err
	}

	var country [2]uint8
	copy(country[:], r.cfg.Country)
	want := dvpn.NodePrices{
		ChannelPricePerGB:   r.cfg.Prices.ChannelPerGB,
		ChannelPricePerHour: r.cfg.Prices.ChannelPerHour,
		LeasePricePerHour:   r.cfg.Prices.LeasePerHour,
	}
	got := dvpn.NodePrices{
		ChannelPricePerGB:   node.ChannelPricePerGB,
		ChannelPricePerHour: node.ChannelPricePerHour,
		LeasePricePerHour:   node.LeasePricePerHour,
	}
	uri := apiURL(r.cfg.API.Hosts[0], r.cfg.API.Port)
	uriBytes := []byte(uri)

	if r.cfg.PriceFeed.Enabled {
		want = got
	}

	if want == got && node.Protocols == protocols && node.Country == country &&
		string(node.URI[:node.URILen]) == uri {
		return nil
	}

	grant, err := r.programClient.GrantAddress(ctx, r.owner, r.signer, dvpn.PermUpdateNode, r.address)
	if err != nil {
		return err
	}

	instruction, err := dvpn.BuildUpdateNodeInstruction(r.programClient.ProgramID, dvpn.UpdateNodeParams{
		Country:   &country,
		Grant:     grant,
		Node:      r.address,
		Prices:    &want,
		Protocols: &protocols,
		Signer:    r.signer,
		URI:       &uriBytes,
	})
	if err != nil {
		return fmt.Errorf("building update_node instruction: %w", err)
	}

	_, err = r.sender.Send(ctx, r.privateKey, []solana.Instruction{instruction}, tx.WithLabel("update_node"))
	if err != nil {
		return err
	}

	return r.refreshMetadata(ctx)
}

func apiURL(host string, port uint16) string {
	return "https://" + net.JoinHostPort(host, strconv.FormatUint(uint64(port), 10))
}

// protocolMask is the on-chain `protocols` value: one bit per protocol the node serves.
func protocolMask(names []string) (uint32, error) {
	var mask uint32

	for _, text := range names {
		name, err := service.ParseName(text)
		if err != nil {
			return 0, err
		}

		mask |= name.Bit()
	}

	return mask, nil
}

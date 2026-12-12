//go:build linux

package node_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"github.com/solana-foundation/solana-go/v2"
	"github.com/stretchr/testify/require"

	"github.com/sentinel-official/sentinel-dvpnd/internal/node"
	"github.com/sentinel-official/sentinel-dvpnd/internal/testutil"
	"github.com/sentinel-official/sentinel-go-sdk/v3/amneziawg"
	"github.com/sentinel-official/sentinel-go-sdk/v3/api"
	"github.com/sentinel-official/sentinel-go-sdk/v3/hysteria2"
	"github.com/sentinel-official/sentinel-go-sdk/v3/nodeapi"
	"github.com/sentinel-official/sentinel-go-sdk/v3/openvpn"
	"github.com/sentinel-official/sentinel-go-sdk/v3/sdktest"
	"github.com/sentinel-official/sentinel-go-sdk/v3/service"
	"github.com/sentinel-official/sentinel-go-sdk/v3/session"
	"github.com/sentinel-official/sentinel-go-sdk/v3/v2ray"
	"github.com/sentinel-official/sentinel-go-sdk/v3/voucher"
	"github.com/sentinel-official/sentinel-go-sdk/v3/wireguard"
	"github.com/sentinel-official/sentinel-go-sdk/v3/xray"
	"github.com/sentinel-official/sentinel-programs/clients/go/dvpn"
)

// ─── Helpers ───

// prefixedServer gives its peers protocol-prefixed ids, as real servers' ids (public keys,
// UUIDs) never collide across protocols, while the fake numbers every server's peers from "a".
type prefixedServer struct {
	service.Server
}

func (s prefixedServer) AddPeer(ctx context.Context, peer service.PeerRequest) (service.PeerResponse, error) {
	response, err := s.Server.AddPeer(ctx, peer)
	response.ID = service.PeerID(s.Name().String() + "-" + string(response.ID))

	return response, err
}

// failingStart is a server whose Start fails.
type failingStart struct {
	service.Server
}

var errStartFailed = errors.New("start failed")

func (failingStart) Start(context.Context) error { return errStartFailed }

func peerFor(name service.Name) nodeapi.PeerRequest {
	return nodeapi.PeerRequest{Name: name, Payload: json.RawMessage(`{"public_key":"client"}`)}
}

// newMultiRuntime is newRuntime serving wireguard (primary) and v2ray through fakes.
func newMultiRuntime(t *testing.T) (*node.Runtime, testutil.Home, *sdktest.FakeState, *sdktest.FakeState) {
	t.Helper()

	r, home, wg := newRuntime(t)
	v2 := sdktest.NewFakeState(v2ray.Name)
	node.SetServices(r, prefixedServer{sdktest.NewFakeServer(wg)}, prefixedServer{sdktest.NewFakeServer(v2)})

	return r, home, wg, v2
}

// newRuntimeOver is a second runtime over `home`'s database: a node restart.
func newRuntimeOver(t *testing.T, home testutil.Home) *node.Runtime {
	t.Helper()

	r, err := node.New(
		home.Loaded, home.DB, home.DaemonKey, home.ProgramClient, home.Sender, zerolog.Nop(), prometheus.NewRegistry(),
	)
	require.NoError(t, err)
	require.NoError(t, node.SyncChain(t.Context(), r))

	return r
}

// ─── On-chain mask ───

func TestProtocolMask_AllCombinations(t *testing.T) {
	t.Parallel()

	all := []service.Name{wireguard.Name, amneziawg.Name, v2ray.Name, xray.Name, openvpn.Name, hysteria2.Name}
	seen := map[uint32]bool{}

	for m := 1; m < 1<<len(all); m++ {
		var (
			names []string
			want  uint32
		)

		for i, name := range all {
			if m&(1<<i) != 0 {
				names = append(names, name.String())
				want |= name.Bit()
			}
		}

		got, err := node.ProtocolMask(names)
		require.NoError(t, err)
		require.Equal(t, want, got, names)
		require.False(t, seen[got], "mask %d repeated", got)
		seen[got] = true
	}

	require.Len(t, seen, 63)

	single, err := node.ProtocolMask([]string{"v2ray"})
	require.NoError(t, err)
	require.Equal(t, v2ray.Name.Bit(), single, "one protocol keeps its own bit")

	_, err = node.ProtocolMask([]string{"ipsec"})
	require.ErrorIs(t, err, service.ErrUnknownName)
}

// ─── Start-up ───

func TestRuntime_StartServices_StopsStartedOnFailure(t *testing.T) {
	t.Parallel()

	r, _, wg := newRuntime(t)
	v2 := sdktest.NewFakeState(v2ray.Name)
	node.SetServices(r, sdktest.NewFakeServer(wg), failingStart{sdktest.NewFakeServer(v2)})

	err := node.StartServices(t.Context(), r)
	require.ErrorIs(t, err, errStartFailed)
	require.ErrorContains(t, err, "v2ray", "the error names the protocol that failed")
	require.True(t, wg.Started())
	require.True(t, wg.Stopped(), "the protocol already started is stopped again")
}

func TestRuntime_StartServices_StartsAll(t *testing.T) {
	t.Parallel()

	r, _, wg := newRuntime(t)
	v2 := sdktest.NewFakeState(v2ray.Name)
	node.SetServices(r, sdktest.NewFakeServer(wg), sdktest.NewFakeServer(v2))

	require.NoError(t, node.StartServices(t.Context(), r))
	require.True(t, wg.Started())
	require.True(t, v2.Started())
	require.NoError(t, r.Stop(t.Context()))
	require.True(t, wg.Stopped())
	require.True(t, v2.Stopped())
}

// ─── Metadata ───

func TestRuntime_MultiService_MetadataAdvertisesPrimary(t *testing.T) {
	t.Parallel()

	r, _, _, _ := newMultiRuntime(t)

	md, err := node.BuildMetadata(t.Context(), r)
	require.NoError(t, err)
	require.Equal(t, wireguard.Name, md.Service.Name, "metadata is unchanged: the primary only")
}

// ─── Sessions ───

func TestRuntime_MultiService_RoutesByProtocol(t *testing.T) {
	t.Parallel()

	r, home, wg, v2 := newMultiRuntime(t)

	open := func(name service.Name) *node.Session {
		channel := seedChannel(t, r, home, home.OwnerKey, dvpn.PositionModeVoucher)
		_, chainNode := node.ChainState(r)
		terms := session.Terms{Basis: session.BasisPerGB, Price: chainNode.ChannelPricePerGB}
		req := voucherRequest(t, home, channel, terms, session.Owed(terms.Basis, terms.Price, session.BytesPerGB))
		admitted, err := node.Admit(t.Context(), r, home.OwnerAddress, req)
		require.NoError(t, err)

		sess, response, err := node.OpenSession(t.Context(), r, admitted, peerFor(name))
		require.NoError(t, err)
		require.Equal(t, name, response.Name)

		return sess
	}

	sessV2 := open(v2ray.Name)
	require.Len(t, v2.AddedPeers(), 1)
	require.Empty(t, wg.AddedPeers(), "a v2ray peer never reaches the wireguard server")
	require.Equal(t, v2ray.Name, node.ServerOf(r, sessV2).Name())

	require.NoError(t, node.CloseSession(t.Context(), r, sessV2, "test"))
	require.Equal(t, []service.PeerID{service.PeerID(sessV2.PeerID)}, v2.RemovedPeers())
	require.Empty(t, wg.RemovedPeers())
}

func TestRuntime_MultiService_ReloadRestoresEachProtocol(t *testing.T) {
	t.Parallel()

	r, home, wg, v2 := newMultiRuntime(t)

	// Two clients (a node keeps one live session per wallet), one per protocol.
	for _, name := range []service.Name{wireguard.Name, v2ray.Name} {
		owner, err := solana.NewRandomPrivateKey()
		require.NoError(t, err)

		channel := seedChannel(t, r, home, owner, dvpn.PositionModeVoucher)
		_, chainNode := node.ChainState(r)
		terms := session.Terms{Basis: session.BasisPerGB, Price: chainNode.ChannelPricePerGB}
		req := voucherRequestBy(t, home, owner, channel, terms, session.Owed(terms.Basis, terms.Price, session.BytesPerGB))
		admitted, err := node.Admit(t.Context(), r, owner.PublicKey(), req)
		require.NoError(t, err)
		_, _, err = node.OpenSession(t.Context(), r, admitted, peerFor(name))
		require.NoError(t, err)
	}

	require.Len(t, wg.AddedPeers(), 1)
	require.Len(t, v2.AddedPeers(), 1)

	// Restart: a new runtime over the same database reloads each session on its own protocol.
	r2 := newRuntimeOver(t, home)
	node.SetServices(r2, prefixedServer{sdktest.NewFakeServer(wg)}, prefixedServer{sdktest.NewFakeServer(v2)})
	require.NoError(t, node.ReloadSessions(t.Context(), r2))
	require.Len(t, wg.AddedPeers(), 2)
	require.Len(t, v2.AddedPeers(), 2)
	require.Equal(t, v2ray.Name, v2.AddedPeers()[1].Name)
}

func TestRuntime_MultiService_ReloadClosesDroppedProtocol(t *testing.T) {
	t.Parallel()

	r, home, wg, v2 := newMultiRuntime(t)

	channel := seedChannel(t, r, home, home.OwnerKey, dvpn.PositionModeVoucher)
	_, chainNode := node.ChainState(r)
	terms := session.Terms{Basis: session.BasisPerGB, Price: chainNode.ChannelPricePerGB}
	req := voucherRequest(t, home, channel, terms, session.Owed(terms.Basis, terms.Price, session.BytesPerGB))
	admitted, err := node.Admit(t.Context(), r, home.OwnerAddress, req)
	require.NoError(t, err)
	sess, _, err := node.OpenSession(t.Context(), r, admitted, peerFor(v2ray.Name))
	require.NoError(t, err)

	// v2ray dropped from the node: its session cannot be restored and is closed (settled).
	r2 := newRuntimeOver(t, home)
	node.SetServices(r2, prefixedServer{sdktest.NewFakeServer(wg)})
	require.NoError(t, node.ReloadSessions(t.Context(), r2))
	require.False(t, node.HasEnforcer(r2, sess.ID))
	require.Len(t, v2.AddedPeers(), 1, "nothing re-added for a dropped protocol")
	require.Empty(t, wg.AddedPeers(), "never moved onto another protocol")
}

func TestRuntime_ServerOf_OldRowsUsePrimary(t *testing.T) {
	t.Parallel()

	r, _, _, _ := newMultiRuntime(t)

	require.Equal(t, wireguard.Name, node.ServerOf(r, &node.Session{}).Name(), "no stored request")
	require.Equal(t, wireguard.Name, node.ServerOf(r, &node.Session{PeerRequest: []byte(`{"payload":{}}`)}).Name(),
		"stored request without a type")
	require.Equal(t, v2ray.Name, node.ServerOf(r, &node.Session{PeerRequest: []byte(`{"type":"v2ray","payload":{}}`)}).Name())
	require.Nil(t, node.ServerOf(r, &node.Session{PeerRequest: []byte(`{"type":"openvpn","payload":{}}`)}),
		"a protocol the node does not run")
}

func TestHandler_OpenSession_RefusesUnservedProtocol(t *testing.T) {
	t.Parallel()

	r, home, wg, v2 := newMultiRuntime(t)
	channel := seedChannel(t, r, home, home.OwnerKey, dvpn.PositionModeStream)
	req := nodeapi.OpenSessionRequest{
		Credential: nodeapi.Credential{Channel: &channel, Type: nodeapi.CredentialTypeChannel},
		Peer:       peerFor(openvpn.Name),
	}

	response, err := node.NewHandler(r).OpenSession(
		newSignedContext(t, home.OwnerAddress), nodeapi.OpenSessionRequestObject{Body: &req},
	)
	require.ErrorIs(t, err, api.ErrBadRequest)
	require.ErrorContains(t, err, "does not serve openvpn")
	require.ErrorContains(t, err, "wireguard, v2ray")
	require.Nil(t, response)
	require.Empty(t, wg.AddedPeers())
	require.Empty(t, v2.AddedPeers())

	// The same request on a served protocol goes through.
	req.Peer = peerFor(v2ray.Name)
	response, err = node.NewHandler(r).OpenSession(
		newSignedContext(t, home.OwnerAddress), nodeapi.OpenSessionRequestObject{Body: &req},
	)
	require.NoError(t, err)
	require.NotNil(t, response)
	require.Len(t, v2.AddedPeers(), 1)
}

// voucherRequestBy is voucherRequest signed by `owner` instead of the home's owner key.
func voucherRequestBy(
	t *testing.T,
	_ testutil.Home,
	owner solana.PrivateKey,
	channel solana.PublicKey,
	terms session.Terms,
	cumulative uint64,
) nodeapi.OpenSessionRequest {
	t.Helper()

	signed := voucher.Sign(owner, voucher.ChannelMessage(channel, channelOpenedUnix, cumulative))

	return nodeapi.OpenSessionRequest{
		Credential: nodeapi.Credential{Channel: &channel, Type: nodeapi.CredentialTypeChannel},
		Terms:      &terms,
		Voucher:    &nodeapi.Voucher{Cumulative: signed.CumulativeAmount, Signature: signed.Signature[:]},
	}
}

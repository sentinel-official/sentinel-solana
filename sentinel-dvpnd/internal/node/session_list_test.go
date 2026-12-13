//go:build linux

package node_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/solana-foundation/solana-go/v2"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"gorm.io/gorm"

	"github.com/sentinel-official/sentinel-dvpnd/internal/node"
	"github.com/sentinel-official/sentinel-dvpnd/internal/testutil"
	"github.com/sentinel-official/sentinel-go-sdk/v3/auth"
	daemonv1 "github.com/sentinel-official/sentinel-go-sdk/v3/daemon/v1"
	"github.com/sentinel-official/sentinel-go-sdk/v3/nodeapi"
	"github.com/sentinel-official/sentinel-go-sdk/v3/sdktest"
	"github.com/sentinel-official/sentinel-go-sdk/v3/service"
	"github.com/sentinel-official/sentinel-go-sdk/v3/session"
	"github.com/sentinel-official/sentinel-go-sdk/v3/voucher"
	"github.com/sentinel-official/sentinel-programs/clients/go/dvpn"
)

// ─── Helpers ───

// nodeClient talks to the runtime's node service over a real connection, so requests and answers pass
// through the wire format.
func nodeClient(t *testing.T, r *node.Runtime) daemonv1.NodeServiceClient {
	t.Helper()

	socket := filepath.Join(t.TempDir(), "node.sock")

	var listenConfig net.ListenConfig

	listener, err := listenConfig.Listen(t.Context(), "unix", socket)
	require.NoError(t, err)

	srv := grpc.NewServer()
	r.Register(srv)

	go func() { _ = srv.Serve(listener) }()

	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("unix:"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return daemonv1.NewNodeServiceClient(conn)
}

func fetchSession(t *testing.T, client daemonv1.NodeServiceClient, id string) *daemonv1.NodeSession {
	t.Helper()

	got, err := client.GetNodeSession(t.Context(), &daemonv1.GetNodeSessionRequest{Id: id})
	require.NoError(t, err)

	listed, err := client.ListNodeSessions(t.Context(), &daemonv1.ListNodeSessionsRequest{})
	require.NoError(t, err)

	for _, item := range listed.GetSessions() {
		if item.GetId() == id {
			require.True(t, proto.Equal(got.GetSession(), item), "the list and the single read agree")

			return item
		}
	}

	require.Fail(t, "session not listed", id)

	return nil
}

func openVoucherSession(
	t *testing.T, r *node.Runtime, home testutil.Home, basis session.Basis, price uint64,
) (*node.Session, solana.PublicKey, solana.PublicKey) {
	t.Helper()

	owner, err := solana.NewRandomPrivateKey()
	require.NoError(t, err)

	channel := seedChannel(t, r, home, owner, dvpn.PositionModeVoucher)
	terms := session.Terms{Basis: basis, Price: price}
	signed := voucher.Sign(owner, voucher.ChannelMessage(channel, channelOpenedUnix, channelEscrow))
	req := nodeapi.OpenSessionRequest{
		Credential: nodeapi.Credential{Channel: &channel, Type: nodeapi.CredentialTypeChannel},
		Terms:      &terms,
		Voucher:    &nodeapi.Voucher{Cumulative: signed.CumulativeAmount, Signature: signed.Signature[:]},
	}
	admitted, err := node.Admit(t.Context(), r, owner.PublicKey(), req)
	require.NoError(t, err)
	sess, _, err := node.OpenSession(t.Context(), r, admitted, peerRequestFixture())
	require.NoError(t, err)

	return sess, channel, owner.PublicKey()
}

// seedRows creates closed sessions, perSecond of them in each second, ids in no particular order.
func seedRows(t *testing.T, home testutil.Home, count, perSecond int, firstUnix int64) map[string]bool {
	t.Helper()

	rows := make([]node.Session, 0, count)
	want := make(map[string]bool, count)

	for i := range count {
		id := fmt.Sprintf("%04d-%04d", (i*7919)%count, i)
		unix := firstUnix + int64(i/perSecond)
		want[id] = true

		rows = append(rows, node.Session{
			Basis: 1, CreatedUnix: unix, Credential: node.CredentialChannel, ID: id, PeerID: "peer-" + id,
			Status: node.SessionStatusClosed, Subject: "channel-" + id, UpdatedUnix: unix,
		})
	}

	require.NoError(t, home.DB.WithContext(t.Context()).CreateInBatches(rows, 100).Error)

	return want
}

// readAll pages to the end. between runs after every page.
func readAll(
	t *testing.T, client daemonv1.NodeServiceClient, since int64, size uint32, between func(page int),
) ([]string, int64) {
	t.Helper()

	var (
		asOf  int64
		ids   []string
		token string
	)

	for page := 0; ; page++ {
		require.Less(t, page, 10_000, "paging never ended")

		got, err := client.ListNodeSessions(t.Context(), &daemonv1.ListNodeSessionsRequest{
			PageSize: size, PageToken: token, UpdatedSince: since,
		})
		require.NoError(t, err)
		require.NotZero(t, got.GetAsOf())

		if page == 0 {
			asOf = got.GetAsOf()
		}

		require.Equal(t, asOf, got.GetAsOf(), "every page of one read carries the same as_of")

		for _, item := range got.GetSessions() {
			ids = append(ids, item.GetId())
		}

		token = got.GetNextPageToken()
		if token == "" {
			return ids, asOf
		}

		if between != nil {
			between(page)
		}
	}
}

func requireSameIDs(t *testing.T, want map[string]bool, got []string) {
	t.Helper()

	seen := make(map[string]bool, len(got))
	for _, id := range got {
		require.False(t, seen[id], "repeated %s", id)
		seen[id] = true
	}

	require.Equal(t, want, seen)
}

// ─── What a session reports ───

func TestNodeService_Session_PerGB(t *testing.T) {
	t.Parallel()

	r, home, _ := newRuntime(t)
	_, chainNode := node.ChainState(r)
	sess, channel, owner := openVoucherSession(t, r, home, session.BasisPerGB, chainNode.ChannelPricePerGB)

	got := fetchSession(t, nodeClient(t, r), sess.ID)
	require.Equal(t, node.CredentialChannel, got.GetCredential())
	require.EqualValues(t, 1, got.GetBasis())
	require.Equal(t, chainNode.ChannelPricePerGB, got.GetPrice())
	require.NotZero(t, got.GetPrice())
	require.Equal(t, "wireguard", got.GetProtocol())
	require.Equal(t, channel.String(), got.GetSubject())
	require.Equal(t, owner.String(), got.GetUser())
	require.Empty(t, got.GetCloseReason())
	require.Empty(t, got.GetProvider()+got.GetLease()+got.GetSubscription())
}

func TestNodeService_Session_PerHour(t *testing.T) {
	t.Parallel()

	r, home, _ := newRuntime(t)
	_, chainNode := node.ChainState(r)
	sess, _, owner := openVoucherSession(
		t, r, home, session.BasisPerHour, chainNode.ChannelPricePerHour,
	)

	got := fetchSession(t, nodeClient(t, r), sess.ID)
	require.Equal(t, node.CredentialChannel, got.GetCredential())
	require.EqualValues(t, 2, got.GetBasis())
	require.Equal(t, chainNode.ChannelPricePerHour, got.GetPrice())
	require.Equal(t, "wireguard", got.GetProtocol())
	require.Equal(t, owner.String(), got.GetUser())
}

func TestNodeService_Session_StreamChannel(t *testing.T) {
	t.Parallel()

	r, home, _ := newRuntime(t)
	_, chainNode := node.ChainState(r)
	channel := seedChannel(t, r, home, home.OwnerKey, dvpn.PositionModeStream)
	admitted, err := node.Admit(t.Context(), r, home.OwnerAddress, nodeapi.OpenSessionRequest{
		Credential: nodeapi.Credential{Channel: &channel, Type: nodeapi.CredentialTypeChannel},
	})
	require.NoError(t, err)
	sess, _, err := node.OpenSession(t.Context(), r, admitted, peerRequestFixture())
	require.NoError(t, err)

	got := fetchSession(t, nodeClient(t, r), sess.ID)
	require.Equal(t, node.CredentialChannel, got.GetCredential())
	require.EqualValues(t, 2, got.GetBasis())
	require.Equal(t, chainNode.ChannelPricePerHour, got.GetPrice())
	require.Equal(t, home.OwnerAddress.String(), got.GetUser())
}

func TestNodeService_Session_Ticket(t *testing.T) {
	t.Parallel()

	r, home, _ := newRuntime(t)
	_, chainNode := node.ChainState(r)
	chainNode.LeasePricePerHour = 0
	node.SetChainNode(r, chainNode)

	provider, lease, subscription := solana.PublicKey{81}, solana.PublicKey{82}, solana.PublicKey{83}
	home.RPC.SetAccount(provider, sdktest.Account{
		Data:  sdktest.EncodeAccount(dvpn.ProviderAccountDiscriminator, dvpn.Provider{Owner: home.OwnerAddress}),
		Owner: home.ProgramClient.ProgramID,
	})
	home.RPC.SetAccount(lease, sdktest.Account{
		Data: sdktest.EncodeAccount(dvpn.LeaseAccountDiscriminator, dvpn.Lease{
			Node: home.NodeAddress, NodeOpenedAt: chainNode.OpenedAt, OpenedAt: time.Now().Unix() - 3600,
			Owner: home.OwnerAddress, Provider: provider, Status: dvpn.PositionStatusOpen,
		}),
		Owner: home.ProgramClient.ProgramID,
	})

	encoded := auth.SignTicket(home.OwnerKey, auth.Ticket{
		DataCapBytes: 1 << 30, ExpiresUnix: time.Now().Unix() + 3600, Node: home.NodeAddress,
		Provider: provider, Subscription: subscription, User: home.OwnerAddress, Version: auth.TicketVersion,
	}).Encode()
	req := nodeapi.OpenSessionRequest{
		Credential: nodeapi.Credential{Ticket: &encoded, Type: nodeapi.CredentialTypeTicket},
	}
	client := nodeClient(t, r)

	// The ticket is used twice: its row names only the second session, both must report it.
	var ids []string

	for range 2 {
		admitted, err := node.Admit(t.Context(), r, home.OwnerAddress, req)
		require.NoError(t, err)
		sess, _, err := node.OpenSession(t.Context(), r, admitted, peerRequestFixture())
		require.NoError(t, err)

		ids = append(ids, sess.ID)

		require.NoError(t, node.CloseSession(t.Context(), r, sess, nodeapi.ReasonOperator))
	}

	for _, id := range ids {
		got := fetchSession(t, client, id)
		require.Equal(t, node.CredentialTicket, got.GetCredential())
		require.Equal(t, provider.String(), got.GetProvider())
		require.Equal(t, lease.String(), got.GetLease())
		require.Equal(t, subscription.String(), got.GetSubscription())
		require.Equal(t, home.OwnerAddress.String(), got.GetUser())
		require.EqualValues(t, 1, got.GetBasis(), "as stored: only the credential tells a ticket from per GB")
		require.Zero(t, got.GetPrice())
	}
}

func TestNodeService_Session_Closed(t *testing.T) {
	t.Parallel()

	r, home, wg := newRuntime(t)
	_, chainNode := node.ChainState(r)
	sess, _, owner := openVoucherSession(t, r, home, session.BasisPerGB, chainNode.ChannelPricePerGB)
	wg.SetStats("a", service.PeerStats{RxBytes: 4_000, TxBytes: 9_000})
	require.NoError(t, node.CloseSession(t.Context(), r, sess, nodeapi.ReasonOperator))

	got := fetchSession(t, nodeClient(t, r), sess.ID)
	require.Equal(t, node.SessionStatusClosed, got.GetStatus())
	require.Equal(t, nodeapi.ReasonOperator, got.GetCloseReason())
	require.EqualValues(t, 1, got.GetBasis())
	require.Equal(t, "wireguard", got.GetProtocol())
	require.Equal(t, owner.String(), got.GetUser())
}

func TestNodeService_Session_UnknownStaysEmpty(t *testing.T) {
	t.Parallel()

	r, home, _ := newRuntime(t)
	client := nodeClient(t, r)

	channel := seedSession(t, home, "no-position", "peer-1")
	ticket := seedSession(t, home, "no-ticket", "peer-2")
	require.NoError(t, home.DB.WithContext(t.Context()).Model(ticket).
		Update("credential", node.CredentialTicket).Error)

	for _, id := range []string{channel.ID, ticket.ID} {
		got := fetchSession(t, client, id)
		require.Empty(t, got.GetUser()+got.GetProvider()+got.GetLease()+got.GetSubscription()+got.GetProtocol())
	}
}

// ─── Listing ───

func TestNodeService_ListSessions_EmptyRequestUnchanged(t *testing.T) {
	t.Parallel()

	r, home, _ := newRuntime(t)
	client := nodeClient(t, r)

	empty, err := client.ListNodeSessions(t.Context(), &daemonv1.ListNodeSessionsRequest{})
	require.NoError(t, err)
	require.True(t, proto.Equal(&daemonv1.ListNodeSessionsResponse{}, empty))

	seedRows(t, home, 620, 3, 1_700_000_000)

	got, err := client.ListNodeSessions(t.Context(), &daemonv1.ListNodeSessionsRequest{})
	require.NoError(t, err)
	require.Empty(t, got.GetNextPageToken())
	require.Zero(t, got.GetAsOf())

	// The query of the daemons before paging, word for word.
	var want []node.Session
	require.NoError(t, home.DB.WithContext(t.Context()).Order("created_unix desc").Limit(500).Find(&want).Error)
	require.Len(t, got.GetSessions(), 500)

	for i := range want {
		require.Equal(t, want[i].ID, got.GetSessions()[i].GetId())
	}
}

func TestNodeService_ListSessions_PagesPast500(t *testing.T) {
	t.Parallel()

	r, home, _ := newRuntime(t)
	client := nodeClient(t, r)

	// 40 rows share each second, so page ends fall inside a second.
	want := seedRows(t, home, 1_234, 40, 1_700_000_000)

	for _, size := range []uint32{7, 500, 1_000, 5_000} {
		ids, _ := readAll(t, client, 0, size, nil)
		requireSameIDs(t, want, ids)
	}

	first, err := client.ListNodeSessions(t.Context(), &daemonv1.ListNodeSessionsRequest{PageSize: 5_000})
	require.NoError(t, err)
	require.Len(t, first.GetSessions(), 1_000, "capped")

	first, err = client.ListNodeSessions(t.Context(), &daemonv1.ListNodeSessionsRequest{UpdatedSince: 1})
	require.NoError(t, err)
	require.Len(t, first.GetSessions(), 500, "default size")
	require.NotEmpty(t, first.GetNextPageToken())
}

// The page size may differ from page to page: the token marks a row, not a page number.
func TestNodeService_ListSessions_PageSizeMayChange(t *testing.T) {
	t.Parallel()

	r, home, _ := newRuntime(t)
	client := nodeClient(t, r)
	want := seedRows(t, home, 1_200, 40, 1_700_000_000)

	var (
		ids   []string
		token string
	)

	for page := 0; ; page++ {
		got, err := client.ListNodeSessions(t.Context(), &daemonv1.ListNodeSessionsRequest{
			PageSize: []uint32{1, 333, 17, 1_000}[page%4], PageToken: token,
		})
		require.NoError(t, err)

		for _, item := range got.GetSessions() {
			ids = append(ids, item.GetId())
		}

		token = got.GetNextPageToken()
		if token == "" {
			break
		}
	}

	requireSameIDs(t, want, ids)
}

func TestNodeService_ListSessions_ExactPageHasNoNext(t *testing.T) {
	t.Parallel()

	r, home, _ := newRuntime(t)
	client := nodeClient(t, r)
	want := seedRows(t, home, 10, 10, 1_700_000_000)

	got, err := client.ListNodeSessions(t.Context(), &daemonv1.ListNodeSessionsRequest{PageSize: 10})
	require.NoError(t, err)
	require.Len(t, got.GetSessions(), 10)
	require.Empty(t, got.GetNextPageToken())

	ids, _ := readAll(t, client, 0, 1, nil)
	requireSameIDs(t, want, ids)
}

// Rows are updated, closed and added after every page. Nothing that existed when the read began may be
// skipped or repeated, and the next read must deliver all that changed meanwhile.
func TestNodeService_ListSessions_ChangesWhilePaging(t *testing.T) {
	t.Parallel()

	r, home, _ := newRuntime(t)
	client := nodeClient(t, r)
	want := seedRows(t, home, 600, 25, 1_700_000_000)

	ids := make([]string, 0, len(want))
	for id := range want {
		ids = append(ids, id)
	}

	changed := map[string]bool{}
	between := func(page int) {
		now := time.Now().Unix()

		for i := range 5 {
			id := ids[(page*5+i)%len(ids)]
			changed[id] = true

			require.NoError(t, home.DB.WithContext(t.Context()).Model(&node.Session{}).
				Where("id = ?", id).Updates(map[string]any{"rx_bytes": page, "updated_unix": now}).Error)
		}

		added := seedSession(t, home, fmt.Sprintf("new-%d", page), fmt.Sprintf("new-peer-%d", page))
		changed[added.ID] = true
	}

	got, asOf := readAll(t, client, 0, 50, between)
	requireSameIDs(t, want, got)

	next, _ := readAll(t, client, asOf, 50, nil)
	requireSameIDs(t, changed, next)
}

func TestNodeService_ListSessions_UpdatedSinceKeepsIdleSessions(t *testing.T) {
	t.Parallel()

	r, home, wg := newRuntime(t)
	client := nodeClient(t, r)
	_, chainNode := node.ChainState(r)
	idle, _, _ := openVoucherSession(t, r, home, session.BasisPerGB, chainNode.ChannelPricePerGB)

	old := time.Now().Unix() - 60
	require.NoError(t, home.DB.WithContext(t.Context()).Model(&node.Session{}).Where("id = ?", idle.ID).
		Updates(map[string]any{"created_unix": old, "updated_unix": old}).Error)

	wg.SetStats(service.PeerID("a"), service.PeerStats{})
	require.NoError(t, node.SyncUsage(t.Context(), r))

	// The trap: a sync leaves an idle per-GB session untouched, so its updated_at says it is old.
	stored := fetchSession(t, client, idle.ID)
	require.Equal(t, node.SessionStatusActive, stored.GetStatus())
	require.Equal(t, old, stored.GetUpdatedAt())
	require.Zero(t, stored.GetUsage().GetSeconds())

	since := time.Now().Unix() - 10
	for id, row := range map[string]struct {
		status  string
		updated int64
	}{
		"closing-old":  {node.SessionStatusClosing, since - 100},
		"closed-old":   {node.SessionStatusClosed, since - 1},
		"closed-edge":  {node.SessionStatusClosed, since},
		"closed-after": {node.SessionStatusClosed, since + 1},
	} {
		require.NoError(t, home.DB.WithContext(t.Context()).Create(&node.Session{
			CreatedUnix: since - 1000, ID: id, PeerID: "peer-" + id, Status: row.status, Subject: id,
			UpdatedUnix: row.updated,
		}).Error)
	}

	for _, size := range []uint32{0, 1} {
		ids, _ := readAll(t, client, since, size, nil)
		requireSameIDs(t, map[string]bool{
			idle.ID: true, "closing-old": true, "closed-edge": true, "closed-after": true,
		}, ids)
	}
}

// slowRemove is a server whose peers take a while to remove.
type slowRemove struct {
	service.Server

	removing chan struct{}
	release  chan struct{}
}

func (s slowRemove) RemovePeer(ctx context.Context, id service.PeerID) error {
	close(s.removing)
	<-s.release

	return s.Server.RemovePeer(ctx, id)
}

// A read made while the peer is being removed sees the session closing. The close that follows must be
// stamped when it is written, or the next read would leave it out. closeSession passes the time the close
// began; the store's autoUpdateTime replaces it on save, and this test holds it to that.
func TestNodeService_ListSessions_SlowCloseIsNotMissed(t *testing.T) {
	t.Parallel()

	r, home, state := newRuntime(t)
	slow := slowRemove{
		Server: sdktest.NewFakeServer(state), removing: make(chan struct{}), release: make(chan struct{}),
	}
	node.SetService(r, slow)

	_, chainNode := node.ChainState(r)
	sess, _, _ := openVoucherSession(t, r, home, session.BasisPerGB, chainNode.ChannelPricePerGB)

	closed := make(chan error, 1)
	go func() {
		closed <- node.CloseSession(context.WithoutCancel(t.Context()), r, sess, nodeapi.ReasonOperator)
	}()

	<-slow.removing

	var settled node.Session
	require.NoError(t, home.DB.WithContext(t.Context()).First(&settled, "id = ?", sess.ID).Error)
	require.Equal(t, node.SessionStatusClosing, settled.Status)

	time.Sleep(1100 * time.Millisecond)
	close(slow.release)
	require.NoError(t, <-closed)

	var row node.Session
	require.NoError(t, home.DB.WithContext(t.Context()).First(&row, "id = ?", sess.ID).Error)
	require.Equal(t, node.SessionStatusClosed, row.Status)
	require.Greater(t, row.UpdatedUnix, settled.UpdatedUnix)
	require.Equal(t, settled.Seconds, row.Seconds, "the paid time stays as settled")
}

func TestNodeService_ListSessions_RejectsBadRequests(t *testing.T) {
	t.Parallel()

	r, home, _ := newRuntime(t)
	client := nodeClient(t, r)
	seedRows(t, home, 5, 5, 1_700_000_000)

	first, err := client.ListNodeSessions(
		t.Context(), &daemonv1.ListNodeSessionsRequest{PageSize: 2, UpdatedSince: 1_000},
	)
	require.NoError(t, err)

	token := first.GetNextPageToken()
	require.NotEmpty(t, token)

	for name, req := range map[string]*daemonv1.ListNodeSessionsRequest{
		"negative time": {UpdatedSince: -1},
		"not base64":    {PageToken: "%%%"},
		"not json":      {PageToken: base64.RawURLEncoding.EncodeToString([]byte("nope"))},
		"no session":    {PageToken: base64.RawURLEncoding.EncodeToString([]byte("{}"))},
		"other time":    {PageToken: token, UpdatedSince: 2_000},
	} {
		_, err := client.ListNodeSessions(t.Context(), req)
		require.Equal(t, codes.InvalidArgument, status.Code(err), name)
	}

	_, err = client.ListNodeSessions(t.Context(), &daemonv1.ListNodeSessionsRequest{PageToken: token[:len(token)-3]})
	require.Equal(t, codes.InvalidArgument, status.Code(err), "cut off")

	// The token alone is enough: it carries updated_since.
	second, err := client.ListNodeSessions(t.Context(), &daemonv1.ListNodeSessionsRequest{PageToken: token})
	require.NoError(t, err)
	require.Len(t, second.GetSessions(), 3)
}

// Tickets and channels are loaded once for each list, not once for each session.
func TestNodeService_ListSessions_QueryCount(t *testing.T) {
	t.Parallel()

	r, home, _ := newRuntime(t)
	client := nodeClient(t, r)
	seedRows(t, home, 300, 10, 1_700_000_000)
	require.NoError(t, home.DB.WithContext(t.Context()).Model(&node.Session{}).
		Where("id LIKE ?", "%1").Update("credential", node.CredentialTicket).Error)

	queries := make(chan struct{}, 1_000)
	require.NoError(t, home.DB.Callback().Query().After("gorm:query").
		Register("test:count", func(*gorm.DB) { queries <- struct{}{} }))

	for _, req := range []*daemonv1.ListNodeSessionsRequest{{}, {PageSize: 300}} {
		_, err := client.ListNodeSessions(t.Context(), req)
		require.NoError(t, err)
		require.Len(t, queries, 3)

		for range 3 {
			<-queries
		}
	}
}

// An older client sends an empty request and must be able to read the answer: the fields it knows keep
// their numbers, and the rest are unknown to it.
func TestNodeService_ListSessions_OldFieldNumbers(t *testing.T) {
	t.Parallel()

	fields := (&daemonv1.NodeSession{}).ProtoReflect().Descriptor().Fields()
	for number, name := range map[int]string{
		1: "id", 2: "credential", 3: "subject", 4: "peer_id", 5: "usage", 6: "status", 7: "created_at",
		8: "updated_at", 9: "basis", 10: "price", 11: "protocol", 12: "close_reason", 13: "provider",
		14: "lease", 15: "subscription", 16: "user",
	} {
		require.EqualValues(t, number, fields.ByName(protoreflect.Name(name)).Number(), name)
	}
}

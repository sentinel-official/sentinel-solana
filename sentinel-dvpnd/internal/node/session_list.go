//go:build linux

package node

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	daemonv1 "github.com/sentinel-official/sentinel-go-sdk/v3/daemon/v1"
)

const (
	listSessionsLimit    = 500
	listSessionsMaxLimit = 1000
	// listSessionsOverlap is how far as_of lies behind the clock. A row's updated_unix is taken just
	// before the row is written, so a read in between would otherwise miss the change for good.
	listSessionsOverlap = 30 * time.Second
)

// sessionCursor is the page token: the last row returned, and the bounds every page of one read
// shares. Rows are ordered by creation time and id, which never change, so a session that is
// updated or closed while a caller pages is neither skipped nor repeated.
type sessionCursor struct {
	AsOf         int64  `json:"a"`
	CreatedUnix  int64  `json:"c"`
	ID           string `json:"i"`
	UpdatedSince int64  `json:"u"`
}

func parseSessionCursor(token string) (sessionCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return sessionCursor{}, fmt.Errorf("%w: decoding page token: %w", daemonv1.ErrInvalidArgument, err)
	}

	var cursor sessionCursor
	if err := json.Unmarshal(raw, &cursor); err != nil {
		return sessionCursor{}, fmt.Errorf("%w: parsing page token: %w", daemonv1.ErrInvalidArgument, err)
	}

	if cursor.ID == "" {
		return sessionCursor{}, fmt.Errorf("%w: page token names no session", daemonv1.ErrInvalidArgument)
	}

	return cursor, nil
}

func (c sessionCursor) token() (string, error) {
	raw, err := json.Marshal(c)
	if err != nil {
		return "", fmt.Errorf("marshaling page token: %w", err)
	}

	return base64.RawURLEncoding.EncodeToString(raw), nil
}

func (r *Runtime) listSessions(
	ctx context.Context,
	req *daemonv1.ListNodeSessionsRequest,
) (*daemonv1.ListNodeSessionsResponse, error) {
	if req.GetUpdatedSince() == 0 && req.GetPageSize() == 0 && req.GetPageToken() == "" {
		return r.listNewestSessions(ctx)
	}

	if req.GetUpdatedSince() < 0 {
		return nil, fmt.Errorf("%w: updated_since is negative", daemonv1.ErrInvalidArgument)
	}

	cursor := sessionCursor{
		AsOf:         time.Now().Add(-listSessionsOverlap).Unix(),
		UpdatedSince: req.GetUpdatedSince(),
	}
	query := r.db.WithContext(ctx)

	if req.GetPageToken() != "" {
		var err error

		cursor, err = parseSessionCursor(req.GetPageToken())
		if err != nil {
			return nil, err
		}

		if req.GetUpdatedSince() != 0 && req.GetUpdatedSince() != cursor.UpdatedSince {
			return nil, fmt.Errorf("%w: updated_since differs from the page token's", daemonv1.ErrInvalidArgument)
		}

		query = query.Where("(created_unix, id) < (?, ?)", cursor.CreatedUnix, cursor.ID)
	}

	// Sessions that are not closed are always returned: syncUsage writes an active one only when its
	// traffic moves (or it is paid per hour), so updated_unix says nothing about whether it is in use.
	if cursor.UpdatedSince > 0 {
		query = query.Where("(status <> ? OR updated_unix >= ?)", SessionStatusClosed, cursor.UpdatedSince)
	}

	limit := listSessionsLimit
	if req.GetPageSize() > 0 {
		limit = int(min(req.GetPageSize(), listSessionsMaxLimit))
	}

	var sessions []Session
	if err := query.Order("created_unix desc, id desc").Limit(limit + 1).Find(&sessions).Error; err != nil {
		return nil, fmt.Errorf("loading sessions: %w", err)
	}

	response := &daemonv1.ListNodeSessionsResponse{AsOf: cursor.AsOf}

	if len(sessions) > limit {
		sessions = sessions[:limit]
		last := sessions[limit-1]
		cursor.CreatedUnix, cursor.ID = last.CreatedUnix, last.ID

		token, err := cursor.token()
		if err != nil {
			return nil, err
		}

		response.NextPageToken = token
	}

	listed, err := r.toProtoSessions(ctx, sessions)
	if err != nil {
		return nil, err
	}

	response.Sessions = listed

	return response, nil
}

// listNewestSessions answers an empty request, as daemons without paging do.
func (r *Runtime) listNewestSessions(ctx context.Context) (*daemonv1.ListNodeSessionsResponse, error) {
	var sessions []Session
	if err := r.db.WithContext(ctx).
		Order("created_unix desc").Limit(listSessionsLimit).Find(&sessions).Error; err != nil {
		return nil, fmt.Errorf("loading sessions: %w", err)
	}

	listed, err := r.toProtoSessions(ctx, sessions)
	if err != nil {
		return nil, err
	}

	return &daemonv1.ListNodeSessionsResponse{Sessions: listed}, nil
}

// channelOwners maps each channel address to the owner on its position, in one query.
func (r *Runtime) channelOwners(ctx context.Context, addresses []string) (map[string]string, error) {
	owners := make(map[string]string, len(addresses))
	if len(addresses) == 0 {
		return owners, nil
	}

	var rows []Position
	if err := r.db.WithContext(ctx).Select("address", "owner").
		Where("address IN ?", addresses).Find(&rows).Error; err != nil {
		return nil, fmt.Errorf("loading session channels: %w", err)
	}

	for i := range rows {
		owners[rows[i].Address] = rows[i].Owner
	}

	return owners, nil
}

// ticketsByHash loads the tickets in one query. A session names its ticket by its subject; the
// ticket's own session column holds only the latest session opened with it.
func (r *Runtime) ticketsByHash(ctx context.Context, hashes []string) (map[string]Ticket, error) {
	tickets := make(map[string]Ticket, len(hashes))
	if len(hashes) == 0 {
		return tickets, nil
	}

	var rows []Ticket
	if err := r.db.WithContext(ctx).Where("hash IN ?", hashes).Find(&rows).Error; err != nil {
		return nil, fmt.Errorf("loading session tickets: %w", err)
	}

	for _, row := range rows {
		tickets[row.Hash] = row
	}

	return tickets, nil
}

func (r *Runtime) toProtoSessions(ctx context.Context, sessions []Session) ([]*daemonv1.NodeSession, error) {
	var channels, hashes []string

	for i := range sessions {
		if sessions[i].Credential == CredentialTicket {
			hashes = append(hashes, sessions[i].Subject)
		} else {
			channels = append(channels, sessions[i].Subject)
		}
	}

	owners, err := r.channelOwners(ctx, channels)
	if err != nil {
		return nil, err
	}

	tickets, err := r.ticketsByHash(ctx, hashes)
	if err != nil {
		return nil, err
	}

	out := make([]*daemonv1.NodeSession, 0, len(sessions))

	for i := range sessions {
		sess := &sessions[i]
		converted := toProtoSession(sess)

		if sess.Credential == CredentialTicket {
			ticket := tickets[sess.Subject]
			converted.Lease = ticket.Lease
			converted.Provider = ticket.Provider
			converted.Subscription = ticket.Subscription
			converted.User = ticket.User
		} else {
			converted.User = owners[sess.Subject]
		}

		out = append(out, converted)
	}

	return out, nil
}

func toProtoSession(sess *Session) *daemonv1.NodeSession {
	return &daemonv1.NodeSession{
		Basis:       uint32(sess.Basis),
		CloseReason: sess.CloseReason,
		CreatedAt:   sess.CreatedUnix,
		Credential:  sess.Credential,
		Id:          sess.ID,
		PeerId:      sess.PeerID,
		Price:       sess.Price,
		Protocol:    string(sess.protocol()),
		Status:      sess.Status,
		Subject:     sess.Subject,
		UpdatedAt:   sess.UpdatedUnix,
		Usage: &daemonv1.Usage{
			RxBytes: sess.RxBytes,
			Seconds: sess.Seconds,
			TxBytes: sess.TxBytes,
		},
	}
}

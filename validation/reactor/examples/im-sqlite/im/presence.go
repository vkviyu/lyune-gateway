package im

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func (s *Store) ApplyPresence(ctx context.Context, event protocol.SessionLifecycle, online bool, lease time.Duration) error {
	if event.Sequence == 0 {
		return errors.New("presence sequence must be greater than zero")
	}
	if lease <= 0 {
		return errors.New("presence lease must be greater than zero")
	}
	var authenticatedUser int64
	err := s.db.QueryRowContext(ctx,
		`SELECT user_id FROM sessions WHERE conn_token = ? AND realm = ? AND user_id = ? LIMIT 1`,
		event.ConnToken[:], int64(event.Realm), int64(event.DestID),
	).Scan(&authenticatedUser)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrInvalidSession
	}
	if err != nil {
		return err
	}
	leaseExpiresAt := int64(0)
	if online {
		leaseExpiresAt = time.Now().Add(lease).Unix()
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO presence_sessions(conn_token, user_id, realm, connected_at, occurred_at, sequence, lease_expires_at, online, reason)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(conn_token) DO UPDATE SET
			user_id = excluded.user_id,
			realm = excluded.realm,
			connected_at = excluded.connected_at,
			occurred_at = excluded.occurred_at,
			sequence = excluded.sequence,
			lease_expires_at = excluded.lease_expires_at,
			online = excluded.online,
			reason = excluded.reason
		WHERE excluded.sequence > presence_sessions.sequence`,
		event.ConnToken[:], authenticatedUser, int64(event.Realm), event.ConnectedAt,
		event.OccurredAt, int64(event.Sequence), leaseExpiresAt, online, int64(event.Reason),
	)
	if err != nil {
		return fmt.Errorf("apply presence: %w", err)
	}
	return nil
}

func (s *Store) GroupPresence(ctx context.Context, requester User, groupID uint64) ([]Presence, error) {
	if err := requireMember(ctx, s.db, requester.ID, groupID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT u.id, u.username, COUNT(p.conn_token)
		FROM group_members gm
		JOIN users u ON u.id = gm.user_id
		LEFT JOIN presence_sessions p ON p.user_id = u.id AND p.online = 1 AND p.lease_expires_at > ?
		WHERE gm.group_id = ?
		GROUP BY u.id, u.username
		ORDER BY u.id`, time.Now().Unix(), int64(groupID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := make([]Presence, 0)
	for rows.Next() {
		var value Presence
		var userID int64
		if err := rows.Scan(&userID, &value.User.Username, &value.OnlineSessions); err != nil {
			return nil, err
		}
		value.User.ID = uint64(userID)
		value.Online = value.OnlineSessions > 0
		values = append(values, value)
	}
	return values, rows.Err()
}

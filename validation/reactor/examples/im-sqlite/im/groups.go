package im

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

func (s *Store) CreateGroup(ctx context.Context, owner User, name, inviteCode string) (Group, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Group{}, err
	}
	defer tx.Rollback()
	now := time.Now().Unix()
	result, err := tx.ExecContext(ctx,
		`INSERT INTO chat_groups(name, invite_code, owner_user_id, created_at) VALUES(?, ?, ?, ?)`,
		name, inviteCode, int64(owner.ID), now,
	)
	if err != nil {
		return Group{}, err
	}
	id, err := result.LastInsertId()
	if err != nil {
		return Group{}, err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO group_members(group_id, user_id, joined_at) VALUES(?, ?, ?)`, id, int64(owner.ID), now,
	); err != nil {
		return Group{}, err
	}
	if err := tx.Commit(); err != nil {
		return Group{}, err
	}
	return Group{ID: uint64(id), Name: name, InviteCode: inviteCode, OwnerID: owner.ID, JoinedAt: unixString(now)}, nil
}

func (s *Store) JoinGroup(ctx context.Context, user User, inviteCode string) (Group, error) {
	var group Group
	var id, ownerID int64
	err := s.db.QueryRowContext(ctx,
		`SELECT id, name, invite_code, owner_user_id FROM chat_groups WHERE invite_code = ?`, inviteCode,
	).Scan(&id, &group.Name, &group.InviteCode, &ownerID)
	if errors.Is(err, sql.ErrNoRows) {
		return Group{}, ErrGroupNotFound
	}
	if err != nil {
		return Group{}, err
	}
	now := time.Now().Unix()
	if _, err := s.db.ExecContext(ctx,
		`INSERT INTO group_members(group_id, user_id, joined_at) VALUES(?, ?, ?)
		 ON CONFLICT(group_id, user_id) DO NOTHING`, id, int64(user.ID), now,
	); err != nil {
		return Group{}, err
	}
	group.ID = uint64(id)
	group.OwnerID = uint64(ownerID)
	group.JoinedAt = unixString(now)
	return group, nil
}

func (s *Store) ListGroups(ctx context.Context, user User) ([]Group, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT g.id, g.name, g.invite_code, g.owner_user_id, m.joined_at
		FROM group_members m JOIN chat_groups g ON g.id = m.group_id
		WHERE m.user_id = ? ORDER BY g.id`, int64(user.ID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	groups := make([]Group, 0)
	for rows.Next() {
		var group Group
		var id, ownerID, joinedAt int64
		if err := rows.Scan(&id, &group.Name, &group.InviteCode, &ownerID, &joinedAt); err != nil {
			return nil, err
		}
		group.ID, group.OwnerID, group.JoinedAt = uint64(id), uint64(ownerID), unixString(joinedAt)
		groups = append(groups, group)
	}
	return groups, rows.Err()
}

func (s *Store) GroupTargets(ctx context.Context, sender User, groupID uint64) ([]uint64, error) {
	if err := requireMember(ctx, s.db, sender.ID, groupID); err != nil {
		return nil, err
	}

	return listMemberIDs(ctx, s.db, groupID)
}

// Queries operate on either a database or the transaction saving a message.
// Passing the existing transaction keeps membership and recipient lookup in
// the same snapshot as the insert.
type membershipReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func listMemberIDs(ctx context.Context, db membershipReader, groupID uint64) ([]uint64, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT user_id FROM group_members WHERE group_id = ? ORDER BY user_id`, int64(groupID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := make([]uint64, 0)
	for rows.Next() {
		var value int64
		if err := rows.Scan(&value); err != nil {
			return nil, err
		}
		values = append(values, uint64(value))
	}
	return values, rows.Err()
}

func requireMember(ctx context.Context, db membershipReader, userID, groupID uint64) error {
	var member int
	err := db.QueryRowContext(ctx,
		`SELECT 1 FROM group_members WHERE group_id = ? AND user_id = ?`, int64(groupID), int64(userID),
	).Scan(&member)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotMember
	}
	return err
}

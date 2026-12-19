package im

import (
	"context"
	"fmt"
	"time"
)

func (s *Store) History(ctx context.Context, user User, groupID uint64, limit int) ([]Message, error) {
	if err := requireMember(ctx, s.db, user.ID, groupID); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT m.id, m.group_id, m.body, m.created_at, u.id, u.username
		FROM messages m JOIN users u ON u.id = m.sender_user_id
		WHERE m.group_id = ? ORDER BY m.id DESC LIMIT ?`, int64(groupID), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	messages := make([]Message, 0)
	for rows.Next() {
		var message Message
		var id, storedGroupID, senderID, createdAt int64
		if err := rows.Scan(&id, &storedGroupID, &message.Text, &createdAt, &senderID, &message.Sender.Username); err != nil {
			return nil, err
		}
		message.ID, message.GroupID, message.Sender.ID = uint64(id), uint64(storedGroupID), uint64(senderID)
		message.CreatedAt = unixString(createdAt)
		messages = append(messages, message)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for left, right := 0, len(messages)-1; left < right; left, right = left+1, right-1 {
		messages[left], messages[right] = messages[right], messages[left]
	}
	return messages, nil
}

func (s *Store) SaveMessage(ctx context.Context, sender User, groupID uint64, text string) (Message, []uint64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Message{}, nil, err
	}
	defer tx.Rollback()

	if err := requireMember(ctx, tx, sender.ID, groupID); err != nil {
		return Message{}, nil, err
	}
	now := time.Now().Unix()
	result, err := tx.ExecContext(ctx,
		`INSERT INTO messages(group_id, sender_user_id, body, created_at) VALUES(?, ?, ?, ?)`,
		int64(groupID), int64(sender.ID), text, now,
	)
	if err != nil {
		return Message{}, nil, err
	}
	id, err := result.LastInsertId()
	if err != nil {
		return Message{}, nil, err
	}

	targets, err := listMemberIDs(ctx, tx, groupID)
	if err != nil {
		return Message{}, nil, fmt.Errorf("read group members: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return Message{}, nil, err
	}
	return Message{
		ID: uint64(id), GroupID: groupID, Sender: sender, Text: text, CreatedAt: unixString(now),
	}, targets, nil
}

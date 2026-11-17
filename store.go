package main

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// MessageStore is the local cache of chats and messages. WhatsApp's servers do
// not keep history (it's end-to-end encrypted), so everything the phone sends
// us during history sync has to be kept here to be readable later.
type MessageStore struct {
	db *sql.DB
}

const schemaV1 = `
CREATE TABLE IF NOT EXISTS chats (
	jid        TEXT PRIMARY KEY,
	name       TEXT NOT NULL DEFAULT '',
	is_group   INTEGER NOT NULL DEFAULT 0,
	last_ts    INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS messages (
	chat_jid     TEXT NOT NULL,
	id           TEXT NOT NULL,
	raw_chat_jid TEXT NOT NULL,
	sender_jid   TEXT NOT NULL DEFAULT '',
	sender_name  TEXT NOT NULL DEFAULT '',
	is_from_me   INTEGER NOT NULL DEFAULT 0,
	ts           INTEGER NOT NULL,
	text         TEXT NOT NULL DEFAULT '',
	media_type   TEXT NOT NULL DEFAULT '',
	edited       INTEGER NOT NULL DEFAULT 0,
	deleted      INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (chat_jid, id)
);
CREATE INDEX IF NOT EXISTS messages_chat_ts ON messages (chat_jid, ts);
CREATE INDEX IF NOT EXISTS messages_ts ON messages (ts);
CREATE TABLE IF NOT EXISTS push_names (
	jid  TEXT PRIMARY KEY,
	name TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (
	key   TEXT PRIMARY KEY,
	value TEXT NOT NULL
);
`

// v2: keep the original message (needed for attachments), reply context,
// mentions and poll votes.
var migrationsV2 = []string{
	`ALTER TABLE messages ADD COLUMN raw BLOB`,
	`ALTER TABLE messages ADD COLUMN reply_to_id TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE messages ADD COLUMN reply_to_sender TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE messages ADD COLUMN quoted_text TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE messages ADD COLUMN mentions TEXT NOT NULL DEFAULT ''`,
	`CREATE INDEX IF NOT EXISTS messages_id ON messages (id)`,
	`CREATE TABLE IF NOT EXISTS poll_votes (
		chat_jid  TEXT NOT NULL,
		poll_id   TEXT NOT NULL,
		voter_jid TEXT NOT NULL,
		options   TEXT NOT NULL DEFAULT '',
		ts        INTEGER NOT NULL DEFAULT 0,
		PRIMARY KEY (chat_jid, poll_id, voter_jid)
	)`,
}

func OpenMessageStore(path string) (*MessageStore, error) {
	db, err := sql.Open("sqlite3", "file:"+path+"?_journal_mode=WAL&_busy_timeout=5000&_foreign_keys=on")
	if err != nil {
		return nil, err
	}
	if _, err := db.Exec(schemaV1); err != nil {
		return nil, fmt.Errorf("creating schema: %w", err)
	}
	var version int
	_ = db.QueryRow(`PRAGMA user_version`).Scan(&version)
	if version < 2 {
		for _, m := range migrationsV2 {
			if _, err := db.Exec(m); err != nil && !strings.Contains(err.Error(), "duplicate column") {
				return nil, fmt.Errorf("migrating: %w", err)
			}
		}
		if _, err := db.Exec(`PRAGMA user_version = 2`); err != nil {
			return nil, err
		}
	}
	return &MessageStore{db: db}, nil
}

func (s *MessageStore) Close() error { return s.db.Close() }

type StoredMessage struct {
	ChatJID       string
	ID            string
	RawChatJID    string
	SenderJID     string
	SenderName    string
	IsFromMe      bool
	Timestamp     time.Time
	Text          string
	MediaType     string
	Edited        bool
	Deleted       bool
	Raw           []byte // serialized waE2E.Message
	ReplyToID     string
	ReplyToSender string
	QuotedText    string
	Mentions      []string // raw JIDs as they appear in the message
}

type StoredChat struct {
	JID     string
	Name    string
	IsGroup bool
	LastTS  time.Time
}

// SaveMessages inserts messages in one transaction and returns how many were
// new. For messages already cached, missing details (original message, reply
// context, mentions, text) are filled in, so a re-sync can backfill them.
func (s *MessageStore) SaveMessages(ctx context.Context, msgs []StoredMessage) (int, error) {
	if len(msgs) == 0 {
		return 0, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	ins, err := tx.PrepareContext(ctx, `
		INSERT INTO messages (chat_jid, id, raw_chat_jid, sender_jid, sender_name, is_from_me, ts, text, media_type,
			raw, reply_to_id, reply_to_sender, quoted_text, mentions)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (chat_jid, id) DO NOTHING`)
	if err != nil {
		return 0, err
	}
	fill, err := tx.PrepareContext(ctx, `
		UPDATE messages SET
			text = CASE WHEN text = '' AND deleted = 0 THEN ? ELSE text END,
			sender_name = CASE WHEN sender_name = '' THEN ? ELSE sender_name END,
			media_type = CASE WHEN media_type = '' THEN ? ELSE media_type END,
			raw = COALESCE(raw, ?),
			reply_to_id = CASE WHEN reply_to_id = '' THEN ? ELSE reply_to_id END,
			reply_to_sender = CASE WHEN reply_to_sender = '' THEN ? ELSE reply_to_sender END,
			quoted_text = CASE WHEN quoted_text = '' THEN ? ELSE quoted_text END,
			mentions = CASE WHEN mentions = '' THEN ? ELSE mentions END
		WHERE chat_jid = ? AND id = ?`)
	if err != nil {
		return 0, err
	}
	chat, err := tx.PrepareContext(ctx, `
		INSERT INTO chats (jid, is_group, last_ts) VALUES (?, ?, ?)
		ON CONFLICT (jid) DO UPDATE SET last_ts = MAX(chats.last_ts, excluded.last_ts)`)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, m := range msgs {
		mentions := strings.Join(m.Mentions, " ")
		res, err := ins.ExecContext(ctx, m.ChatJID, m.ID, m.RawChatJID, m.SenderJID, m.SenderName,
			m.IsFromMe, m.Timestamp.Unix(), m.Text, m.MediaType,
			m.Raw, m.ReplyToID, m.ReplyToSender, m.QuotedText, mentions)
		if err != nil {
			return n, err
		}
		if c, _ := res.RowsAffected(); c > 0 {
			n++
		} else if _, err := fill.ExecContext(ctx, m.Text, m.SenderName, m.MediaType, m.Raw,
			m.ReplyToID, m.ReplyToSender, m.QuotedText, mentions, m.ChatJID, m.ID); err != nil {
			return n, err
		}
		if _, err := chat.ExecContext(ctx, m.ChatJID, strings.HasSuffix(m.ChatJID, "@g.us"), m.Timestamp.Unix()); err != nil {
			return n, err
		}
	}
	return n, tx.Commit()
}

func (s *MessageStore) EditMessage(ctx context.Context, chatJID, id, text string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE messages SET text = ?, edited = 1 WHERE chat_jid = ? AND id = ?`, text, chatJID, id)
	return err
}

func (s *MessageStore) DeleteMessage(ctx context.Context, chatJID, id string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE messages SET deleted = 1, text = '' WHERE chat_jid = ? AND id = ?`, chatJID, id)
	return err
}

// SavePollVote records a voter's latest choice (options are hex sha256 hashes of option names).
func (s *MessageStore) SavePollVote(ctx context.Context, chatJID, pollID, voter string, options []string, ts time.Time) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO poll_votes (chat_jid, poll_id, voter_jid, options, ts) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (chat_jid, poll_id, voter_jid) DO UPDATE SET options = excluded.options, ts = excluded.ts
		WHERE excluded.ts >= poll_votes.ts`,
		chatJID, pollID, voter, strings.Join(options, ","), ts.UnixMilli())
	return err
}

// PollVotes returns voter -> chosen option hashes for one poll.
func (s *MessageStore) PollVotes(ctx context.Context, chatJID, pollID string) (map[string][]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT voter_jid, options FROM poll_votes WHERE chat_jid = ? AND poll_id = ?`, chatJID, pollID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string][]string{}
	for rows.Next() {
		var voter, opts string
		if err := rows.Scan(&voter, &opts); err != nil {
			return nil, err
		}
		if opts != "" {
			out[voter] = strings.Split(opts, ",")
		} else {
			out[voter] = nil
		}
	}
	return out, rows.Err()
}

func (s *MessageStore) UpsertChat(ctx context.Context, jid, name string, isGroup bool, lastTS int64) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO chats (jid, name, is_group, last_ts) VALUES (?, ?, ?, ?)
		ON CONFLICT (jid) DO UPDATE SET
			name = CASE WHEN excluded.name != '' THEN excluded.name ELSE chats.name END,
			last_ts = MAX(chats.last_ts, excluded.last_ts)`, jid, name, isGroup, lastTS)
	return err
}

func (s *MessageStore) SavePushName(ctx context.Context, jid, name string) error {
	if jid == "" || name == "" {
		return nil
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO push_names (jid, name) VALUES (?, ?)
		ON CONFLICT (jid) DO UPDATE SET name = excluded.name`, jid, name)
	return err
}

func (s *MessageStore) PushNames(ctx context.Context) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT jid, name FROM push_names`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var j, n string
		if err := rows.Scan(&j, &n); err != nil {
			return nil, err
		}
		out[j] = n
	}
	return out, rows.Err()
}

func (s *MessageStore) SetMeta(ctx context.Context, key, value string) {
	_, _ = s.db.ExecContext(ctx, `INSERT INTO meta (key, value) VALUES (?, ?)
		ON CONFLICT (key) DO UPDATE SET value = excluded.value`, key, value)
}

func (s *MessageStore) Meta(ctx context.Context, key string) string {
	var v string
	_ = s.db.QueryRowContext(ctx, `SELECT value FROM meta WHERE key = ?`, key).Scan(&v)
	return v
}

// Chats returns chats newest first. The phone sends an entry for every contact
// it knows, so withMessagesOnly hides the (many) chats with nothing cached.
func (s *MessageStore) Chats(ctx context.Context, withMessagesOnly bool) ([]StoredChat, error) {
	q := `SELECT jid, name, is_group, last_ts FROM chats`
	if withMessagesOnly {
		q += ` WHERE EXISTS (SELECT 1 FROM messages WHERE messages.chat_jid = chats.jid)`
	}
	rows, err := s.db.QueryContext(ctx, q+` ORDER BY last_ts DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []StoredChat
	for rows.Next() {
		var c StoredChat
		var ts int64
		if err := rows.Scan(&c.JID, &c.Name, &c.IsGroup, &ts); err != nil {
			return nil, err
		}
		c.LastTS = time.Unix(ts, 0)
		out = append(out, c)
	}
	return out, rows.Err()
}

type MessageQuery struct {
	ChatJIDs []string
	Text     string // substring match, case-insensitive
	Before   time.Time
	After    time.Time
	// AimedAt: only messages that @-mention one of these JIDs or reply to a
	// message sent by `me` (ReplyToMe).
	AimedAt   []string
	ReplyToMe string
	Limit     int
	Oldest    bool // order oldest first instead of newest first
}

const msgColumns = `chat_jid, id, raw_chat_jid, sender_jid, sender_name, is_from_me, ts, text, media_type, edited, deleted,
	raw, reply_to_id, reply_to_sender, quoted_text, mentions`

func scanMessage(rows interface{ Scan(...any) error }) (StoredMessage, error) {
	var m StoredMessage
	var ts int64
	var mentions string
	err := rows.Scan(&m.ChatJID, &m.ID, &m.RawChatJID, &m.SenderJID, &m.SenderName, &m.IsFromMe, &ts, &m.Text,
		&m.MediaType, &m.Edited, &m.Deleted, &m.Raw, &m.ReplyToID, &m.ReplyToSender, &m.QuotedText, &mentions)
	m.Timestamp = time.Unix(ts, 0)
	if mentions != "" {
		m.Mentions = strings.Fields(mentions)
	}
	return m, err
}

// Messages returns matching messages, newest first (or oldest first with q.Oldest).
func (s *MessageStore) Messages(ctx context.Context, q MessageQuery) ([]StoredMessage, error) {
	var where []string
	var args []any
	if len(q.ChatJIDs) > 0 {
		where = append(where, "chat_jid IN (?"+strings.Repeat(",?", len(q.ChatJIDs)-1)+")")
		for _, c := range q.ChatJIDs {
			args = append(args, c)
		}
	}
	if q.Text != "" {
		where = append(where, "text LIKE ? ESCAPE '\\'")
		args = append(args, "%"+escapeLike(q.Text)+"%")
	}
	if !q.Before.IsZero() {
		where = append(where, "ts < ?")
		args = append(args, q.Before.Unix())
	}
	if !q.After.IsZero() {
		where = append(where, "ts > ?")
		args = append(args, q.After.Unix())
	}
	if len(q.AimedAt) > 0 || q.ReplyToMe != "" {
		var or []string
		for _, j := range q.AimedAt {
			or = append(or, "(' ' || mentions || ' ') LIKE ? ESCAPE '\\'")
			args = append(args, "% "+escapeLike(j)+" %")
		}
		if q.ReplyToMe != "" {
			or = append(or, "(reply_to_sender = ? AND is_from_me = 0)")
			args = append(args, q.ReplyToMe)
		}
		where = append(where, "("+strings.Join(or, " OR ")+")")
	}
	query := `SELECT ` + msgColumns + ` FROM messages`
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	if q.Oldest {
		query += " ORDER BY ts ASC LIMIT ?"
	} else {
		query += " ORDER BY ts DESC LIMIT ?"
	}
	args = append(args, q.Limit)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []StoredMessage
	for rows.Next() {
		m, err := scanMessage(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// MessageByID finds a message by ID, optionally within one chat.
func (s *MessageStore) MessageByID(ctx context.Context, chatJID, id string) (*StoredMessage, error) {
	q := `SELECT ` + msgColumns + ` FROM messages WHERE id = ?`
	args := []any{id}
	if chatJID != "" {
		q += ` AND chat_jid = ?`
		args = append(args, chatJID)
	}
	rows, err := s.db.QueryContext(ctx, q+` LIMIT 2`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var found []StoredMessage
	for rows.Next() {
		m, err := scanMessage(rows)
		if err != nil {
			return nil, err
		}
		found = append(found, m)
	}
	switch len(found) {
	case 0:
		return nil, nil
	case 1:
		return &found[0], nil
	}
	return nil, fmt.Errorf("message ID %s exists in more than one chat; pass chat too", id)
}

// OldestMessage is the anchor for asking the phone for older history.
func (s *MessageStore) OldestMessage(ctx context.Context, chatJID string) (*StoredMessage, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+msgColumns+` FROM messages WHERE chat_jid = ? ORDER BY ts ASC LIMIT 1`, chatJID)
	m, err := scanMessage(row)
	if err == sql.ErrNoRows {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	return &m, nil
}

func (s *MessageStore) Stats(ctx context.Context) (chats, messages int, oldest time.Time) {
	var ts sql.NullInt64
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(DISTINCT chat_jid) FROM messages`).Scan(&chats)
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*), MIN(ts) FROM messages`).Scan(&messages, &ts)
	if ts.Valid {
		oldest = time.Unix(ts.Int64, 0)
	}
	return
}

// BackfillStats reports how many messages still lack the original message
// (cached before v2), which means attachments/replies/mentions are unknown.
func (s *MessageStore) BackfillStats(ctx context.Context) (withRaw, total int) {
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(raw), COUNT(*) FROM messages`).Scan(&withRaw, &total)
	return
}

func escapeLike(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(s)
}

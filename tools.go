package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

const version = "0.2.0"

type server struct {
	wa    *WA
	owned atomic.Bool // true while this process holds the WhatsApp connection
}

func runServe(ctx context.Context, dataDir, logLevel string) error {
	wa, err := open(ctx, dataDir, logLevel)
	if err != nil {
		return err
	}
	s := &server{wa: wa}
	go s.ownConnection(ctx, dataDir)

	srv := mcp.NewServer(&mcp.Implementation{Name: "whatsapp", Version: version}, &mcp.ServerOptions{
		Instructions: "Read-only access to the user's WhatsApp messages, cached locally from their phone. " +
			"Use get_recent_messages for a catch-up across many chats (filter mentions_me for things aimed at the user), " +
			"list_chats or search_contacts to find a chat, get_messages to read one, search_messages to find text. " +
			"Every message shows its ID; pass it to get_attachment to read a PDF, spreadsheet, document or image. " +
			"If the cache doesn't go back far enough, call load_older_messages to ask the phone for earlier history.",
	})
	s.register(srv)
	err = srv.Run(ctx, &mcp.StdioTransport{})
	wa.C().Disconnect()
	return err
}

func handoffPath(dataDir string) string { return filepath.Join(dataDir, "handoff.request") }

// ownConnection takes the WhatsApp connection when no other process holds it.
// It steps aside when `login` asks (handoff.request), and takes the connection
// back afterwards with a freshly loaded session.
func (s *server) ownConnection(ctx context.Context, dataDir string) {
	var lock *os.File
	defer func() {
		if lock != nil {
			lock.Close()
		}
	}()
	for {
		_, handoff := os.Stat(handoffPath(dataDir))
		wantsHandoff := handoff == nil
		switch {
		case lock != nil && wantsHandoff:
			s.wa.log.Infof("login asked for the connection; stepping aside")
			s.owned.Store(false)
			s.wa.C().Disconnect()
			lock.Close()
			lock = nil
		case lock == nil && !wantsHandoff:
			if l, ok := tryLock(dataDir); ok {
				if err := s.wa.Reload(ctx); err != nil {
					s.wa.log.Errorf("reloading session: %v", err)
				}
				if s.wa.Linked() {
					if err := s.wa.C().Connect(); err != nil {
						s.wa.log.Errorf("connecting: %v", err)
						l.Close()
					} else {
						lock = l
						s.owned.Store(true)
					}
				} else {
					l.Close() // not linked yet: leave the lock free for `login`
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}

func text(format string, args ...any) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: fmt.Sprintf(format, args...)}}}
}

func (s *server) notLinkedHint() string {
	if s.wa.Linked() {
		return ""
	}
	exe, _ := os.Executable()
	return fmt.Sprintf("\n\nWhatsApp isn't linked yet. Ask the user to run `%s login` in a terminal and scan the QR code.", exe)
}

// ---- inputs ----

type listChatsIn struct {
	Query      string `json:"query,omitempty" jsonschema:"filter by chat name, phone number or JID (case-insensitive substring)"`
	GroupsOnly bool   `json:"groups_only,omitempty" jsonschema:"only return group chats"`
	Limit      int    `json:"limit,omitempty" jsonschema:"max chats to return (default 50)"`
}

type getMessagesIn struct {
	Chat   string `json:"chat" jsonschema:"chat JID, phone number, or (part of) a contact/group name"`
	Limit  int    `json:"limit,omitempty" jsonschema:"max messages (default 50, max 500)"`
	Before string `json:"before,omitempty" jsonschema:"only messages before this time (RFC3339 or YYYY-MM-DD)"`
	After  string `json:"after,omitempty" jsonschema:"only messages after this time (RFC3339 or YYYY-MM-DD)"`
}

type recentIn struct {
	Since      string   `json:"since" jsonschema:"only messages after this time (RFC3339, YYYY-MM-DD or YYYY-MM-DD HH:MM)"`
	Until      string   `json:"until,omitempty" jsonschema:"only messages before this time"`
	Chats      []string `json:"chats,omitempty" jsonschema:"chats to include (JIDs, phone numbers or names); omit for all chats"`
	MentionsMe bool     `json:"mentions_me,omitempty" jsonschema:"only messages that @-mention the user or reply to one of the user's messages"`
	Limit      int      `json:"limit,omitempty" jsonschema:"max messages in total (default 300, max 2000)"`
}

type searchMessagesIn struct {
	Query  string `json:"query" jsonschema:"text to search for (case-insensitive substring)"`
	Chat   string `json:"chat,omitempty" jsonschema:"restrict to one chat (JID, phone number or name)"`
	Limit  int    `json:"limit,omitempty" jsonschema:"max results (default 50, max 500)"`
	Before string `json:"before,omitempty" jsonschema:"only messages before this time (RFC3339 or YYYY-MM-DD)"`
	After  string `json:"after,omitempty" jsonschema:"only messages after this time (RFC3339 or YYYY-MM-DD)"`
}

type searchContactsIn struct {
	Query string `json:"query" jsonschema:"name or phone number to look for"`
}

type attachmentIn struct {
	MessageID string `json:"message_id" jsonschema:"the message ID shown in brackets next to a message"`
	Chat      string `json:"chat,omitempty" jsonschema:"chat the message is in (only needed if the ID is ambiguous)"`
}

type loadOlderIn struct {
	Chat  string `json:"chat" jsonschema:"chat JID, phone number, or (part of) a contact/group name"`
	Count int    `json:"count,omitempty" jsonschema:"how many older messages to request from the phone (default 50, max 500)"`
}

type empty struct{}

func (s *server) register(srv *mcp.Server) {
	mcp.AddTool(srv, &mcp.Tool{Name: "list_chats", Description: "List WhatsApp chats, most recently active first."}, s.listChats)
	mcp.AddTool(srv, &mcp.Tool{Name: "get_messages", Description: "Read messages from one chat, oldest to newest within the returned window (the most recent window by default). Shows message IDs, replies, mentions and poll votes."}, s.getMessages)
	mcp.AddTool(srv, &mcp.Tool{Name: "get_recent_messages", Description: "Catch up on many chats at once: all messages since a time, grouped by chat. Optionally only messages aimed at the user (@-mentions and replies to them)."}, s.getRecent)
	mcp.AddTool(srv, &mcp.Tool{Name: "search_messages", Description: "Search message text (including attachment file names and captions) across all chats or one chat. Newest matches first."}, s.searchMessages)
	mcp.AddTool(srv, &mcp.Tool{Name: "search_contacts", Description: "Find contacts and groups by name or phone number; returns their JIDs."}, s.searchContacts)
	mcp.AddTool(srv, &mcp.Tool{Name: "get_attachment", Description: "Download and read a message's attachment. Images (including notices posted as photos) come back as images; PDFs, Excel, Word and PowerPoint files come back as text (scanned PDFs as an image of page 1). The file is also saved locally."}, s.getAttachment)
	mcp.AddTool(srv, &mcp.Tool{Name: "load_older_messages", Description: "Ask the user's phone for messages older than the oldest cached one in a chat, and cache them. Phone must be online. Use when get_messages doesn't go back far enough."}, s.loadOlder)
	mcp.AddTool(srv, &mcp.Tool{Name: "get_status", Description: "Connection state and how much history is cached."}, s.status)
}

// ---- handlers ----

func (s *server) listChats(ctx context.Context, _ *mcp.CallToolRequest, in listChatsIn) (*mcp.CallToolResult, any, error) {
	chats, err := s.wa.Store.Chats(ctx, true)
	if err != nil {
		return nil, nil, err
	}
	names := s.wa.Names(ctx)
	limit := clamp(in.Limit, 50, 1000)
	q := strings.ToLower(in.Query)
	var b strings.Builder
	n := 0
	for _, c := range chats {
		if in.GroupsOnly && !c.IsGroup {
			continue
		}
		name := names.Get(c.JID)
		if q != "" && !strings.Contains(strings.ToLower(name+" "+c.JID), q) {
			continue
		}
		kind := "dm"
		if c.IsGroup {
			kind = "group"
		}
		last := "-"
		if c.LastTS.Unix() > 0 {
			last = fmtTime(c.LastTS)
		}
		fmt.Fprintf(&b, "%s | %s | %s | last: %s\n", name, kind, c.JID, last)
		if n++; n >= limit {
			break
		}
	}
	if n == 0 {
		return text("No chats found.%s", s.notLinkedHint()), nil, nil
	}
	return text("%d chats (name | type | jid | last message):\n%s", n, b.String()), nil, nil
}

func (s *server) getMessages(ctx context.Context, _ *mcp.CallToolRequest, in getMessagesIn) (*mcp.CallToolResult, any, error) {
	chat, err := s.resolveChat(ctx, in.Chat)
	if err != nil {
		return nil, nil, err
	}
	q := MessageQuery{ChatJIDs: []string{chat}, Limit: clamp(in.Limit, 50, 500)}
	if q.Before, err = parseTime(in.Before); err != nil {
		return nil, nil, err
	}
	if q.After, err = parseTime(in.After); err != nil {
		return nil, nil, err
	}
	msgs, err := s.wa.Store.Messages(ctx, q)
	if err != nil {
		return nil, nil, err
	}
	f := s.formatter(ctx)
	if len(msgs) == 0 {
		return text("No messages cached for %s in that range. Try load_older_messages to fetch earlier history from the phone.%s",
			f.names.Get(chat), s.notLinkedHint()), nil, nil
	}
	reverse(msgs)
	var b strings.Builder
	fmt.Fprintf(&b, "Chat: %s (%s) — %d messages\n", f.names.Get(chat), chat, len(msgs))
	for _, m := range msgs {
		b.WriteString(f.message(m, false))
	}
	if len(msgs) == q.Limit {
		fmt.Fprintf(&b, "\n(more may exist: pass before=%q to page back)\n", msgs[0].Timestamp.Format(time.RFC3339))
	}
	return text("%s", b.String()), nil, nil
}

func (s *server) getRecent(ctx context.Context, _ *mcp.CallToolRequest, in recentIn) (*mcp.CallToolResult, any, error) {
	since, err := parseTime(in.Since)
	if err != nil {
		return nil, nil, err
	}
	if since.IsZero() {
		return nil, nil, fmt.Errorf("since is required (e.g. %q)", time.Now().Add(-24*time.Hour).Format("2006-01-02 15:04"))
	}
	q := MessageQuery{After: since, Limit: clamp(in.Limit, 300, 2000)}
	if q.Before, err = parseTime(in.Until); err != nil {
		return nil, nil, err
	}
	for _, c := range in.Chats {
		jid, err := s.resolveChat(ctx, c)
		if err != nil {
			return nil, nil, err
		}
		q.ChatJIDs = append(q.ChatJIDs, jid)
	}
	if in.MentionsMe {
		q.AimedAt = s.wa.MyJIDs()
		q.ReplyToMe = s.wa.me(ctx).String()
		if len(q.AimedAt) == 0 {
			return nil, nil, fmt.Errorf("can't tell who 'me' is until WhatsApp is linked%s", s.notLinkedHint())
		}
	}
	msgs, err := s.wa.Store.Messages(ctx, q)
	if err != nil {
		return nil, nil, err
	}
	f := s.formatter(ctx)
	if len(msgs) == 0 {
		return text("No messages since %s%s.%s", fmtTime(since), map[bool]string{true: " aimed at you", false: ""}[in.MentionsMe], s.notLinkedHint()), nil, nil
	}
	// Group by chat; chats with the newest activity first, messages oldest first.
	byChat := map[string][]StoredMessage{}
	var order []string
	for _, m := range msgs { // msgs are newest first
		if _, ok := byChat[m.ChatJID]; !ok {
			order = append(order, m.ChatJID)
		}
		byChat[m.ChatJID] = append(byChat[m.ChatJID], m)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%d messages in %d chats since %s", len(msgs), len(order), fmtTime(since))
	if in.MentionsMe {
		b.WriteString(" (only ones aimed at you)")
	}
	b.WriteString("\n")
	for _, chat := range order {
		ms := byChat[chat]
		reverse(ms)
		fmt.Fprintf(&b, "\n=== %s (%s) — %d ===\n", f.names.Get(chat), chat, len(ms))
		for _, m := range ms {
			b.WriteString(f.message(m, false))
		}
	}
	if len(msgs) == q.Limit {
		fmt.Fprintf(&b, "\n(hit the limit of %d; older messages in this range were left out — raise limit or narrow since/chats)\n", q.Limit)
	}
	return text("%s", b.String()), nil, nil
}

func (s *server) searchMessages(ctx context.Context, _ *mcp.CallToolRequest, in searchMessagesIn) (*mcp.CallToolResult, any, error) {
	if strings.TrimSpace(in.Query) == "" {
		return nil, nil, fmt.Errorf("query is required (use get_recent_messages to list everything since a time)")
	}
	q := MessageQuery{Text: in.Query, Limit: clamp(in.Limit, 50, 500)}
	var err error
	if in.Chat != "" {
		jid, err := s.resolveChat(ctx, in.Chat)
		if err != nil {
			return nil, nil, err
		}
		q.ChatJIDs = []string{jid}
	}
	if q.Before, err = parseTime(in.Before); err != nil {
		return nil, nil, err
	}
	if q.After, err = parseTime(in.After); err != nil {
		return nil, nil, err
	}
	msgs, err := s.wa.Store.Messages(ctx, q)
	if err != nil {
		return nil, nil, err
	}
	if len(msgs) == 0 {
		return text("No cached messages match %q.%s", in.Query, s.notLinkedHint()), nil, nil
	}
	f := s.formatter(ctx)
	var b strings.Builder
	fmt.Fprintf(&b, "%d matches for %q (newest first):\n", len(msgs), in.Query)
	for _, m := range msgs {
		b.WriteString(f.message(m, true))
	}
	return text("%s", b.String()), nil, nil
}

func (s *server) searchContacts(ctx context.Context, _ *mcp.CallToolRequest, in searchContactsIn) (*mcp.CallToolResult, any, error) {
	q := strings.ToLower(strings.TrimSpace(in.Query))
	if q == "" {
		return nil, nil, fmt.Errorf("query is required")
	}
	qDigits := digits(q)
	names := s.wa.Names(ctx)
	seen := map[string]bool{}
	type hit struct{ name, jid string }
	var hits []hit
	add := func(jid string) {
		if seen[jid] {
			return
		}
		name := names.Get(jid)
		user, _, _ := strings.Cut(jid, "@")
		if strings.Contains(strings.ToLower(name), q) || (qDigits != "" && strings.Contains(user, qDigits)) {
			seen[jid] = true
			hits = append(hits, hit{name, jid})
		}
	}
	for jid := range names.contacts {
		add(jid.String())
	}
	if chats, err := s.wa.Store.Chats(ctx, false); err == nil {
		for _, c := range chats {
			add(c.JID)
		}
	}
	for jid := range names.push {
		add(jid)
	}
	if len(hits) == 0 {
		return text("No contacts or groups match %q.%s", in.Query, s.notLinkedHint()), nil, nil
	}
	sort.Slice(hits, func(i, j int) bool { return hits[i].name < hits[j].name })
	if len(hits) > 100 {
		hits = hits[:100]
	}
	var b strings.Builder
	for _, h := range hits {
		fmt.Fprintf(&b, "%s | %s\n", h.name, h.jid)
	}
	return text("%d matches (name | jid):\n%s", len(hits), b.String()), nil, nil
}

func (s *server) getAttachment(ctx context.Context, _ *mcp.CallToolRequest, in attachmentIn) (*mcp.CallToolResult, any, error) {
	id := strings.TrimSpace(in.MessageID)
	if id == "" {
		return nil, nil, fmt.Errorf("message_id is required")
	}
	chat := ""
	if in.Chat != "" {
		var err error
		if chat, err = s.resolveChat(ctx, in.Chat); err != nil {
			return nil, nil, err
		}
	}
	m, err := s.wa.Store.MessageByID(ctx, chat, id)
	if err != nil {
		return nil, nil, err
	}
	if m == nil {
		return nil, nil, fmt.Errorf("no cached message with ID %s", id)
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	att, err := s.wa.DownloadAttachment(ctx, m, s.owned.Load())
	if err != nil {
		return nil, nil, err
	}
	readable, err := ReadAttachment(att)
	if err != nil {
		return nil, nil, fmt.Errorf("downloaded to %s, but couldn't read it: %w", att.Path, err)
	}
	names := s.wa.Names(ctx)
	sender := "me"
	if !m.IsFromMe {
		sender = names.Get(m.SenderJID)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Attachment from %s in %s, %s\n", sender, names.Get(m.ChatJID), fmtTime(m.Timestamp))
	if att.FileName != "" {
		fmt.Fprintf(&b, "File: %s\n", att.FileName)
	}
	fmt.Fprintf(&b, "Type: %s, %s. Saved at: %s\n", orUnknown(att.MIMEType), humanSize(att.Size), att.Path)
	if m.Text != "" && m.MediaType != "document" {
		fmt.Fprintf(&b, "Caption: %s\n", m.Text)
	}
	if readable.Note != "" {
		b.WriteString(readable.Note + "\n")
	}
	if readable.Text != "" {
		b.WriteString("\n" + readable.Text)
	}
	res := &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: b.String()}}}
	if readable.Image != nil {
		res.Content = append(res.Content, &mcp.ImageContent{Data: readable.Image, MIMEType: readable.ImageMIME})
	}
	return res, nil, nil
}

func (s *server) loadOlder(ctx context.Context, _ *mcp.CallToolRequest, in loadOlderIn) (*mcp.CallToolResult, any, error) {
	chat, err := s.resolveChat(ctx, in.Chat)
	if err != nil {
		return nil, nil, err
	}
	if !s.owned.Load() {
		return nil, nil, fmt.Errorf("this server instance doesn't hold the WhatsApp connection right now (another whatsapp-mcp process does, or it isn't linked); cached messages are still readable%s", s.notLinkedHint())
	}
	want := clamp(in.Count, 50, 500)
	total := 0
	for total < want {
		batch := min(50, want-total)
		n, err := s.wa.LoadOlder(ctx, chat, batch, 30*time.Second)
		if err != nil {
			if total > 0 {
				break
			}
			return nil, nil, err
		}
		total += n
		if n == 0 {
			break // phone has nothing older
		}
	}
	oldest, _ := s.wa.Store.OldestMessage(ctx, chat)
	msg := fmt.Sprintf("Loaded %d older messages for %s.", total, s.wa.Names(ctx).Get(chat))
	if oldest != nil {
		msg += " Cache now goes back to " + fmtTime(oldest.Timestamp) + "."
	}
	if total == 0 {
		msg += " The phone returned nothing older (this may be the start of the chat, or the phone no longer has it)."
	}
	return text("%s", msg), nil, nil
}

func (s *server) status(ctx context.Context, _ *mcp.CallToolRequest, _ empty) (*mcp.CallToolResult, any, error) {
	chats, msgs, oldest := s.wa.Store.Stats(ctx)
	withRaw, total := s.wa.Store.BackfillStats(ctx)
	var b strings.Builder
	fmt.Fprintf(&b, "linked: %v\n", s.wa.Linked())
	fmt.Fprintf(&b, "owns connection: %v\n", s.owned.Load())
	fmt.Fprintf(&b, "connected: %v\n", s.wa.connected())
	fmt.Fprintf(&b, "cached: %d messages in %d chats\n", msgs, chats)
	if !oldest.IsZero() {
		fmt.Fprintf(&b, "oldest cached message: %s\n", fmtTime(oldest))
	}
	if total > 0 {
		fmt.Fprintf(&b, "messages with full details (attachments/replies/mentions): %d of %d\n", withRaw, total)
		if withRaw < total/2 {
			b.WriteString("  → most of the cache predates attachment support; the user can run `whatsapp-mcp login --relink` once to backfill\n")
		}
	}
	if v := s.wa.Store.Meta(ctx, "last_history_sync"); v != "" {
		fmt.Fprintf(&b, "last history sync: %s\n", v)
	}
	b.WriteString(s.notLinkedHint())
	return text("%s", b.String()), nil, nil
}

// ---- formatting ----

type formatter struct {
	ctx   context.Context
	s     *server
	names *Names
	mine  map[string]bool // my JIDs' user parts
}

func (s *server) formatter(ctx context.Context) *formatter {
	f := &formatter{ctx: ctx, s: s, names: s.wa.Names(ctx), mine: map[string]bool{}}
	for _, j := range s.wa.MyJIDs() {
		f.mine[j] = true
	}
	return f
}

const quoteLen = 100

// message renders one message:
//
//	[2026-03-01 15:30 · 3EB0C767D26A] Ravi: text @Akhin  ‹mentions you›
//	    ↪ replying to Mom [3EB0AAAA]: "quoted text…"
func (f *formatter) message(m StoredMessage, withChat bool) string {
	who := "me"
	if !m.IsFromMe {
		who = f.names.Get(m.SenderJID)
		if m.SenderName != "" && (who == m.SenderJID || strings.HasPrefix(who, "+")) {
			who = m.SenderName + " (" + who + ")"
		}
	}
	body := m.Text
	mentionsMe := false
	for _, j := range m.Mentions {
		user, _, _ := strings.Cut(j, "@")
		if f.mine[j] || f.mine[f.s.wa.canonicalStr(f.ctx, j)] {
			mentionsMe = true
			body = strings.ReplaceAll(body, "@"+user, "@me")
		} else if name := f.names.Get(j); user != "" && !strings.HasPrefix(name, "+") {
			body = strings.ReplaceAll(body, "@"+user, "@"+name)
		}
	}
	if m.MediaType != "" {
		body = strings.TrimSpace("[" + m.MediaType + "] " + body)
	}
	if m.Deleted {
		body = "[deleted]"
	} else if m.Edited {
		body += " (edited)"
	}
	var b strings.Builder
	b.WriteString("[" + fmtTime(m.Timestamp) + " · " + m.ID + "] ")
	if withChat {
		b.WriteString(f.names.Get(m.ChatJID) + " — ")
	}
	b.WriteString(who + ": " + body)
	if mentionsMe {
		b.WriteString("  ‹mentions you›")
	}
	b.WriteString("\n")
	if m.ReplyToID != "" {
		to := "message"
		if m.ReplyToSender != "" {
			if f.mine[m.ReplyToSender] || m.ReplyToSender == f.s.wa.me(f.ctx).String() {
				to = "your message"
			} else {
				to = f.names.Get(m.ReplyToSender)
			}
		}
		q := strings.Join(strings.Fields(m.QuotedText), " ")
		if r := []rune(q); len(r) > quoteLen {
			q = string(r[:quoteLen]) + "…"
		}
		fmt.Fprintf(&b, "    ↪ replying to %s [%s]: %q\n", to, m.ReplyToID, q)
	}
	if m.MediaType == "poll" && m.Raw != nil {
		b.WriteString(f.pollResults(m))
	}
	return b.String()
}

func (f *formatter) pollResults(m StoredMessage) string {
	var msg waE2E.Message
	if proto.Unmarshal(m.Raw, &msg) != nil || pollOf(&msg) == nil {
		return ""
	}
	votes, err := f.s.wa.Store.PollVotes(f.ctx, m.ChatJID, m.ID)
	if err != nil {
		return ""
	}
	type opt struct {
		name   string
		voters []string
	}
	var opts []*opt
	byHash := map[string]*opt{}
	for _, o := range pollOf(&msg).GetOptions() {
		x := &opt{name: o.GetOptionName()}
		opts = append(opts, x)
		byHash[optionHash(o.GetOptionName())] = x
	}
	voters := 0
	for voter, hashes := range votes {
		if len(hashes) > 0 {
			voters++
		}
		name := f.names.Get(voter)
		if voter == f.s.wa.me(f.ctx).String() {
			name = "me"
		}
		for _, h := range hashes {
			if o := byHash[h]; o != nil {
				o.voters = append(o.voters, name)
			}
		}
	}
	if voters == 0 {
		return "    votes: none recorded\n"
	}
	var parts []string
	for _, o := range opts {
		sort.Strings(o.voters)
		p := fmt.Sprintf("%s — %d", o.name, len(o.voters))
		if len(o.voters) > 0 {
			shown := o.voters
			if len(shown) > 8 {
				shown = append(shown[:8:8], fmt.Sprintf("+%d more", len(o.voters)-8))
			}
			p += " (" + strings.Join(shown, ", ") + ")"
		}
		parts = append(parts, p)
	}
	return fmt.Sprintf("    votes (%d people): %s\n", voters, strings.Join(parts, "; "))
}

func (wa *WA) canonicalStr(ctx context.Context, s string) string {
	j, err := types.ParseJID(s)
	if err != nil {
		return s
	}
	return wa.canonical(ctx, j).String()
}

// ---- helpers ----

// resolveChat turns a JID, phone number or name into a chat JID.
func (s *server) resolveChat(ctx context.Context, in string) (string, error) {
	in = strings.TrimSpace(in)
	if in == "" {
		return "", fmt.Errorf("chat is required")
	}
	if strings.Contains(in, "@") {
		jid, err := types.ParseJID(in)
		if err != nil {
			return "", fmt.Errorf("invalid JID %q: %w", in, err)
		}
		return s.wa.canonical(ctx, jid).String(), nil
	}
	if d := digits(in); len(d) >= 7 && len(d) >= len(strings.TrimFunc(in, unicode.IsSpace))-4 {
		return types.NewJID(d, types.DefaultUserServer).String(), nil
	}
	chats, err := s.wa.Store.Chats(ctx, true)
	if err != nil {
		return "", err
	}
	names := s.wa.Names(ctx)
	q := strings.ToLower(in)
	var exact, partial []string
	for _, c := range chats {
		name := strings.ToLower(names.Get(c.JID))
		switch {
		case name == q:
			exact = append(exact, c.JID)
		case strings.Contains(name, q):
			partial = append(partial, c.JID)
		}
	}
	for _, set := range [][]string{exact, partial} {
		if len(set) == 1 {
			return set[0], nil
		}
		if len(set) > 1 {
			var opts []string
			for i, j := range set {
				if i == 10 {
					break
				}
				opts = append(opts, fmt.Sprintf("%s (%s)", names.Get(j), j))
			}
			return "", fmt.Errorf("%q matches several chats; pass a JID instead: %s", in, strings.Join(opts, "; "))
		}
	}
	return "", fmt.Errorf("no chat matches %q; try search_contacts", in)
}

func fmtTime(t time.Time) string { return t.Local().Format("2006-01-02 15:04") }

func humanSize(n int64) string {
	switch {
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.0f KB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d bytes", n)
}

func parseTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02T15:04", "2006-01-02 15:04", "2006-01-02"} {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("can't parse time %q (use RFC3339 or YYYY-MM-DD)", s)
}

func clamp(v, def, max int) int {
	if v <= 0 {
		return def
	}
	if v > max {
		return max
	}
	return v
}

func digits(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func reverse[T any](s []T) {
	for i, j := 0, len(s)-1; i < j; i, j = i+1, j-1 {
		s[i], s[j] = s[j], s[i]
	}
}

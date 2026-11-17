package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// WA wraps the whatsmeow client and keeps the message store up to date.
type WA struct {
	Store   *MessageStore
	DataDir string
	log     waLog.Logger

	container *sqlstore.Container
	client    atomic.Pointer[whatsmeow.Client]

	// OnHistory is called after each history sync blob is saved (used by `login` for progress output).
	OnHistory func(syncType waHistorySync.HistorySync_HistorySyncType, progress uint32, conversations, saved int)

	mu           sync.Mutex
	waiters      map[string][]chan int                // raw chat JID -> waiting on-demand history requests
	retryWaiters map[string]chan *events.MediaRetry // message ID -> waiting media re-upload request
}

// stderrLogger keeps stdout clean, since stdout is the MCP protocol channel.
type stderrLogger struct {
	module string
	min    int
}

var levels = map[string]int{"DEBUG": 0, "INFO": 1, "WARN": 2, "ERROR": 3}

func newLogger(module, minLevel string) waLog.Logger {
	return &stderrLogger{module: module, min: levels[strings.ToUpper(minLevel)]}
}
func (l *stderrLogger) out(level, msg string, args ...any) {
	if levels[level] < l.min {
		return
	}
	fmt.Fprintf(os.Stderr, "%s [%s %s] %s\n", time.Now().Format("15:04:05"), l.module, level, fmt.Sprintf(msg, args...))
}
func (l *stderrLogger) Debugf(m string, a ...any) { l.out("DEBUG", m, a...) }
func (l *stderrLogger) Infof(m string, a ...any)  { l.out("INFO", m, a...) }
func (l *stderrLogger) Warnf(m string, a ...any)  { l.out("WARN", m, a...) }
func (l *stderrLogger) Errorf(m string, a ...any) { l.out("ERROR", m, a...) }
func (l *stderrLogger) Sub(mod string) waLog.Logger {
	return &stderrLogger{module: l.module + "/" + mod, min: l.min}
}

func init() {
	// Ask the phone for as much history as it will give when we link,
	// instead of the small "recent chats" default.
	store.DeviceProps.RequireFullSync = proto.Bool(true)
	store.DeviceProps.HistorySyncConfig.FullSyncDaysLimit = proto.Uint32(3650)
	store.DeviceProps.HistorySyncConfig.FullSyncSizeMbLimit = proto.Uint32(10240)
	store.DeviceProps.HistorySyncConfig.OnDemandReady = proto.Bool(true)
	store.DeviceProps.HistorySyncConfig.CompleteOnDemandReady = proto.Bool(true)
	store.SetOSInfo("whatsapp-mcp", [3]uint32{0, 1, 0})
}

func NewWA(ctx context.Context, dataDir string, ms *MessageStore, logLevel string) (*WA, error) {
	log := newLogger("whatsapp", logLevel)
	container, err := sqlstore.New(ctx, "sqlite3", "file:"+dataDir+"/session.db?_foreign_keys=on&_busy_timeout=5000", log.Sub("db"))
	if err != nil {
		return nil, fmt.Errorf("opening session store: %w", err)
	}
	wa := &WA{
		Store:        ms,
		DataDir:      dataDir,
		log:          log,
		container:    container,
		waiters:      map[string][]chan int{},
		retryWaiters: map[string]chan *events.MediaRetry{},
	}
	if err := wa.Reload(ctx); err != nil {
		return nil, err
	}
	return wa, nil
}

// C returns the current whatsmeow client.
func (wa *WA) C() *whatsmeow.Client { return wa.client.Load() }

// Reload re-reads the device from session.db and makes a fresh client. Used
// when another process (login) may have linked or re-linked in the meantime.
func (wa *WA) Reload(ctx context.Context) error {
	if old := wa.C(); old != nil {
		old.Disconnect()
	}
	device, err := wa.container.GetFirstDevice(ctx)
	if err != nil {
		return fmt.Errorf("loading device: %w", err)
	}
	cli := whatsmeow.NewClient(device, wa.log.Sub("client"))
	cli.AddEventHandler(wa.handleEvent)
	wa.client.Store(cli)
	return nil
}

func (wa *WA) Linked() bool { return wa.C().Store.ID != nil }

// MyJIDs are the account's own identifiers (phone-number JID and hidden LID).
func (wa *WA) MyJIDs() []string {
	st := wa.C().Store
	var out []string
	if st.ID != nil {
		out = append(out, st.ID.ToNonAD().String())
	}
	if !st.LID.IsEmpty() {
		out = append(out, st.LID.ToNonAD().String())
	}
	return out
}

func (wa *WA) handleEvent(evt any) {
	ctx := context.Background()
	switch v := evt.(type) {
	case *events.Message:
		if _, err := wa.saveMessages(ctx, []*events.Message{v}); err != nil {
			wa.log.Errorf("saving message: %v", err)
		}
	case *events.HistorySync:
		wa.handleHistorySync(ctx, v.Data)
	case *events.MediaRetry:
		wa.mu.Lock()
		ch := wa.retryWaiters[v.MessageID]
		delete(wa.retryWaiters, v.MessageID)
		wa.mu.Unlock()
		if ch != nil {
			ch <- v
		}
	case *events.PushName:
		_ = wa.Store.SavePushName(ctx, v.JID.ToNonAD().String(), v.NewPushName)
	case *events.GroupInfo:
		if v.Name != nil {
			_ = wa.Store.UpsertChat(ctx, v.JID.String(), v.Name.Name, true, 0)
		}
	case *events.Connected:
		wa.log.Infof("connected to WhatsApp")
		go wa.refreshGroupNames(ctx)
	case *events.LoggedOut:
		wa.log.Errorf("logged out from phone; run `whatsapp-mcp login` again")
	}
}

func (wa *WA) refreshGroupNames(ctx context.Context) {
	groups, err := wa.C().GetJoinedGroups(ctx)
	if err != nil {
		wa.log.Warnf("fetching groups: %v", err)
		return
	}
	for _, g := range groups {
		_ = wa.Store.UpsertChat(ctx, g.JID.String(), g.Name, true, 0)
	}
}

func (wa *WA) handleHistorySync(ctx context.Context, data *waHistorySync.HistorySync) {
	for _, pn := range data.GetPushnames() {
		_ = wa.Store.SavePushName(ctx, pn.GetID(), pn.GetPushname())
	}
	saved := 0
	for _, conv := range data.GetConversations() {
		rawChat, err := types.ParseJID(conv.GetID())
		if err != nil {
			continue
		}
		chat := wa.canonical(ctx, rawChat)
		if chat.Server == types.BroadcastServer {
			continue
		}
		name := conv.GetName()
		if name == "" {
			name = conv.GetDisplayName()
		}
		_ = wa.Store.UpsertChat(ctx, chat.String(), name, chat.Server == types.GroupServer, 0)

		var evts []*events.Message
		for _, hm := range conv.GetMessages() {
			evt, err := wa.C().ParseWebMessage(rawChat, hm.GetMessage())
			if err != nil {
				continue
			}
			evts = append(evts, evt)
		}
		n, err := wa.saveMessages(ctx, evts)
		if err != nil {
			wa.log.Errorf("saving history for %s: %v", chat, err)
		}
		saved += n
		if data.GetSyncType() == waHistorySync.HistorySync_ON_DEMAND {
			wa.notify(rawChat.String(), n)
			wa.notify(chat.String(), n)
		}
	}
	wa.Store.SetMeta(ctx, "last_history_sync", fmt.Sprintf("%s %d%% at %s",
		data.GetSyncType(), data.GetProgress(), time.Now().Format(time.RFC3339)))
	wa.log.Infof("history sync %s: %d conversations, %d new messages, progress %d%%",
		data.GetSyncType(), len(data.GetConversations()), saved, data.GetProgress())
	if wa.OnHistory != nil {
		wa.OnHistory(data.GetSyncType(), data.GetProgress(), len(data.GetConversations()), saved)
	}
}

// canonical maps hidden "@lid" user IDs to phone-number JIDs when the mapping
// is known, so one person's chat doesn't get split in two.
func (wa *WA) canonical(ctx context.Context, jid types.JID) types.JID {
	jid = jid.ToNonAD()
	st := wa.C().Store
	if jid.Server == types.HiddenUserServer && st.LIDs != nil {
		if pn, err := st.LIDs.GetPNForLID(ctx, jid); err == nil && !pn.IsEmpty() {
			return pn.ToNonAD()
		}
	}
	return jid
}

func (wa *WA) me(ctx context.Context) types.JID {
	if id := wa.C().Store.ID; id != nil {
		return wa.canonical(ctx, *id)
	}
	return types.EmptyJID
}

func (wa *WA) saveMessages(ctx context.Context, evts []*events.Message) (int, error) {
	var batch []StoredMessage
	for _, evt := range evts {
		if evt == nil || evt.Message == nil {
			continue
		}
		chat := wa.canonical(ctx, evt.Info.Chat)
		if chat.Server == types.BroadcastServer {
			continue
		}
		// Votes that came bundled with a poll in history sync.
		if web := evt.SourceWebMsg; web != nil {
			for _, pu := range web.GetPollUpdates() {
				voter := wa.voterFromKey(ctx, pu.GetPollUpdateMessageKey(), evt.Info.IsGroup)
				if voter == "" {
					continue
				}
				_ = wa.Store.SavePollVote(ctx, chat.String(), evt.Info.ID, voter,
					hexAll(pu.GetVote().GetSelectedOptions()), time.UnixMilli(pu.GetSenderTimestampMS()))
			}
		}
		if pum := evt.Message.GetPollUpdateMessage(); pum != nil {
			if vote, err := wa.C().DecryptPollVote(ctx, evt); err == nil {
				voter := wa.canonical(ctx, evt.Info.Sender).String()
				_ = wa.Store.SavePollVote(ctx, chat.String(), pum.GetPollCreationMessageKey().GetID(), voter,
					hexAll(vote.GetSelectedOptions()), evt.Info.Timestamp)
			}
			continue
		}
		if pm := evt.Message.GetProtocolMessage(); pm != nil {
			targetID := pm.GetKey().GetID()
			switch {
			case pm.GetType() == waE2E.ProtocolMessage_REVOKE && targetID != "":
				_ = wa.Store.DeleteMessage(ctx, chat.String(), targetID)
			case pm.GetEditedMessage() != nil && targetID != "":
				text, _ := extractText(pm.GetEditedMessage())
				_ = wa.Store.EditMessage(ctx, chat.String(), targetID, text)
			}
			continue
		}
		text, media := extractText(evt.Message)
		if text == "" && media == "" {
			continue // reactions, receipts, key distribution, etc.
		}
		sender := wa.canonical(ctx, evt.Info.Sender)
		if evt.Info.PushName != "" && !evt.Info.IsFromMe {
			_ = wa.Store.SavePushName(ctx, sender.String(), evt.Info.PushName)
		}
		sm := StoredMessage{
			ChatJID:    chat.String(),
			ID:         evt.Info.ID,
			RawChatJID: evt.Info.Chat.ToNonAD().String(),
			SenderJID:  sender.String(),
			SenderName: evt.Info.PushName,
			IsFromMe:   evt.Info.IsFromMe,
			Timestamp:  evt.Info.Timestamp,
			Text:       text,
			MediaType:  media,
		}
		if raw, err := proto.Marshal(evt.Message); err == nil {
			sm.Raw = raw
		}
		if ci := contextInfo(evt.Message); ci != nil {
			sm.Mentions = ci.GetMentionedJID()
			if ci.GetStanzaID() != "" {
				sm.ReplyToID = ci.GetStanzaID()
				if p, err := types.ParseJID(ci.GetParticipant()); err == nil && ci.GetParticipant() != "" {
					sm.ReplyToSender = wa.canonical(ctx, p).String()
				}
				if q := ci.GetQuotedMessage(); q != nil {
					qt, qm := extractText(q)
					sm.QuotedText = strings.TrimSpace(bracket(qm) + " " + qt)
				}
			}
		}
		batch = append(batch, sm)
	}
	return wa.Store.SaveMessages(ctx, batch)
}

func (wa *WA) voterFromKey(ctx context.Context, key interface {
	GetFromMe() bool
	GetParticipant() string
	GetRemoteJID() string
}, isGroup bool) string {
	if key == nil {
		return ""
	}
	if key.GetFromMe() {
		return wa.me(ctx).String()
	}
	s := key.GetRemoteJID()
	if isGroup || key.GetParticipant() != "" {
		s = key.GetParticipant()
	}
	j, err := types.ParseJID(s)
	if err != nil || s == "" {
		return ""
	}
	return wa.canonical(ctx, j).String()
}

func hexAll(bs [][]byte) []string {
	out := make([]string, len(bs))
	for i, b := range bs {
		out[i] = hex.EncodeToString(b)
	}
	return out
}

// optionHash is how WhatsApp identifies poll options in votes.
func optionHash(name string) string {
	h := sha256.Sum256([]byte(name))
	return hex.EncodeToString(h[:])
}

func bracket(s string) string {
	if s == "" {
		return ""
	}
	return "[" + s + "]"
}

// contextInfo finds reply/mention metadata, which lives inside whichever
// sub-message type this is.
func contextInfo(m *waE2E.Message) *waE2E.ContextInfo {
	switch {
	case m.GetExtendedTextMessage() != nil:
		return m.GetExtendedTextMessage().GetContextInfo()
	case m.GetImageMessage() != nil:
		return m.GetImageMessage().GetContextInfo()
	case m.GetVideoMessage() != nil:
		return m.GetVideoMessage().GetContextInfo()
	case m.GetPtvMessage() != nil:
		return m.GetPtvMessage().GetContextInfo()
	case m.GetAudioMessage() != nil:
		return m.GetAudioMessage().GetContextInfo()
	case m.GetDocumentMessage() != nil:
		return m.GetDocumentMessage().GetContextInfo()
	case m.GetStickerMessage() != nil:
		return m.GetStickerMessage().GetContextInfo()
	case m.GetLocationMessage() != nil:
		return m.GetLocationMessage().GetContextInfo()
	case m.GetContactMessage() != nil:
		return m.GetContactMessage().GetContextInfo()
	case m.GetPollCreationMessage() != nil:
		return m.GetPollCreationMessage().GetContextInfo()
	case m.GetPollCreationMessageV2() != nil:
		return m.GetPollCreationMessageV2().GetContextInfo()
	case m.GetPollCreationMessageV3() != nil:
		return m.GetPollCreationMessageV3().GetContextInfo()
	}
	return nil
}

// pollOf returns the poll inside a message, if any.
func pollOf(m *waE2E.Message) *waE2E.PollCreationMessage {
	for _, p := range []*waE2E.PollCreationMessage{m.GetPollCreationMessage(), m.GetPollCreationMessageV2(), m.GetPollCreationMessageV3()} {
		if p != nil {
			return p
		}
	}
	return nil
}

// extractText returns a readable text body and, for non-text messages, a media type label.
func extractText(m *waE2E.Message) (text, media string) {
	switch {
	case m.GetConversation() != "":
		return m.GetConversation(), ""
	case m.GetExtendedTextMessage() != nil:
		return m.GetExtendedTextMessage().GetText(), ""
	case m.GetImageMessage() != nil:
		return m.GetImageMessage().GetCaption(), "image"
	case m.GetVideoMessage() != nil:
		return m.GetVideoMessage().GetCaption(), "video"
	case m.GetPtvMessage() != nil:
		return "", "video_note"
	case m.GetAudioMessage() != nil:
		if m.GetAudioMessage().GetPTT() {
			return "", "voice_note"
		}
		return "", "audio"
	case m.GetDocumentMessage() != nil:
		d := m.GetDocumentMessage()
		t := d.GetFileName()
		if d.GetCaption() != "" && d.GetCaption() != t {
			t = strings.TrimSpace(t + " — " + d.GetCaption())
		}
		return t, "document"
	case m.GetStickerMessage() != nil:
		return "", "sticker"
	case m.GetLocationMessage() != nil:
		l := m.GetLocationMessage()
		return strings.TrimSpace(fmt.Sprintf("%s %s (%.5f, %.5f)", l.GetName(), l.GetAddress(),
			l.GetDegreesLatitude(), l.GetDegreesLongitude())), "location"
	case m.GetLiveLocationMessage() != nil:
		return m.GetLiveLocationMessage().GetCaption(), "live_location"
	case m.GetContactMessage() != nil:
		return m.GetContactMessage().GetDisplayName(), "contact"
	case m.GetContactsArrayMessage() != nil:
		return m.GetContactsArrayMessage().GetDisplayName(), "contacts"
	case pollOf(m) != nil:
		return pollText(pollOf(m)), "poll"
	}
	return "", ""
}

func pollText(p *waE2E.PollCreationMessage) string {
	var opts []string
	for _, o := range p.GetOptions() {
		opts = append(opts, o.GetOptionName())
	}
	return fmt.Sprintf("%s [%s]", p.GetName(), strings.Join(opts, " / "))
}

func (wa *WA) notify(chat string, n int) {
	wa.mu.Lock()
	ws := wa.waiters[chat]
	delete(wa.waiters, chat)
	wa.mu.Unlock()
	for _, w := range ws {
		select {
		case w <- n:
		default:
		}
	}
}

var ErrNotConnected = errors.New("not connected to WhatsApp")

func (wa *WA) connected() bool { return wa.C().IsConnected() && wa.C().IsLoggedIn() }

// messageInfo rebuilds enough of a message's metadata to reference it in
// requests to the phone.
func messageInfo(m *StoredMessage) (*types.MessageInfo, error) {
	rawChat, err := types.ParseJID(m.RawChatJID)
	if err != nil {
		return nil, err
	}
	info := &types.MessageInfo{
		MessageSource: types.MessageSource{
			Chat:     rawChat,
			IsFromMe: m.IsFromMe,
			IsGroup:  rawChat.Server == types.GroupServer,
		},
		ID:        m.ID,
		Timestamp: m.Timestamp,
	}
	if s, err := types.ParseJID(m.SenderJID); err == nil {
		info.Sender = s
	}
	return info, nil
}

// LoadOlder asks the phone for up to `count` messages before the oldest one we
// have for this chat, and waits for them to arrive. The phone must be online.
func (wa *WA) LoadOlder(ctx context.Context, chatJID string, count int, timeout time.Duration) (int, error) {
	if !wa.connected() {
		return 0, ErrNotConnected
	}
	oldest, err := wa.Store.OldestMessage(ctx, chatJID)
	if err != nil {
		return 0, err
	}
	if oldest == nil {
		return 0, fmt.Errorf("no messages cached for %s yet, so there's no anchor to page back from", chatJID)
	}
	info, err := messageInfo(oldest)
	if err != nil {
		return 0, err
	}
	ch := make(chan int, 1)
	key := info.Chat.String()
	wa.mu.Lock()
	wa.waiters[key] = append(wa.waiters[key], ch)
	wa.mu.Unlock()

	if _, err := wa.C().SendPeerMessage(ctx, wa.C().BuildHistorySyncRequest(info, count)); err != nil {
		return 0, fmt.Errorf("sending history request to phone: %w", err)
	}
	select {
	case n := <-ch:
		return n, nil
	case <-time.After(timeout):
		return 0, fmt.Errorf("phone didn't answer within %s (is it online with WhatsApp able to run in the background?)", timeout)
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// Names resolves JIDs to human-readable names.
type Names struct {
	ctx      context.Context
	wa       *WA
	contacts map[types.JID]types.ContactInfo
	push     map[string]string
	chats    map[string]string
}

func (wa *WA) Names(ctx context.Context) *Names {
	n := &Names{ctx: ctx, wa: wa, chats: map[string]string{}}
	if wa.Linked() && wa.C().Store.Contacts != nil {
		n.contacts, _ = wa.C().Store.Contacts.GetAllContacts(ctx)
	}
	n.push, _ = wa.Store.PushNames(ctx)
	if chats, err := wa.Store.Chats(ctx, false); err == nil {
		for _, c := range chats {
			n.chats[c.JID] = c.Name
		}
	}
	return n
}

func (n *Names) Get(jidStr string) string {
	jid, err := types.ParseJID(jidStr)
	if err != nil {
		return jidStr
	}
	// Messages saved before WhatsApp told us a LID's phone number: map it now.
	if jid.Server == types.HiddenUserServer && n.wa.Linked() {
		if pn := n.wa.canonical(n.ctx, jid); pn != jid {
			return n.Get(pn.String())
		}
	}
	if c, ok := n.contacts[jid]; ok {
		for _, s := range []string{c.FullName, c.FirstName, c.BusinessName, c.PushName} {
			if s != "" {
				return s
			}
		}
	}
	if s := n.chats[jidStr]; s != "" {
		return s
	}
	if s := n.push[jidStr]; s != "" {
		return s
	}
	if jid.Server == types.DefaultUserServer {
		return "+" + jid.User
	}
	return jidStr
}

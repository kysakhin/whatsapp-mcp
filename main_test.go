package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/xuri/excelize/v2"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"golang.org/x/crypto/hkdf"
	"google.golang.org/protobuf/proto"
)

const (
	me    = "15550000001@s.whatsapp.net"
	mom   = "15551234567@s.whatsapp.net"
	ravi  = "15559999999@s.whatsapp.net"
	group = "1203630000@g.us"
)

func raw(t *testing.T, m *waE2E.Message) []byte {
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func testServer(t *testing.T) *server {
	t.Helper()
	ctx := context.Background()
	wa, err := open(ctx, t.TempDir(), "ERROR")
	if err != nil {
		t.Fatal(err)
	}
	myJID, _ := types.ParseJID(me)
	wa.C().Store.ID = &myJID

	base := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)
	_ = wa.Store.UpsertChat(ctx, mom, "Mom", false, 0)
	_ = wa.Store.UpsertChat(ctx, group, "Climbing Crew", true, 0)
	poll := &waE2E.Message{PollCreationMessageV3: &waE2E.PollCreationMessage{
		Name:    proto.String("Saturday?"),
		Options: []*waE2E.PollCreationMessage_Option{{OptionName: proto.String("Yes")}, {OptionName: proto.String("No")}},
	}}
	msgs := []StoredMessage{
		{ChatJID: mom, ID: "a", RawChatJID: mom, SenderJID: mom, Timestamp: base, Text: "Did you eat?"},
		{ChatJID: mom, ID: "b", RawChatJID: mom, IsFromMe: true, Timestamp: base.Add(time.Minute), Text: "yes, biryani",
			ReplyToID: "a", ReplyToSender: mom, QuotedText: "Did you eat?"},
		{ChatJID: mom, ID: "c", RawChatJID: mom, SenderJID: mom, Timestamp: base.Add(2 * time.Minute), MediaType: "image", Text: "look"},
		{ChatJID: group, ID: "d", RawChatJID: group, SenderJID: ravi, SenderName: "Ravi", Timestamp: base.Add(time.Hour),
			Text: "Biryani after climbing? @15550000001", Mentions: []string{me}},
		{ChatJID: group, ID: "e", RawChatJID: group, SenderJID: ravi, SenderName: "Ravi", Timestamp: base.Add(2 * time.Hour),
			Text: "Saturday? [Yes / No]", MediaType: "poll", Raw: raw(t, poll)},
		{ChatJID: group, ID: "f", RawChatJID: group, SenderJID: ravi, SenderName: "Ravi", Timestamp: base.Add(3 * time.Hour),
			Text: "agreed", ReplyToID: "x", ReplyToSender: me, QuotedText: "let's go"},
	}
	if n, err := wa.Store.SaveMessages(ctx, msgs); err != nil || n != len(msgs) {
		t.Fatalf("save: n=%d err=%v", n, err)
	}
	if n, _ := wa.Store.SaveMessages(ctx, msgs); n != 0 {
		t.Fatalf("expected duplicates to be ignored, got %d new", n)
	}
	_ = wa.Store.EditMessage(ctx, mom, "b", "yes, chicken biryani")
	_ = wa.Store.SavePushName(ctx, ravi, "Ravi") // done by saveMessages in real use
	_ = wa.Store.SavePollVote(ctx, group, "e", ravi, []string{optionHash("Yes")}, base)
	_ = wa.Store.SavePollVote(ctx, group, "e", me, []string{optionHash("No")}, base)
	return &server{wa: wa}
}

func resultText(t *testing.T, r *mcp.CallToolResult, err error) string {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	return r.Content[0].(*mcp.TextContent).Text
}

func mustContain(t *testing.T, out string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(out, w) {
			t.Errorf("missing %q in:\n%s", w, out)
		}
	}
}

func TestTools(t *testing.T) {
	s := testServer(t)
	ctx := context.Background()

	r, _, err := s.listChats(ctx, nil, listChatsIn{})
	out := resultText(t, r, err)
	if !strings.Contains(out, "Climbing Crew | group") || strings.Index(out, "Climbing") > strings.Index(out, "Mom") {
		t.Errorf("list_chats wrong/unsorted:\n%s", out)
	}

	r, _, err = s.getMessages(ctx, nil, getMessagesIn{Chat: "mom"})
	out = resultText(t, r, err)
	mustContain(t, out,
		"· a] Mom: Did you eat?",
		"· b] me: yes, chicken biryani (edited)",
		`↪ replying to Mom [a]: "Did you eat?"`,
		"[image] look")
	if strings.Index(out, "Did you eat") > strings.Index(out, "look") {
		t.Errorf("get_messages not chronological:\n%s", out)
	}

	r, _, err = s.getMessages(ctx, nil, getMessagesIn{Chat: "climbing"})
	out = resultText(t, r, err)
	mustContain(t, out,
		"Ravi: Biryani after climbing? @me  ‹mentions you›",
		"votes (2 people): Yes — 1 (Ravi); No — 1 (me)",
		`↪ replying to your message [x]: "let's go"`)

	r, _, err = s.searchMessages(ctx, nil, searchMessagesIn{Query: "BIRYANI"})
	out = resultText(t, r, err)
	mustContain(t, out, "2 matches", "Climbing Crew — Ravi")

	r, _, err = s.getMessages(ctx, nil, getMessagesIn{Chat: "+1 555 123 4567", Before: "2025-03-01T10:01:30Z"})
	mustContain(t, resultText(t, r, err), "2 messages")

	if _, err := s.resolveChat(ctx, "nobody"); err == nil {
		t.Error("expected error for unknown chat")
	}

	r, _, err = s.searchContacts(ctx, nil, searchContactsIn{Query: "climb"})
	mustContain(t, resultText(t, r, err), "1203630000@g.us")

	if _, _, err := s.loadOlder(ctx, nil, loadOlderIn{Chat: "mom"}); err == nil {
		t.Error("load_older should fail without a connection")
	}
}

func TestRecent(t *testing.T) {
	s := testServer(t)
	ctx := context.Background()

	r, _, err := s.getRecent(ctx, nil, recentIn{Since: "2025-03-01"})
	out := resultText(t, r, err)
	mustContain(t, out, "6 messages in 2 chats", "=== Climbing Crew", "=== Mom")
	if strings.Index(out, "Climbing Crew") > strings.Index(out, "=== Mom") {
		t.Errorf("most recently active chat should come first:\n%s", out)
	}

	r, _, err = s.getRecent(ctx, nil, recentIn{Since: "2025-03-01", Chats: []string{"mom"}})
	mustContain(t, resultText(t, r, err), "3 messages in 1 chats")

	r, _, err = s.getRecent(ctx, nil, recentIn{Since: "2025-03-01", MentionsMe: true})
	out = resultText(t, r, err)
	mustContain(t, out, "2 messages in 1 chats", "· d]", "· f]")

	if _, _, err := s.getRecent(ctx, nil, recentIn{}); err == nil {
		t.Error("since should be required")
	}
}

func TestAttachmentNeedsRaw(t *testing.T) {
	s := testServer(t)
	_, _, err := s.getAttachment(context.Background(), nil, attachmentIn{MessageID: "c"})
	if err == nil || !strings.Contains(err.Error(), "--relink") {
		t.Errorf("expected relink hint, got %v", err)
	}
}

func TestAttachmentFromCache(t *testing.T) {
	s := testServer(t)
	ctx := context.Background()
	img := &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{
		FileName: proto.String("time table.xlsx"),
		Mimetype: proto.String("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
	}}
	m := StoredMessage{ChatJID: group, ID: "doc1", RawChatJID: group, SenderJID: ravi, Timestamp: time.Now(),
		Text: "time table.xlsx", MediaType: "document", Raw: raw(t, img)}
	if _, err := s.wa.Store.SaveMessages(ctx, []StoredMessage{m}); err != nil {
		t.Fatal(err)
	}
	// Pretend it was downloaded earlier.
	md := mediaOf(img)
	path := cachePath(s.wa.DataDir, &m, md)
	_ = os.MkdirAll(filepath.Dir(path), 0o700)
	writeXLSX(t, path)

	r, _, err := s.getAttachment(ctx, nil, attachmentIn{MessageID: "doc1"})
	mustContain(t, resultText(t, r, err), "File: time table.xlsx", "=== sheet: Sheet1", "Subject\tDate", "RL\t2025-11-20")
}

func writeXLSX(t *testing.T, path string) {
	f := excelize.NewFile()
	_ = f.SetSheetRow("Sheet1", "A1", &[]any{"Subject", "Date"})
	_ = f.SetSheetRow("Sheet1", "A2", &[]any{"RL", "2025-11-20"})
	if err := f.SaveAs(path); err != nil {
		t.Fatal(err)
	}
}

func TestReadDocuments(t *testing.T) {
	dir := t.TempDir()

	docx := filepath.Join(dir, "a.docx")
	zf, _ := os.Create(docx)
	zw := zip.NewWriter(zf)
	w, _ := zw.Create("word/document.xml")
	w.Write([]byte(`<w:document><w:body><w:p><w:r><w:t>Report front cover</w:t></w:r></w:p><w:p><w:r><w:t>Team 2 &amp; guide</w:t></w:r></w:p></w:body></w:document>`))
	zw.Close()
	zf.Close()
	r, err := ReadAttachment(&Attachment{Path: docx})
	if err != nil || !strings.Contains(r.Text, "Report front cover\nTeam 2 & guide") {
		t.Errorf("docx: %v %q", err, r)
	}

	// A text PDF, made with macOS's built-in converter.
	txt := filepath.Join(dir, "a.txt")
	os.WriteFile(txt, []byte(strings.Repeat("CIE 2 exam timetable: Reinforcement Learning on 20 November.\n", 5)), 0o600)
	pdfPath := filepath.Join(dir, "a.pdf")
	out, err := exec.Command("/usr/sbin/cupsfilter", "-m", "application/pdf", txt).Output()
	if err != nil || len(out) == 0 {
		t.Skip("cupsfilter unavailable; skipping PDF check")
	}
	os.WriteFile(pdfPath, out, 0o600)
	r, err = ReadAttachment(&Attachment{Path: pdfPath, MIMEType: "application/pdf"})
	if err != nil || !strings.Contains(r.Text, "Reinforcement") || r.Image != nil {
		t.Errorf("pdf: err=%v text=%q image=%v", err, r.Text, r.Image != nil)
	}
}

func TestMigrationFromV1(t *testing.T) {
	path := filepath.Join(t.TempDir(), "messages.db")
	db, _ := sql.Open("sqlite3", "file:"+path)
	if _, err := db.Exec(schemaV1); err != nil {
		t.Fatal(err)
	}
	db.Exec(`INSERT INTO messages (chat_jid, id, raw_chat_jid, ts, text) VALUES ('c', 'm1', 'c', 1, 'old')`)
	db.Close()

	st, err := OpenMessageStore(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	// A re-sync of the same message backfills the new fields without counting as new.
	n, err := st.SaveMessages(ctx, []StoredMessage{{ChatJID: "c", ID: "m1", RawChatJID: "c", Timestamp: time.Unix(1, 0),
		Text: "old", Raw: []byte{1}, ReplyToID: "m0", Mentions: []string{me}}})
	if err != nil || n != 0 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	m, err := st.MessageByID(ctx, "", "m1")
	if err != nil || m == nil || m.Raw == nil || m.ReplyToID != "m0" || len(m.Mentions) != 1 {
		t.Errorf("backfill failed: %+v %v", m, err)
	}
	if withRaw, total := st.BackfillStats(ctx); withRaw != 1 || total != 1 {
		t.Errorf("backfill stats %d/%d", withRaw, total)
	}
}

func TestExtractText(t *testing.T) {
	cases := []struct {
		m           *waE2E.Message
		text, media string
	}{
		{&waE2E.Message{Conversation: proto.String("hi")}, "hi", ""},
		{&waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("link")}}, "link", ""},
		{&waE2E.Message{AudioMessage: &waE2E.AudioMessage{PTT: proto.Bool(true)}}, "", "voice_note"},
		{&waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{FileName: proto.String("a.pdf")}}, "a.pdf", "document"},
		{&waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{}}, "", ""},
	}
	for _, c := range cases {
		text, media := extractText(c.m)
		if text != c.text || media != c.media {
			t.Errorf("got (%q,%q) want (%q,%q)", text, media, c.text, c.media)
		}
	}
	ci := contextInfo(&waE2E.Message{ImageMessage: &waE2E.ImageMessage{ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String("q1")}}})
	if ci.GetStanzaID() != "q1" {
		t.Error("contextInfo should find reply info inside image messages")
	}
}

func TestDecryptMedia(t *testing.T) {
	plain := []byte("hello, this is a WhatsApp attachment that spans several AES blocks")
	mediaKey := bytes.Repeat([]byte{7}, 32)
	keys := make([]byte, 112)
	io.ReadFull(hkdf.New(sha256.New, mediaKey, nil, []byte(whatsmeow.MediaDocument)), keys)
	iv, ck, mk := keys[:16], keys[16:48], keys[48:80]
	pad := aes.BlockSize - len(plain)%aes.BlockSize
	padded := append(append([]byte{}, plain...), bytes.Repeat([]byte{byte(pad)}, pad)...)
	block, _ := aes.NewCipher(ck)
	ct := make([]byte, len(padded))
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(ct, padded)
	h := hmac.New(sha256.New, mk)
	h.Write(iv)
	h.Write(ct)
	body := append(ct, h.Sum(nil)[:10]...)
	enc, file := sha256.Sum256(body), sha256.Sum256(plain)

	got, err := decryptMedia(body, mediaKey, whatsmeow.MediaDocument, enc[:], file[:])
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("decrypt: %q %v", got, err)
	}
	body[3] ^= 1
	enc2 := sha256.Sum256(body)
	if _, err := decryptMedia(body, mediaKey, whatsmeow.MediaDocument, enc2[:], file[:]); err == nil {
		t.Fatal("tampered file was accepted")
	}
}

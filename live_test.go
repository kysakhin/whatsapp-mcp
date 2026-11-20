package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestLiveDirectDownload downloads real attachments from the user's cache
// without a WhatsApp connection. Run with WHATSAPP_MCP_LIVE=id1,id2,...
func TestLiveDirectDownload(t *testing.T) {
	ids := os.Getenv("WHATSAPP_MCP_LIVE")
	if ids == "" {
		t.Skip("set WHATSAPP_MCP_LIVE to message IDs")
	}
	ctx := context.Background()
	home, _ := os.UserHomeDir()
	wa, err := open(ctx, filepath.Join(home, ".whatsapp-mcp"), "ERROR")
	if err != nil {
		t.Fatal(err)
	}
	wa.DataDir = t.TempDir()
	for _, id := range filepath.SplitList(ids) {
		m, err := wa.Store.MessageByID(ctx, "", id)
		if err != nil {
			t.Fatal(err)
		}
		att, err := wa.DownloadAttachment(ctx, m, false)
		if err != nil {
			t.Errorf("%s: %v", id, err)
			continue
		}
		r, err := ReadAttachment(att)
		if err != nil {
			t.Errorf("%s read: %v", id, err)
			continue
		}
		txt := r.Text
		if len(txt) > 300 {
			txt = txt[:300]
		}
		t.Logf("%s: %s %d bytes, image=%d bytes, text=%q note=%q", id, att.MIMEType, att.Size, len(r.Image), txt, r.Note)
	}
}

// TestLiveReupload takes the WhatsApp connection (asking Claude's server to
// step aside) and downloads expired attachments, which makes the phone re-upload them.
func TestLiveReupload(t *testing.T) {
	ids := os.Getenv("WHATSAPP_MCP_REUPLOAD")
	if ids == "" {
		t.Skip("set WHATSAPP_MCP_REUPLOAD to message IDs")
	}
	ctx := context.Background()
	home, _ := os.UserHomeDir()
	dir := filepath.Join(home, ".whatsapp-mcp")
	release, err := takeConnection(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	wa, err := open(ctx, dir, "INFO")
	if err != nil {
		t.Fatal(err)
	}
	if err := wa.C().Connect(); err != nil {
		t.Fatal(err)
	}
	defer wa.C().Disconnect()
	waitConnected(wa, 20*time.Second)
	wa.DataDir = t.TempDir()
	for _, id := range filepath.SplitList(ids) {
		m, err := wa.Store.MessageByID(ctx, "", id)
		if err != nil {
			t.Fatal(err)
		}
		att, err := wa.DownloadAttachment(ctx, m, true)
		if err != nil {
			t.Errorf("%s: %v", id, err)
			continue
		}
		r, _ := ReadAttachment(att)
		txt := r.Text
		if len(txt) > 300 {
			txt = txt[:300]
		}
		t.Logf("%s: %s %d bytes, text=%q note=%q", id, att.MIMEType, att.Size, txt, r.Note)
	}
}

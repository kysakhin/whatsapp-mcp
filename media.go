package main

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"fmt"
	"html"
	"io"
	"mime"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/ledongthuc/pdf"
	"github.com/xuri/excelize/v2"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// Attachment is a downloaded media file.
type Attachment struct {
	Path     string
	MIMEType string
	FileName string
	Size     int64
}

// media describes the downloadable part of a message.
type media struct {
	msg      whatsmeow.DownloadableMessage
	mimeType string
	fileName string
	setPath  func(string) // updates the direct path after the phone re-uploads
}

func mediaOf(m *waE2E.Message) *media {
	switch {
	case m.GetImageMessage() != nil:
		x := m.GetImageMessage()
		return &media{x, x.GetMimetype(), "", func(p string) { x.DirectPath = proto.String(p) }}
	case m.GetVideoMessage() != nil:
		x := m.GetVideoMessage()
		return &media{x, x.GetMimetype(), "", func(p string) { x.DirectPath = proto.String(p) }}
	case m.GetPtvMessage() != nil:
		x := m.GetPtvMessage()
		return &media{x, x.GetMimetype(), "", func(p string) { x.DirectPath = proto.String(p) }}
	case m.GetAudioMessage() != nil:
		x := m.GetAudioMessage()
		return &media{x, x.GetMimetype(), "", func(p string) { x.DirectPath = proto.String(p) }}
	case m.GetDocumentMessage() != nil:
		x := m.GetDocumentMessage()
		return &media{x, x.GetMimetype(), x.GetFileName(), func(p string) { x.DirectPath = proto.String(p) }}
	case m.GetStickerMessage() != nil:
		x := m.GetStickerMessage()
		return &media{x, x.GetMimetype(), "", func(p string) { x.DirectPath = proto.String(p) }}
	}
	return nil
}

var unsafeChars = regexp.MustCompile(`[^\w.\- ]+`)

func cachePath(dataDir string, m *StoredMessage, md *media) string {
	name := m.ID
	if md.fileName != "" {
		name += "_" + unsafeChars.ReplaceAllString(md.fileName, "_")
	} else if exts, _ := mime.ExtensionsByType(strings.Split(md.mimeType, ";")[0]); len(exts) > 0 {
		name += pickExt(md.mimeType, exts)
	}
	return filepath.Join(dataDir, "media", name)
}

func pickExt(mimeType string, exts []string) string {
	pref := map[string]string{"image/jpeg": ".jpg", "audio/ogg": ".ogg", "video/mp4": ".mp4", "image/webp": ".webp"}
	if e, ok := pref[strings.Split(mimeType, ";")[0]]; ok {
		return e
	}
	sort.Strings(exts)
	return exts[0]
}

// DownloadAttachment returns the attachment of a cached message, downloading
// it if needed. If WhatsApp's servers no longer have the file, it asks the
// phone to upload it again.
func (wa *WA) DownloadAttachment(ctx context.Context, m *StoredMessage, canConnect bool) (*Attachment, error) {
	if m.Raw == nil {
		return nil, errors.New("this message was cached before attachments were supported; run `whatsapp-mcp login --relink` once to re-sync history with attachment info")
	}
	var msg waE2E.Message
	if err := proto.Unmarshal(m.Raw, &msg); err != nil {
		return nil, err
	}
	md := mediaOf(&msg)
	if md == nil {
		return nil, fmt.Errorf("message %s has no downloadable attachment (type: %s)", m.ID, orNone(m.MediaType))
	}
	path := cachePath(wa.DataDir, m, md)
	att := &Attachment{Path: path, MIMEType: md.mimeType, FileName: md.fileName}
	if st, err := os.Stat(path); err == nil {
		att.Size = st.Size()
		return att, nil
	}
	var data []byte
	var err error
	if !canConnect || !wa.connected() {
		// Another process holds the WhatsApp connection; fetch from the CDN directly.
		data, err = downloadDirect(ctx, md.msg)
		if err != nil {
			if isGone(err) {
				return nil, errors.New("the file has expired on WhatsApp's servers, and asking the phone to re-upload it needs the WhatsApp connection, which another whatsapp-mcp process (e.g. another Claude window) is holding; try again from that one, or close it")
			}
			return nil, fmt.Errorf("downloading: %w", err)
		}
		return att, wa.saveAttachment(att, data)
	}
	data, err = wa.C().Download(ctx, md.msg)
	if err != nil && isGone(err) {
		wa.log.Infof("media for %s expired on server; asking phone to re-upload", m.ID)
		if err := wa.requestReupload(ctx, m, md); err != nil {
			return nil, err
		}
		data, err = wa.C().Download(ctx, md.msg)
		if errors.Is(err, whatsmeow.ErrInvalidMediaEncSHA256) {
			return nil, errors.New("the phone re-uploaded this file, but encrypted with a key this linked device doesn't have, so it can't be read here; open it on the phone instead")
		}
	}
	if err != nil {
		return nil, fmt.Errorf("downloading: %w", err)
	}
	return att, wa.saveAttachment(att, data)
}

func (wa *WA) saveAttachment(att *Attachment, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(att.Path), 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(att.Path, data, 0o600); err != nil {
		return err
	}
	att.Size = int64(len(data))
	return nil
}

func isGone(err error) bool {
	return errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith403) ||
		errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith404) ||
		errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith410) ||
		errors.Is(err, whatsmeow.ErrNoURLPresent)
}

func (wa *WA) requestReupload(ctx context.Context, m *StoredMessage, md *media) error {
	info, err := messageInfo(m)
	if err != nil {
		return err
	}
	ch := make(chan *events.MediaRetry, 1)
	wa.mu.Lock()
	wa.retryWaiters[m.ID] = ch
	wa.mu.Unlock()
	defer func() {
		wa.mu.Lock()
		delete(wa.retryWaiters, m.ID)
		wa.mu.Unlock()
	}()
	if err := wa.C().SendMediaRetryReceipt(ctx, info, md.msg.GetMediaKey()); err != nil {
		return fmt.Errorf("asking phone to re-upload: %w", err)
	}
	var evt *events.MediaRetry
	select {
	case evt = <-ch:
	case <-time.After(60 * time.Second):
		return errors.New("the file has expired on WhatsApp's servers and the phone didn't re-upload it within 60s (is the phone online?)")
	case <-ctx.Done():
		return ctx.Err()
	}
	if evt.Error != nil {
		return fmt.Errorf("phone couldn't re-upload the file (code %d); it's probably been deleted from the phone", evt.Error.Code)
	}
	res, err := whatsmeow.DecryptMediaRetryNotification(evt, md.msg.GetMediaKey())
	if err != nil {
		return fmt.Errorf("decrypting re-upload response: %w", err)
	}
	if res.GetResult() != waMmsRetry.MediaRetryNotification_SUCCESS {
		return fmt.Errorf("phone couldn't re-upload the file (%s); it's probably no longer on the phone", res.GetResult())
	}
	md.setPath(res.GetDirectPath())
	return nil
}

func orNone(s string) string {
	if s == "" {
		return "text"
	}
	return s
}

const maxText = 60000

// Readable is what we hand Claude for an attachment: text and/or an image.
type Readable struct {
	Text      string
	Image     []byte
	ImageMIME string
	Note      string
}

var claudeImageTypes = map[string]bool{"image/jpeg": true, "image/png": true, "image/gif": true, "image/webp": true}

const maxImageBytes = 4_500_000

// ReadAttachment turns a downloaded file into text or an image Claude can read.
func ReadAttachment(att *Attachment) (*Readable, error) {
	mt := strings.ToLower(strings.TrimSpace(strings.Split(att.MIMEType, ";")[0]))
	ext := strings.ToLower(filepath.Ext(att.Path))
	switch {
	case claudeImageTypes[mt]:
		return readImage(att.Path, mt)
	case mt == "application/pdf" || ext == ".pdf":
		return readPDF(att.Path)
	case ext == ".xlsx" || ext == ".xlsm" || mt == "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet":
		return readXLSX(att.Path)
	case ext == ".docx" || mt == "application/vnd.openxmlformats-officedocument.wordprocessingml.document":
		return readOOXML(att.Path, `^word/document\.xml$`, "w:p")
	case ext == ".pptx" || mt == "application/vnd.openxmlformats-officedocument.presentationml.presentation":
		return readOOXML(att.Path, `^ppt/slides/slide\d+\.xml$`, "a:p")
	case strings.HasPrefix(mt, "text/") || ext == ".csv" || ext == ".txt" || ext == ".md" || ext == ".json":
		b, err := os.ReadFile(att.Path)
		if err != nil {
			return nil, err
		}
		return &Readable{Text: truncate(string(b))}, nil
	case strings.HasPrefix(mt, "image/"), ext == ".heic":
		// Other image formats: let macOS convert to JPEG.
		return convertWithSips(att.Path, "jpeg", "")
	}
	return &Readable{Note: fmt.Sprintf("This is a %s file; its contents can't be read as text or an image. It's saved locally.", orUnknown(mt))}, nil
}

func orUnknown(s string) string {
	if s == "" {
		return "unknown-type"
	}
	return s
}

func readImage(path, mt string) (*Readable, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(b) > maxImageBytes {
		return convertWithSips(path, "jpeg", "2000")
	}
	return &Readable{Image: b, ImageMIME: mt}, nil
}

// convertWithSips uses macOS's built-in image tool (also renders a PDF's first page).
func convertWithSips(path, format, maxDim string) (*Readable, error) {
	out := path + ".converted." + format
	if _, err := os.Stat(out); err != nil {
		args := []string{"-s", "format", format}
		if maxDim != "" {
			args = append(args, "-Z", maxDim)
		}
		args = append(args, path, "--out", out)
		if b, err := exec.Command("/usr/bin/sips", args...).CombinedOutput(); err != nil {
			return nil, fmt.Errorf("converting image: %v: %s", err, b)
		}
	}
	b, err := os.ReadFile(out)
	if err != nil {
		return nil, err
	}
	if len(b) > maxImageBytes && maxDim == "" {
		os.Remove(out)
		return convertWithSips(path, format, "2000")
	}
	return &Readable{Image: b, ImageMIME: "image/" + format}, nil
}

func readPDF(path string) (*Readable, error) {
	f, r, err := pdf.Open(path)
	if err != nil {
		return nil, fmt.Errorf("opening PDF: %w", err)
	}
	defer f.Close()
	pages := r.NumPage()
	var b strings.Builder
	for i := 1; i <= pages; i++ {
		p := r.Page(i)
		if p.V.IsNull() {
			continue
		}
		rows, err := p.GetTextByRow()
		if err != nil {
			continue
		}
		fmt.Fprintf(&b, "--- page %d ---\n", i)
		for _, row := range rows {
			var line []string
			for _, w := range row.Content {
				line = append(line, w.S)
			}
			b.WriteString(strings.Join(line, " "))
			b.WriteByte('\n')
		}
	}
	text := strings.TrimSpace(b.String())
	letters := len(regexp.MustCompile(`[\p{L}\p{N}]`).FindAllString(text, -1))
	if letters < 40*max(pages, 1) {
		// Probably a scan: show the first page as an image instead.
		img, err := convertWithSips(path, "png", "2000")
		if err != nil {
			return &Readable{Text: truncate(text), Note: "This PDF has little or no extractable text (probably scanned)."}, nil
		}
		img.Text = truncate(text)
		img.Note = fmt.Sprintf("This PDF (%d pages) looks scanned, so here is page 1 as an image; other pages can't be shown.", pages)
		return img, nil
	}
	return &Readable{Text: truncate(text), Note: fmt.Sprintf("PDF, %d pages.", pages)}, nil
}

func readXLSX(path string) (*Readable, error) {
	f, err := excelize.OpenFile(path)
	if err != nil {
		return nil, fmt.Errorf("opening spreadsheet: %w", err)
	}
	defer f.Close()
	var b strings.Builder
	for _, sheet := range f.GetSheetList() {
		rows, err := f.GetRows(sheet)
		if err != nil {
			continue
		}
		fmt.Fprintf(&b, "=== sheet: %s (%d rows) ===\n", sheet, len(rows))
		for _, row := range rows {
			b.WriteString(strings.Join(row, "\t"))
			b.WriteByte('\n')
		}
	}
	return &Readable{Text: truncate(b.String()), Note: "Spreadsheet, tab-separated."}, nil
}

var xmlTag = regexp.MustCompile(`<[^>]+>`)

// readOOXML pulls text out of Word/PowerPoint files (zipped XML).
func readOOXML(path, partPattern, paragraphTag string) (*Readable, error) {
	z, err := zip.OpenReader(path)
	if err != nil {
		return nil, fmt.Errorf("opening document: %w", err)
	}
	defer z.Close()
	re := regexp.MustCompile(partPattern)
	var parts []*zip.File
	for _, f := range z.File {
		if re.MatchString(f.Name) {
			parts = append(parts, f)
		}
	}
	sort.Slice(parts, func(i, j int) bool { return naturalLess(parts[i].Name, parts[j].Name) })
	var b strings.Builder
	for i, f := range parts {
		rc, err := f.Open()
		if err != nil {
			continue
		}
		data, _ := io.ReadAll(rc)
		rc.Close()
		if len(parts) > 1 {
			fmt.Fprintf(&b, "--- slide %d ---\n", i+1)
		}
		s := strings.ReplaceAll(string(data), "</"+paragraphTag+">", "\n")
		s = strings.ReplaceAll(s, "<w:tab/>", "\t")
		s = html.UnescapeString(xmlTag.ReplaceAllString(s, ""))
		b.WriteString(collapseBlank(s))
	}
	return &Readable{Text: truncate(b.String())}, nil
}

var digitsRe = regexp.MustCompile(`\d+`)

func naturalLess(a, b string) bool {
	pad := func(s string) string {
		return digitsRe.ReplaceAllStringFunc(s, func(d string) string { return fmt.Sprintf("%08s", d) })
	}
	return pad(a) < pad(b)
}

func collapseBlank(s string) string {
	var out bytes.Buffer
	blank := 0
	for _, line := range strings.Split(s, "\n") {
		if strings.TrimSpace(line) == "" {
			if blank++; blank > 1 {
				continue
			}
		} else {
			blank = 0
		}
		out.WriteString(line)
		out.WriteByte('\n')
	}
	return out.String()
}

func truncate(s string) string {
	if len(s) <= maxText {
		return s
	}
	return s[:maxText] + fmt.Sprintf("\n…[truncated: %d more characters; the full file is saved locally]", len(s)-maxText)
}

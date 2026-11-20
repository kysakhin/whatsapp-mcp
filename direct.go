package main

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"go.mau.fi/whatsmeow"
	"golang.org/x/crypto/hkdf"
)

// mediaHost is WhatsApp's default media CDN. whatsmeow normally asks the
// server for a host list first, which needs a live connection. Only one
// process may hold that connection, so the others download straight from
// here and decrypt the file themselves.
const mediaHost = "mmg.whatsapp.net"

var mmsTypes = map[whatsmeow.MediaType]string{
	whatsmeow.MediaImage:    "image",
	whatsmeow.MediaVideo:    "video",
	whatsmeow.MediaAudio:    "audio",
	whatsmeow.MediaDocument: "document",
}

// downloadDirect fetches and decrypts an attachment without a WhatsApp
// connection. It returns whatsmeow's 403/404/410 errors when the file has expired.
func downloadDirect(ctx context.Context, msg whatsmeow.DownloadableMessage) ([]byte, error) {
	mt := whatsmeow.GetMediaType(msg)
	mms, ok := mmsTypes[mt]
	if !ok {
		return nil, fmt.Errorf("unsupported media type %q", mt)
	}
	path := msg.GetDirectPath()
	if !strings.HasPrefix(path, "/") {
		return nil, whatsmeow.ErrNoURLPresent
	}
	encHash, fileHash, key := msg.GetFileEncSHA256(), msg.GetFileSHA256(), msg.GetMediaKey()
	if len(key) == 0 || len(encHash) != 32 || len(fileHash) != 32 {
		return nil, errors.New("attachment is missing its encryption details")
	}

	url := fmt.Sprintf("https://%s%s&hash=%s&mms-type=%s&__wa-mms=", mediaHost, path, base64.URLEncoding.EncodeToString(encHash), mms)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Origin", "https://web.whatsapp.com")
	req.Header.Set("Referer", "https://web.whatsapp.com/")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusForbidden:
		return nil, whatsmeow.ErrMediaDownloadFailedWith403
	case http.StatusNotFound:
		return nil, whatsmeow.ErrMediaDownloadFailedWith404
	case http.StatusGone:
		return nil, whatsmeow.ErrMediaDownloadFailedWith410
	default:
		return nil, fmt.Errorf("media download failed with HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return decryptMedia(body, key, mt, encHash, fileHash)
}

// decryptMedia undoes WhatsApp's media encryption: the file is
// AES-256-CBC(plaintext) followed by a 10-byte truncated HMAC-SHA256, with
// keys derived from the message's media key using HKDF.
func decryptMedia(body, mediaKey []byte, mt whatsmeow.MediaType, encHash, fileHash []byte) ([]byte, error) {
	if s := sha256.Sum256(body); !hmac.Equal(s[:], encHash) {
		return nil, errors.New("downloaded file doesn't match its checksum")
	}
	if len(body) < 10+aes.BlockSize {
		return nil, errors.New("downloaded file is too short")
	}
	keys := make([]byte, 112)
	if _, err := io.ReadFull(hkdf.New(sha256.New, mediaKey, nil, []byte(mt)), keys); err != nil {
		return nil, err
	}
	iv, cipherKey, macKey := keys[:16], keys[16:48], keys[48:80]
	ciphertext, mac := body[:len(body)-10], body[len(body)-10:]

	h := hmac.New(sha256.New, macKey)
	h.Write(iv)
	h.Write(ciphertext)
	if !hmac.Equal(h.Sum(nil)[:10], mac) {
		return nil, errors.New("attachment failed its integrity check")
	}
	if len(ciphertext)%aes.BlockSize != 0 {
		return nil, errors.New("attachment has an invalid length")
	}
	block, err := aes.NewCipher(cipherKey)
	if err != nil {
		return nil, err
	}
	plain := make([]byte, len(ciphertext))
	cipher.NewCBCDecrypter(block, iv).CryptBlocks(plain, ciphertext)
	pad := int(plain[len(plain)-1])
	if pad == 0 || pad > aes.BlockSize || pad > len(plain) {
		return nil, errors.New("attachment has invalid padding")
	}
	plain = plain[:len(plain)-pad]
	if s := sha256.Sum256(plain); !hmac.Equal(s[:], fileHash) {
		return nil, errors.New("decrypted file doesn't match its checksum")
	}
	return plain, nil
}

package main

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	app "go.mau.fi/whatsmeow/proto/waConsumerApplication"
	"go.mau.fi/whatsmeow/proto/waMediaTransport"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	"go.mau.fi/mautrix-meta/pkg/messagix/useragent"
)

// Pictures, videos, voice messages and files that somebody sent you. The app gets a ticket for each one and
// asks with it when you look. Normal ones lie on Meta's picture servers, encrypted ones are opened here.

const biggest = 300 << 20

type ticket struct {
	URL  string `json:"u,omitempty"`
	Key  []byte `json:"k,omitempty"` // encrypted: where it is and how to open it
	Type string `json:"t,omitempty"`
	Mime string `json:"m,omitempty"`
}

func (t ticket) String() string {
	body, _ := json.Marshal(t)
	return base64.RawURLEncoding.EncodeToString(body)
}

func readTicket(s string) (t ticket, err error) {
	body, err := base64.RawURLEncoding.DecodeString(s)
	if err == nil {
		err = json.Unmarshal(body, &t)
	}
	return
}

// theirs: only Meta's own picture servers are ever asked.
func theirs(u *url.URL) bool {
	if u == nil || u.Scheme != "https" || u.Port() != "" || u.User != nil {
		return false
	}
	for _, home := range []string{".fbcdn.net", ".cdninstagram.com", ".fbsbx.com"} {
		if strings.HasSuffix(u.Hostname(), home) {
			return true
		}
	}
	return false
}

func good(address string) bool {
	u, err := url.Parse(address)
	return err == nil && theirs(u)
}

func firstGood(all ...string) string {
	for _, a := range all {
		if good(a) {
			return a
		}
	}
	return ""
}

var carrier = &http.Client{CheckRedirect: func(r *http.Request, via []*http.Request) error {
	if len(via) > 4 || !theirs(r.URL) {
		return errors.New("sent somewhere else")
	}
	return nil
}}

var errGone = errors.New("the file is not there any more")

// load puts a file into the folder both programs share.
func load(ctx context.Context, t ticket, sealed func(context.Context) (*whatsmeow.Client, error), folder string) (place, mime string, err error) {
	var from io.Reader
	if mime = t.Mime; t.URL != "" {
		if !good(t.URL) {
			return "", "", errGone
		}
		r, err := http.NewRequestWithContext(ctx, http.MethodGet, t.URL, nil)
		if err != nil {
			return "", "", err
		}
		r.Header.Set("User-Agent", useragent.UserAgent)
		r.Header.Set("Accept", "*/*")
		answer, err := carrier.Do(r)
		if err != nil {
			return "", "", err
		}
		defer answer.Body.Close()
		if answer.StatusCode != http.StatusOK { // the addresses run out after some days
			return "", "", fmt.Errorf("%w (%d)", errGone, answer.StatusCode)
		}
		from, mime = answer.Body, cmp.Or(strings.TrimSpace(strings.Split(answer.Header.Get("Content-Type"), ";")[0]), mime)
	} else {
		where := &waMediaTransport.WAMediaTransport_Integral{}
		if len(t.Key) == 0 || proto.Unmarshal(t.Key, where) != nil {
			return "", "", errGone
		}
		cli, err := sealed(ctx)
		if err != nil {
			return "", "", err
		}
		body, err := cli.DownloadFB(ctx, where, whatsmeow.MediaType(t.Type))
		if err != nil {
			return "", "", fmt.Errorf("%w: %w", errGone, err)
		}
		from = strings.NewReader(string(body))
	}
	f, err := os.CreateTemp(folder, "got-*")
	if err != nil {
		return "", "", err
	}
	n, err := io.Copy(f, io.LimitReader(from, biggest+1))
	if shut := f.Close(); err == nil {
		err = shut
	}
	if err == nil && (n == 0 || n > biggest) {
		err = errGone
	}
	if err != nil {
		_ = os.Remove(f.Name())
		return "", "", err
	}
	return f.Name(), mime, nil
}

func (m *messenger) load(ctx context.Context, t ticket, folder string) (string, string, error) {
	return load(ctx, t, m.ready, folder)
}

func (g *instagram) load(ctx context.Context, t ticket, folder string) (string, string, error) {
	return load(ctx, t, nil, folder)
}

// one is a file for the app, or nothing if we cannot get it.
func one(kind, address, preview, mime string, more news) []news {
	if address == "" {
		return nil
	}
	n := news{"type": kind, "token": ticket{URL: address, Mime: mime}.String(), "mime": mime}
	if preview != "" && preview != address {
		n["preview"] = ticket{URL: preview}.String()
	}
	for k, v := range more {
		n[k] = v
	}
	return []news{n}
}

// files are the pictures and files of a normal message.
func files(w *table.WrappedMessage) (all []news) {
	for _, a := range w.BlobAttachments {
		more := news{"name": a.Filename, "size": a.Filesize, "w": a.PreviewWidth, "h": a.PreviewHeight, "seconds": float64(a.PlayableDurationMs) / 1000}
		still, mime := firstGood(a.PreviewUrlLarge, a.PreviewUrl, a.PreviewUrlFallback), cmp.Or(a.PlayableUrlMimeType, a.AttachmentMimeType)
		file := firstGood(a.PlayableUrl, a.PlayableUrlFallback)
		switch a.AttachmentType {
		case table.AttachmentTypeImage:
			all = append(all, one("photo", cmp.Or(file, still), still, cmp.Or(mime, a.PreviewUrlMimeType, "image/jpeg"), more)...)
		case table.AttachmentTypeAnimatedImage:
			all = append(all, one("gif", cmp.Or(file, still), "", cmp.Or(mime, "image/gif"), more)...)
		case table.AttachmentTypeVideo:
			all = append(all, one("video", file, still, cmp.Or(mime, "video/mp4"), more)...)
		case table.AttachmentTypeAudio, table.AttachmentTypeSoundBite:
			all = append(all, one("voice", file, "", cmp.Or(mime, "audio/mp4"), more)...)
		case table.AttachmentTypeFile:
			all = append(all, one("file", file, "", cmp.Or(mime, "application/octet-stream"), more)...)
		}
	}
	for _, s := range w.Stickers {
		all = append(all, one("sticker", firstGood(s.ImageUrl, s.PlayableUrl, s.PreviewUrl, s.ImageUrlFallback, s.PreviewUrlFallback), "", cmp.Or(s.ImageUrlMimeType, s.PreviewUrlMimeType, "image/png"), news{"w": s.PreviewWidth, "h": s.PreviewHeight})...)
	}
	return
}

// views are the same for Instagram.
func views(content any) (all []news) {
	some := func(list []*slidetypes.Attachment, video bool) {
		for _, a := range list {
			file, still, more := firstGood(a.AttachmentCDNURL, a.AttachmentCDNFallbackURL), firstGood(a.PreviewCDNURL, a.PreviewCDNFallbackURL), news{"w": a.PreviewWidth, "h": a.PreviewHeight}
			if video || a.DashManifest != "" || strings.Contains(a.Typename, "Video") {
				all = append(all, one("video", file, still, "video/mp4", more)...)
			} else {
				all = append(all, one("photo", cmp.Or(file, still), still, "image/jpeg", more)...)
			}
		}
	}
	switch c := content.(type) {
	case *slidetypes.MessageContentImage:
		some(c.Attachments, false)
	case *slidetypes.MessageContentVideo:
		some(c.Videos, true)
	case *slidetypes.MessageContentMultiMedia:
		some(c.Attachments, false)
	case *slidetypes.MessageContentAudio:
		for _, a := range c.AudioAttachments {
			all = append(all, one("voice", firstGood(a.AttachmentCDNURL), "", "audio/mp4", news{"seconds": float64(a.PlayableDurationMS) / 1000})...)
		}
	case *slidetypes.MessageContentAnimatedMedia:
		for _, a := range c.AnimatedMedia {
			kind := "gif"
			if a.IsSticker {
				kind = "sticker"
			}
			all = append(all, one(kind, firstGood(a.AttachmentWebpURL, a.PreviewCDNURL), "", "image/webp", news{"w": a.PreviewWidth, "h": a.PreviewHeight})...)
		}
	case *slidetypes.MessageContentSticker:
		all = one("sticker", firstGood(c.PreviewURL), "", "image/png", news{"w": c.PreviewWidth, "h": c.PreviewHeight})
	}
	return
}

// locked are the files of an encrypted message.
func locked(what any) []news {
	pack := func(kind string, open whatsmeow.MediaType, t *waMediaTransport.WAMediaTransport, more news) []news {
		key, err := proto.Marshal(t.GetIntegral())
		if size := t.GetAncillary().GetFileLength(); err != nil || len(t.GetIntegral().GetMediaKey()) == 0 || size > biggest {
			return nil
		}
		mime := t.GetAncillary().GetMimetype()
		more["type"], more["mime"], more["size"] = kind, mime, t.GetAncillary().GetFileLength()
		more["token"] = ticket{Key: key, Type: string(open), Mime: mime}.String()
		return []news{more}
	}
	switch c := what.(type) {
	case *app.ConsumerApplication_ImageMessage:
		if x, err := c.Decode(); err == nil {
			return pack("photo", whatsmeow.MediaImage, x.GetIntegral().GetTransport(), news{"w": x.GetAncillary().GetWidth(), "h": x.GetAncillary().GetHeight()})
		}
	case *app.ConsumerApplication_StickerMessage:
		if x, err := c.Decode(); err == nil {
			return pack("sticker", whatsmeow.MediaImage, x.GetIntegral().GetTransport(), news{"w": x.GetAncillary().GetWidth(), "h": x.GetAncillary().GetHeight()})
		}
	case *app.ConsumerApplication_VideoMessage:
		if x, err := c.Decode(); err == nil {
			kind := "video"
			if x.GetAncillary().GetGifPlayback() {
				kind = "gif"
			}
			return pack(kind, whatsmeow.MediaVideo, x.GetIntegral().GetTransport(), news{"w": x.GetAncillary().GetWidth(), "h": x.GetAncillary().GetHeight(), "seconds": x.GetAncillary().GetSeconds()})
		}
	case *app.ConsumerApplication_AudioMessage:
		if x, err := c.Decode(); err == nil {
			return pack("voice", whatsmeow.MediaAudio, x.GetIntegral().GetTransport(), news{"seconds": x.GetAncillary().GetSeconds()})
		}
	case *app.ConsumerApplication_DocumentMessage:
		if x, err := c.Decode(); err == nil {
			return pack("file", whatsmeow.MediaDocument, x.GetIntegral().GetTransport(), news{"name": c.GetFileName()})
		}
	}
	return nil
}

// face gives the ticket for somebody's picture. Its address changes all the time although the picture does not,
// so the old ticket stays as long as it is the same picture and still works.
func (b *book) face(who, address string) string {
	u, err := url.Parse(address)
	if err != nil || !theirs(u) {
		return ""
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if old, err := url.Parse(b.faces[who]); err == nil && old.Path == u.Path && !past(old) {
		return ticket{URL: b.faces[who]}.String()
	}
	b.faces[who] = address
	b.put("face", who, address)
	return ticket{URL: address}.String()
}

// past: these addresses say themselves when they stop working.
func past(u *url.URL) bool {
	end, err := strconv.ParseInt(u.Query().Get("oe"), 16, 64)
	return err != nil || time.Until(time.Unix(end, 0)) < time.Hour
}

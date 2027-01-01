package main

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/color"
	"image/jpeg"
	_ "image/png"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

const biggest = 2_000_000_000

var inMemory int64 = 100 << 20 // anything bigger is sent as a document, straight from the disk

var (
	errTooBig      = errors.New("the file is too big")
	errNoFile      = errors.New("the file cannot be read")
	errStickerText = errors.New("a sticker with words")
)

// post sends one message after the other, so they arrive in the order they were written.
func (a *account) post() {
	for {
		select {
		case o := <-a.outbox:
			if o.Do == "react" {
				a.react(o)
			} else if o.Do == "edit" || o.Do == "delete" {
				a.alter(o)
			} else if size, err := a.size(o.File); err == nil && size > inMemory {
				go a.send(o) // this takes long. What you write in the meantime does not wait for it
			} else {
				a.send(o)
			}
		case <-a.life.Done():
			for {
				select {
				case o := <-a.outbox:
					if o.Do == "send" {
						a.sent(o, whatsmeow.SendResponse{}, errOffline)
					}
				default:
					return
				}
			}
		}
	}
}

func (a *account) send(o order) {
	to, err := types.ParseJID(o.Chat)
	if err == nil && strings.TrimSpace(o.Text) == "" && o.File == nil {
		err = errors.New("nothing to send")
	}
	if err == nil && !a.cli.IsLoggedIn() {
		err = errOffline
	}
	var message *waE2E.Message
	if err == nil {
		message, err = a.build(o, a.answering(to, o.Reply, a.timer(to))) // where messages disappear, this one has to as well
	}
	if err != nil {
		a.sent(o, whatsmeow.SendResponse{}, err)
		return
	}
	done, err := a.cli.SendMessage(a.life, to, message, whatsmeow.SendRequestExtra{Timeout: 30 * time.Second, CheckPermissions: true})
	a.sent(o, done, err)
}

// answering adds the message this one belongs to.
func (a *account) answering(chat types.JID, q *quote, timer *waE2E.ContextInfo) *waE2E.ContextInfo {
	if q == nil || q.ID == "" {
		return timer
	}
	c := &waE2E.ContextInfo{}
	if timer != nil {
		c = proto.Clone(timer).(*waE2E.ContextInfo)
	}
	words := first(q.Text, "…")
	c.StanzaID, c.Participant, c.QuotedMessage = &q.ID, proto.String(a.writer(chat, q.spot).String()), &waE2E.Message{Conversation: &words}
	return c
}

// writer is who wrote a message, under the address this chat uses.
func (a *account) writer(chat types.JID, m spot) types.JID {
	at := a.away(chat)[0]
	lid := at.Server == types.HiddenUserServer
	if chat.Server == types.GroupServer {
		g := a.askGroup(chat, false)
		lid = g != nil && g.AddressingMode == types.AddressingModeLID
	}
	who, err := types.ParseJID(m.Who)
	switch {
	case m.Mine && lid && !a.cli.Store.GetLID().IsEmpty():
		return a.cli.Store.GetLID().ToNonAD()
	case m.Mine:
		return a.me()
	case chat.Server != types.GroupServer || err != nil:
		return at
	case lid && who.Server == types.DefaultUserServer:
		if hidden, err := a.cli.Store.LIDs.GetLIDForPN(a.life, who); err == nil && !hidden.IsEmpty() {
			return hidden
		}
	}
	return who
}

// react puts an emoji on a message, or takes it back.
func (a *account) react(o order) {
	to, err := types.ParseJID(o.Chat)
	if err == nil && o.ID == "" {
		err = errors.New("no message")
	}
	if err == nil && !a.cli.IsLoggedIn() {
		err = errOffline
	}
	if err == nil {
		at := to
		if to.Server != types.GroupServer {
			at = a.away(to)[0]
		}
		_, err = a.cli.SendMessage(a.life, to, a.cli.BuildReaction(at, a.writer(to, o.spot), o.ID, o.Emoji), whatsmeow.SendRequestExtra{Timeout: 30 * time.Second, CheckPermissions: true})
	}
	if err != nil {
		a.e.say(news{"on": "error", "what": "react", "chat": o.Chat, "error": plain(err), "detail": err.Error()})
		return
	}
	a.e.say(news{"on": "reaction", "id": o.ID, "chat": o.Chat, "who": a.me().String(), "from": a.myName(), "mine": true, "emoji": o.Emoji})
}

// alter changes the words of a message of mine, or takes it back for everybody. WhatsApp decides how long that works.
func (a *account) alter(o order) {
	to, err := types.ParseJID(o.Chat)
	if err == nil && (o.ID == "" || o.Do == "edit" && strings.TrimSpace(o.Text) == "") {
		err = errors.New("nothing to change")
	}
	if err == nil && !a.cli.IsLoggedIn() {
		err = errOffline
	}
	if err == nil {
		at := to
		if to.Server != types.GroupServer {
			at = a.away(to)[0]
		}
		m := a.cli.BuildRevoke(at, types.EmptyJID, o.ID)
		if o.Do == "edit" {
			m = a.cli.BuildEdit(at, o.ID, &waE2E.Message{Conversation: new(o.Text)})
		}
		_, err = a.cli.SendMessage(a.life, to, m, whatsmeow.SendRequestExtra{Timeout: 30 * time.Second, CheckPermissions: true})
	}
	if err != nil {
		a.e.say(news{"on": "error", "what": o.Do, "chat": o.Chat, "error": plain(err), "detail": err.Error()})
		return
	}
	n := news{"on": "edit", "id": o.ID, "chat": o.Chat, "mine": true}
	if o.Do == "edit" {
		n["text"] = o.Text
	} else {
		n["deleted"] = true
	}
	a.e.say(n)
}

func (a *account) sent(o order, done whatsmeow.SendResponse, err error) {
	if err == nil {
		a.e.say(news{"on": "sent", "ref": o.Ref, "id": done.ID, "time": done.Timestamp.UnixMilli(), "sealed": true})
		return
	}
	n := news{"on": "sent", "ref": o.Ref, "error": plain(err), "detail": err.Error()}
	if done.ID != "" && (errors.Is(err, whatsmeow.ErrMessageTimedOut) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errors.As(err, new(*whatsmeow.DisconnectedError))) {
		n["unsure"] = true
	}
	a.e.say(n)
}

func (a *account) build(o order, timer *waE2E.ContextInfo) (*waE2E.Message, error) {
	if o.File == nil {
		if timer == nil {
			return &waE2E.Message{Conversation: &o.Text}, nil
		}
		return &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: &o.Text, ContextInfo: timer}}, nil
	}
	f := o.File
	if size, err := a.size(f); err == nil && size > inMemory {
		return a.buildBig(o, size, timer)
	}
	b, err := a.load(f)
	if err != nil {
		return nil, err
	}
	var caption *string
	if strings.TrimSpace(o.Text) != "" {
		caption = &o.Text
	}
	class, mime := whatsmeow.MediaDocument, strings.ToLower(f.Mime)
	switch {
	case mime == "image/jpeg", mime == "image/png", mime == "image/webp":
		class = whatsmeow.MediaImage
	case mime == "video/mp4":
		class = whatsmeow.MediaVideo
	case strings.HasPrefix(mime, "audio/") && caption == nil:
		class = whatsmeow.MediaAudio
	}
	if mime == "image/webp" && caption != nil {
		return nil, errStickerText
	}
	if f.Voice && class == whatsmeow.MediaAudio {
		mime = "audio/ogg; codecs=opus" // phones only play it as a voice note when it says so
	}
	up, err := a.cli.Upload(a.life, b, class)
	if err != nil {
		return nil, err
	}
	now := proto.Int64(time.Now().Unix())
	switch class {
	case whatsmeow.MediaImage:
		if mime == "image/webp" {
			moves := len(b) > 20 && string(b[12:16]) == "VP8X" && b[20]&2 != 0
			return &waE2E.Message{StickerMessage: &waE2E.StickerMessage{URL: &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
				MediaKeyTimestamp: now, Mimetype: &mime, Width: &f.W, Height: &f.H, IsAnimated: &moves, ContextInfo: timer}}, nil
		}
		small, w, h := shrink(b)
		if w > 0 {
			f.W, f.H = w, h
		}
		return &waE2E.Message{ImageMessage: &waE2E.ImageMessage{URL: &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
			MediaKeyTimestamp: now, Mimetype: &mime, Caption: caption, Width: &f.W, Height: &f.H, JPEGThumbnail: small, ContextInfo: timer}}, nil
	case whatsmeow.MediaVideo:
		return &waE2E.Message{VideoMessage: &waE2E.VideoMessage{URL: &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
			MediaKeyTimestamp: now, Mimetype: &mime, Caption: caption, Width: &f.W, Height: &f.H, GifPlayback: &f.Gif, StreamingSidecar: up.StreamingSidecar, ContextInfo: timer}}, nil
	case whatsmeow.MediaAudio:
		m := &waE2E.AudioMessage{URL: &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
			MediaKeyTimestamp: now, Mimetype: &mime, ContextInfo: timer}
		if f.Voice {
			m.PTT, m.Seconds, m.Waveform = &f.Voice, &f.Seconds, f.Wave
		}
		return &waE2E.Message{AudioMessage: m}, nil
	}
	return document(up, f.Name, mime, caption, now, timer), nil
}

func document(up whatsmeow.UploadResponse, called, mime string, caption *string, now *int64, timer *waE2E.ContextInfo) *waE2E.Message {
	name := first(called, "file")
	d := &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{URL: &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
		MediaKeyTimestamp: now, Mimetype: proto.String(first(mime, "application/octet-stream")), FileName: &name, Title: &name, Caption: caption, ContextInfo: timer}}
	if caption != nil {
		d = &waE2E.Message{DocumentWithCaptionMessage: &waE2E.FutureProofMessage{Message: d}}
	}
	return d
}

// buildBig locks a file piece by piece into a second one next to it, and sends that. It is never in memory as a whole.
func (a *account) buildBig(o order, size int64, timer *waE2E.ContextInfo) (*waE2E.Message, error) {
	from, err := os.Open(o.File.Path)
	if err != nil {
		return nil, errNoFile
	}
	defer from.Close()
	locked, err := a.newFile()
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = locked.Close()
		_ = os.Remove(locked.Name())
	}()
	up, err := a.cli.UploadReader(a.life, from, &counted{file: locked, all: size, tell: func(part float64) { a.e.say(news{"on": "progress", "ref": o.Ref, "part": part}) }}, whatsmeow.MediaDocument)
	if err != nil {
		return nil, err
	}
	var caption *string
	if strings.TrimSpace(o.Text) != "" {
		caption = &o.Text
	}
	return document(up, o.File.Name, strings.ToLower(o.File.Mime), caption, proto.Int64(time.Now().Unix()), timer), nil
}

// counted tells how much of the locked file has been read, and that is how much went out.
type counted struct {
	file   *os.File // not built in: Go would find a shortcut past Read
	n, all int64
	told   time.Time
	tell   func(float64)
}

func (c *counted) Write(b []byte) (int, error)            { return c.file.Write(b) }
func (c *counted) Seek(at int64, from int) (int64, error) { return c.file.Seek(at, from) }

func (c *counted) Read(b []byte) (int, error) {
	n, err := c.file.Read(b)
	if c.n += int64(n); time.Since(c.told) > 300*time.Millisecond || err != nil {
		c.told = time.Now()
		c.tell(min(1, float64(c.n)/float64(c.all)))
	}
	return n, err
}

// size looks at a file, but only in the drop folder.
func (a *account) size(f *file) (int64, error) {
	if f == nil {
		return 0, errNoFile
	}
	in, err := filepath.Rel(a.e.drop, f.Path)
	if err != nil || !filepath.IsLocal(in) {
		return 0, errNoFile
	}
	s, err := os.Stat(f.Path)
	if err != nil || !s.Mode().IsRegular() || s.Size() == 0 {
		return 0, errNoFile
	}
	if s.Size() > biggest {
		return 0, errTooBig
	}
	return s.Size(), nil
}

func (a *account) load(f *file) ([]byte, error) {
	if _, err := a.size(f); err != nil {
		return nil, err
	}
	return os.ReadFile(f.Path)
}

// shrink makes the small picture friends see before they load the big one.
func shrink(b []byte) (small []byte, w, h uint32) {
	size, _, err := image.DecodeConfig(bytes.NewReader(b))
	if err != nil || size.Width < 1 || size.Height < 1 || size.Width*size.Height > 60_000_000 {
		return nil, 0, 0
	}
	w, h = uint32(size.Width), uint32(size.Height)
	big, _, err := image.Decode(bytes.NewReader(b))
	if err != nil {
		return nil, w, h
	}
	const side, grid = 72, 4 // each point is the middle of 4 x 4 others
	k := float64(max(size.Width, size.Height)) / side
	out := image.NewRGBA(image.Rect(0, 0, max(1, int(float64(size.Width)/k)), max(1, int(float64(size.Height)/k))))
	at := big.Bounds().Min
	for y := range out.Rect.Dy() {
		for x := range out.Rect.Dx() {
			var c [3]uint32
			for i := range grid * grid {
				px := at.X + min(size.Width-1, int((float64(x)+float64(i%grid)/grid)*k))
				py := at.Y + min(size.Height-1, int((float64(y)+float64(i/grid)/grid)*k))
				r, g, b, alpha := big.At(px, py).RGBA()
				for j, v := range []uint32{r, g, b} {
					c[j] += v + 0xffff - alpha // see-through becomes white
				}
			}
			out.SetRGBA(x, y, color.RGBA{uint8(c[0] >> 12), uint8(c[1] >> 12), uint8(c[2] >> 12), 255})
		}
	}
	var buf bytes.Buffer
	if jpeg.Encode(&buf, out, &jpeg.Options{Quality: 60}) != nil {
		return nil, w, h
	}
	return buf.Bytes(), w, h
}

/* ---------- Read ---------- */

// haveRead forgets what was waiting to be read up to a time, and gives it back.
func (a *account) haveRead(chat types.JID, until int64) (done []heard) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var left []heard
	for _, h := range a.unread[chat] {
		if h.time <= until {
			done = append(done, h)
		} else {
			left = append(left, h)
		}
	}
	if a.unread[chat] = left; left == nil {
		delete(a.unread, chat)
	}
	return done
}

func (a *account) markRead(o order) {
	chat, err := types.ParseJID(o.Chat)
	if err != nil || !a.cli.IsLoggedIn() {
		return
	}
	at := a.away(chat)[0]
	by := map[types.JID][]string{} // WhatsApp wants one note for each writer
	known := false
	for _, h := range a.haveRead(chat, o.Time) {
		by[h.from] = append(by[h.from], h.id)
		known = known || h.id == o.ID
	}
	if !known && o.ID != "" && !o.Mine {
		who, err := types.ParseJID(o.Who)
		if err != nil {
			return
		}
		if g := a.askGroup(chat, false); chat.Server != types.GroupServer {
			who = at
		} else if g != nil && g.AddressingMode == types.AddressingModeLID {
			if lid, err := a.cli.Store.LIDs.GetLIDForPN(a.life, who); who.Server == types.DefaultUserServer && err == nil && !lid.IsEmpty() {
				who = lid
			}
		}
		by[who] = append(by[who], o.ID)
	}
	for who, ids := range by {
		_ = a.cli.MarkRead(a.life, ids, time.Now(), at, who)
	}
}

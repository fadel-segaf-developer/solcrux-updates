package main

import (
	"bytes"
	"image"
	"image/png"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	wa "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

const (
	mali     = "66000000002@s.whatsapp.net"
	self     = "66000000001@s.whatsapp.net"
	theGroup = "120363000000000001@g.us"
)

func linked(t *testing.T) (*server, *app, string) {
	t.Helper()
	s, dir := newServer(t), t.TempDir()
	a := open(t, s, dir)
	a.join(s)
	return s, a, dir
}

// until waits for a line that fits, whatever else comes.
func (a *app) until(what string, fits func(n news) bool) news {
	a.t.Helper()
	late := time.After(15 * time.Second)
	for {
		select {
		case n := <-a.news:
			if fits(n) {
				return n
			}
		case <-late:
			a.t.Fatalf("never came: %s", what)
		}
	}
}

func (a *app) in(on, key, value string) news { // one entry of a list
	a.t.Helper()
	var found news
	a.until(on+" "+value, func(n news) bool {
		if n["on"] == on {
			for _, one := range n["list"].([]news) {
				if one[key] == value {
					found = one
				}
			}
		}
		return found != nil
	})
	return found
}

func (s *server) note(kind string) *wa.Node {
	s.t.Helper()
	late := time.After(15 * time.Second)
	for {
		select {
		case n := <-s.notes:
			if n.Attrs["type"] == kind {
				return n
			}
		case <-late:
			s.t.Fatalf("no receipt: %s", kind)
		}
	}
}

func old(id string, mine bool, at uint64, m *waE2E.Message) *waWeb.WebMessageInfo {
	return &waWeb.WebMessageInfo{Key: &waCommon.MessageKey{ID: &id, FromMe: &mine}, Message: m, MessageTimestamp: &at}
}

func talk(id string, c *waHistorySync.Conversation, all ...*waWeb.WebMessageInfo) *waHistorySync.Conversation {
	c.ID = &id
	for _, m := range all {
		c.Messages = append(c.Messages, &waHistorySync.HistorySyncMsg{Message: m})
	}
	return c
}

func TestOldChats(t *testing.T) {
	t.Parallel()
	s, a, dir := linked(t)
	hers := old("h2", false, 1700000100, text("hello from last year"))
	hers.Reactions = []*waWeb.Reaction{{Key: &waCommon.MessageKey{FromMe: proto.Bool(true)}, Text: proto.String("❤️")}}
	gone := old("h3", false, 1700000200, nil)
	gone.MessageStubType = waWeb.WebMessageInfo_REVOKE.Enum()
	grp := old("g0", false, 1700000300, text("family dinner"))
	grp.Participant = proto.String(s.friend.lid.String())
	s.past("n1", "one", "", &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_INITIAL_BOOTSTRAP.Enum(), Progress: proto.Uint32(100), Conversations: []*waHistorySync.Conversation{
		talk(s.friend.lid.String(), &waHistorySync.Conversation{PnJID: proto.String(mali), Name: proto.String("Mali"), Archived: proto.Bool(true), UnreadCount: proto.Uint32(2), ConversationTimestamp: proto.Uint64(1700000200), EphemeralExpiration: proto.Uint32(604800)},
			old("h1", true, 1700000000, text("hi")), hers, gone),
		talk(theGroup, &waHistorySync.Conversation{Name: proto.String("Family"), MuteEndTime: proto.Uint64(9999999999)}, grp)}})
	var list []news
	a.until("chats with times", func(n news) bool {
		if n["on"] == "chats" {
			list = n["list"].([]news)
		}
		return len(list) == 2 && list[0]["time"] != nil
	})
	want(t, list[0], news{"chat": mali, "who": mali, "name": "Mali", "group": false, "hidden": true, "muted": false, "time": int64(1700000200000)})
	want(t, list[1], news{"chat": theGroup, "group": true, "muted": true, "hidden": false})
	want(t, a.next("message"), news{"id": "h1", "old": true, "mine": true, "chat": mali, "who": self, "text": "hi", "time": int64(1700000000000)})
	want(t, a.next("message"), news{"id": "h2", "old": true, "mine": false, "who": mali, "text": "hello from last year"})
	want(t, a.next("reaction"), news{"id": "h2", "old": true, "mine": true, "who": self, "emoji": "❤️"})
	want(t, a.next("message"), news{"id": "h3", "old": true, "kind": "Deleted message"})
	want(t, a.next("message"), news{"id": "g0", "old": true, "chat": theGroup, "group": true, "who": mali, "text": "family dinner"})
	if n := s.note("hist_sync"); n.Attrs["id"] != "n1" {
		t.Fatalf("wrong receipt: %v", n.Attrs)
	}
	a.until("loading", func(n news) bool { return n["on"] == "loading" && n["part"].(float64) > 0 })
	a.obey(order{Do: "send", Chat: mali, Text: "ok", Ref: "1"}) // the timer came with the old chats
	if m := s.read(s.friend, <-s.got).GetExtendedTextMessage(); m.GetContextInfo().GetExpiration() != 604800 {
		t.Errorf("does not disappear: %v", m)
	}
	a.next("sent")

	// the app closes before this one could be fetched
	more := &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_FULL.Enum(), Progress: proto.Uint32(100), Conversations: []*waHistorySync.Conversation{
		talk(s.friend.lid.String(), &waHistorySync.Conversation{PnJID: proto.String(mali)}, old("h0", false, 1690000000, text("long ago")))}}
	s.past("n2", "two", "", more)
	s.mu.Lock()
	file := s.files["/two"]
	delete(s.files, "/two")
	s.mu.Unlock()
	if n := s.note("server-error"); n.Attrs["id"] != "n2" { // and the server lost it
		t.Fatalf("asked for the wrong file: %v", n.Attrs)
	} else {
		a.stop()
		b := open(t, s, dir)
		b.next("connecting")
		b.until("online", func(n news) bool { return n["state"] == "online" })
		s.mu.Lock()
		s.files["/again"] = file
		s.mu.Unlock()
		s.upAgain(n, []byte(strings.Repeat("k", 32)), &waMmsRetry.MediaRetryNotification{DirectPath: proto.String("/again?x=1"), Result: waMmsRetry.MediaRetryNotification_SUCCESS.Enum()})
		want(t, b.next("message"), news{"id": "h0", "old": true, "text": "long ago"})
		b.until("the end of loading", func(n news) bool { return n["on"] == "loading" && n["part"] == 1 })
		b.stop()
		c := open(t, s, dir) // nothing comes twice
		c.next("connecting")
		c.next("online")
		time.Sleep(time.Second)
		for len(c.news) > 0 {
			if n := <-c.news; n["on"] == "message" || n["on"] == "loading" {
				t.Errorf("came again: %v", n)
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.gone) != 2 {
		t.Errorf("files left with WhatsApp: %v", s.gone)
	}
}

func TestFurtherBack(t *testing.T) {
	t.Parallel()
	s, a, _ := linked(t)
	s.write(s.phone, "p0", &waE2E.Message{DeviceSentMessage: &waE2E.DeviceSentMessage{DestinationJID: proto.String(s.friend.lid.String()), Message: text("x")}},
		wa.Attrs{"sender_pn": nil, "recipient": s.friend.lid, "peer_recipient_pn": s.friend.pn})
	a.next("message")
	count := 0
	s.mu.Lock()
	s.asked = func(id string, m *waE2E.Message) {
		ask := m.GetProtocolMessage().GetPeerDataOperationRequestMessage().GetHistorySyncOnDemandRequest()
		if ask.GetOldestMsgID() != "m1" || ask.GetChatJID() != s.friend.lid.String() || ask.GetOnDemandMsgCount() != 30 {
			t.Errorf("asked for the wrong thing: %v", ask)
		}
		c := talk(s.friend.lid.String(), &waHistorySync.Conversation{})
		if count++; count == 1 {
			c = talk(s.friend.lid.String(), c, old("o1", false, 1600000000, text("older")))
		}
		go s.past("back"+id, "back"+id, id, &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_ON_DEMAND.Enum(), Conversations: []*waHistorySync.Conversation{c}})
	}
	s.mu.Unlock()
	ask := order{Do: "history", Ref: "h", Chat: mali, Count: 30, Before: &spot{ID: "m1", Time: 1700000000000, Who: mali}}
	a.obey(ask)
	want(t, a.next("message"), news{"id": "o1", "old": true, "text": "older"})
	if n := a.next("history"); n["ref"] != "h" || n["end"] != false || n["error"] != nil {
		t.Fatalf("%v", n)
	}
	a.obey(ask)
	want(t, a.next("history"), news{"end": true, "error": nil})
	s.mu.Lock()
	s.asked = nil
	s.mu.Unlock()
	a.obey(ask)
	want(t, a.next("history"), news{"ref": "h", "end": nil, "error": plain(errPhone)})
	a.obey(order{Do: "history", Ref: "i", Chat: mali})
	if n := a.next("history"); n["ref"] != "i" || n["error"] == nil {
		t.Fatalf("%v", n)
	}
}

func TestPeople(t *testing.T) {
	t.Parallel()
	s, a, _ := linked(t)
	s.mu.Lock()
	s.groups = append(s.groups, wa.Node{Tag: "group", Attrs: wa.Attrs{"id": "120363000000000009", "subject": "Community", "creation": "1700000000"}, Content: []wa.Node{{Tag: "parent"}}})
	s.mu.Unlock()
	g := a.in("chats", "chat", theGroup)
	want(t, g, news{"name": "Family", "group": true, "pic": "p:" + theGroup})
	if m := g["members"].([]news); len(m) != 2 || m[0]["who"] != mali || m[1]["who"] != self {
		t.Errorf("members: %v", m)
	}
	acc := a.engine.live
	must(t, acc.cli.Store.Contacts.PutContactName(t.Context(), s.friend.lid, "Mali", "Mali Srisai")) // as the address book of the phone arrives
	acc.hear(&events.Contact{JID: s.friend.lid})
	want(t, a.in("people", "who", mali), news{"name": "Mali Srisai", "chat": mali, "blocked": false, "pic": "p:" + mali})
	acc.hear(&events.Contact{JID: s.friend.lid})
	want(t, a.in("people", "who", "66000000003@s.whatsapp.net"), news{"blocked": true})
	acc.hear(&events.Mute{JID: s.friend.lid, Action: &waSyncAction.MuteAction{Muted: proto.Bool(true)}})
	want(t, a.until("muted", func(n news) bool { return n["on"] == "chats" && n["list"].([]news)[0]["muted"] == true })["list"].([]news)[0], news{"chat": mali, "group": false})
	acc.hear(&events.Archive{JID: jid(theGroup), Action: &waSyncAction.ArchiveChatAction{Archived: proto.Bool(true)}})
	want(t, a.until("archived", func(n news) bool { return n["on"] == "chats" && n["list"].([]news)[0]["hidden"] == true })["list"].([]news)[0], news{"chat": theGroup, "group": true})

	// pictures
	s.mu.Lock()
	s.files["/face"] = []byte("a face")
	s.mu.Unlock()
	a.obey(order{Do: "fetch", Ref: "f", Token: "p:" + mali})
	n := a.until("picture", func(n news) bool { return n["on"] == "file" })
	if b, _ := os.ReadFile(n["path"].(string)); string(b) != "a face" || filepath.Dir(n["path"].(string)) != a.drop {
		t.Errorf("wrong picture: %v", n)
	}
	a.obey(order{Do: "fetch", Ref: "f", Token: "p:66000000003@s.whatsapp.net"})
	want(t, a.until("no picture", func(n news) bool { return n["on"] == "file" }), news{"error": "There is no picture.", "gone": true})
	s.now().send(wa.Node{Tag: "notification", Attrs: wa.Attrs{"from": s.friend.lid, "type": "picture", "id": "x1", "t": "1700000000"}, Content: []wa.Node{{Tag: "set", Attrs: wa.Attrs{"jid": s.friend.lid, "id": "88"}}}})
	a.until("new picture", func(n news) bool {
		return n["on"] == "people" && len(n["list"].([]news)) == 1 && n["list"].([]news)[0]["pic"] == "p:"+mali+"#88"
	})

	// somebody by phone number
	a.obey(order{Do: "find", Ref: "n", Text: s.friend.pn.User})
	want(t, a.until("the answer", func(n news) bool { return n["on"] == "found" }), news{"ref": "n", "chat": mali, "error": nil})
	a.obey(order{Do: "find", Ref: "n", Text: "66999999999"})
	want(t, a.until("nobody there", func(n news) bool { return n["on"] == "found" }), news{"error": "This person is not on WhatsApp.", "chat": nil})

	// a call
	s.now().send(wa.Node{Tag: "call", Attrs: wa.Attrs{"from": s.friend.lid, "id": "x2", "t": "1700000000", "platform": "android", "version": "2"}, Content: []wa.Node{{Tag: "offer", Attrs: wa.Attrs{"call-creator": s.friend.lid, "call-id": "CALL1", "caller_pn": s.friend.pn}, Content: []wa.Node{{Tag: "video"}}}}})
	want(t, a.next("message", "state"), news{"id": "CALL1", "kind": "Video call", "chat": mali, "mine": false})

	// picked up on the phone; what WhatsApp repeats after that does not ring again
	ring := func(call, tag string) {
		s.now().send(wa.Node{Tag: "call", Attrs: wa.Attrs{"from": s.friend.lid, "id": "x" + tag + call, "t": strconv.FormatInt(time.Now().Unix(), 10), "platform": "android", "version": "2"}, Content: []wa.Node{{Tag: tag, Attrs: wa.Attrs{"call-creator": s.friend.lid, "call-id": call, "caller_pn": s.friend.pn}}}})
	}
	calls := func(call, state string) func(news) bool {
		return func(n news) bool { return n["on"] == "call" && n["call"] == call && n["state"] == state }
	}
	ring("CALL2", "offer")
	a.until("it rings", calls("CALL2", "in"))
	ring("CALL2", "accept")
	want(t, a.until("picked up on the phone", calls("CALL2", "over")), news{"why": "elsewhere"})
	ring("CALL2", "offer_notice")
	ring("CALL3", "offer")
	if n := a.until("the next call", func(n news) bool { return n["on"] == "call" && n["state"] == "in" }); n["call"] != "CALL3" {
		t.Errorf("an old call rings again: %v", n)
	}

	// a friend got it, a friend read it: both under the number, as the chat is called here
	for _, kind := range []string{"", "read"} {
		at := wa.Attrs{"from": s.friend.lid, "id": "mine9", "t": "1700000000"}
		if kind != "" {
			at["type"] = kind
		}
		s.now().send(wa.Node{Tag: "receipt", Attrs: at})
		want(t, a.until("receipt", func(n news) bool { return n["on"] == "receipt" }), news{"chat": mali, "id": "mine9", "who": mali, "read": kind == "read"})
	}

	// read on the phone, told the other way
	acc.hear(&events.MarkChatAsRead{JID: s.friend.lid, Timestamp: time.UnixMilli(1700000009000), Action: &waSyncAction.MarkChatAsReadAction{Read: proto.Bool(true), MessageRange: &waSyncAction.SyncActionMessageRange{LastMessageTimestamp: proto.Int64(1700000005)}}})
	want(t, a.until("read", func(n news) bool { return n["on"] == "read" }), news{"chat": mali, "time": int64(1700000005000)})

	// a phone that hands over nothing: loading ends by itself
	a.until("the end of loading", func(n news) bool { return n["on"] == "loading" && n["part"] == 1 })
}

func TestMedia(t *testing.T) {
	t.Parallel()
	s, a, dir := linked(t)
	small := []byte("\xff\xd8\xff\xe0 small")
	get := func(id string, m *waE2E.Message) news {
		t.Helper()
		s.write(s.friend, id, m, nil)
		n := a.next("message")
		if n["id"] != id || n["kind"] != "" {
			t.Fatalf("%v", n)
		}
		return n
	}
	f := s.put("photo", whatsmeow.MediaImage, []byte("a big photo"))
	n := get("a1", &waE2E.Message{ImageMessage: &waE2E.ImageMessage{Caption: proto.String("the beach"), Mimetype: proto.String("image/jpeg"), Width: proto.Uint32(40), Height: proto.Uint32(30), JPEGThumbnail: small,
		DirectPath: &f.Path, MediaKey: f.Key, FileSHA256: f.Sum, FileEncSHA256: f.Lock, FileLength: proto.Uint64(11)}})
	photo := n["media"].([]news)[0]
	want(t, n, news{"text": "the beach"})
	want(t, photo, news{"type": "photo", "mime": "image/jpeg", "w": uint32(40), "h": uint32(30), "size": uint64(11)})
	if !strings.HasPrefix(photo["thumb"].(string), "data:image/jpeg;base64,") {
		t.Error("no small picture")
	}
	v := s.put("video", whatsmeow.MediaVideo, []byte("moves"))
	want(t, get("a2", &waE2E.Message{VideoMessage: &waE2E.VideoMessage{GifPlayback: proto.Bool(true), Mimetype: proto.String("video/mp4"), DirectPath: &v.Path, MediaKey: v.Key, FileSHA256: v.Sum, FileEncSHA256: v.Lock}})["media"].([]news)[0], news{"type": "gif", "mime": "video/mp4"})
	want(t, get("a3", &waE2E.Message{AudioMessage: &waE2E.AudioMessage{PTT: proto.Bool(true), Seconds: proto.Uint32(7), DirectPath: &v.Path}})["media"].([]news)[0], news{"type": "voice", "seconds": uint32(7)})
	want(t, get("a4", &waE2E.Message{StickerMessage: &waE2E.StickerMessage{Mimetype: proto.String("image/webp"), DirectPath: &v.Path}})["media"].([]news)[0], news{"type": "sticker", "mime": "image/webp"})
	want(t, get("a5", &waE2E.Message{DocumentWithCaptionMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{FileName: proto.String("list.pdf"), Caption: proto.String("here"), DirectPath: &v.Path}}}})["media"].([]news)[0], news{"type": "file", "name": "list.pdf"})
	s.write(s.friend, "a6", &waE2E.Message{LottieStickerMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{StickerMessage: &waE2E.StickerMessage{IsLottie: proto.Bool(true), DirectPath: &v.Path}}}}, nil)
	want(t, a.next("message"), news{"id": "a6", "kind": "Moving sticker. Look at your phone.", "media": nil})
	want(t, get("a7", &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("nice"), ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String("a1"), Participant: proto.String(s.friend.lid.String()), QuotedMessage: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}}}}})["reply"].(news),
		news{"id": "a1", "from": "Mali", "text": "Photo"})

	// tokens live longer than the program
	token := photo["token"].(string)
	a.stop()
	b := open(t, s, dir)
	b.next("connecting")
	b.next("online")
	fetch := func(token string) news {
		t.Helper()
		b.obey(order{Do: "fetch", Ref: "f", Token: token})
		return b.next("file")
	}
	content := func(n news) string {
		t.Helper()
		if n["error"] != nil {
			t.Fatalf("%v", n)
		}
		got, err := os.ReadFile(n["path"].(string))
		must(t, err)
		return string(got)
	}
	if n := fetch(token); content(n) != "a big photo" || n["mime"] != "image/jpeg" || filepath.Dir(n["path"].(string)) != b.drop {
		t.Errorf("wrong file: %v", n)
	}
	if fetch("m:nonsense")["error"] == nil {
		t.Error("took a broken token")
	}

	// WhatsApp forgot the file, the phone still has it, and later not
	s.mu.Lock()
	s.files["/new"] = s.files["/photo"]
	delete(s.files, "/photo")
	s.mu.Unlock()
	b.obey(order{Do: "fetch", Ref: "f", Token: token})
	s.upAgain(s.note("server-error"), f.Key, &waMmsRetry.MediaRetryNotification{DirectPath: proto.String("/new?x=1"), Result: waMmsRetry.MediaRetryNotification_SUCCESS.Enum()})
	if content(b.next("file")) != "a big photo" {
		t.Error("wrong file after asking the phone")
	}
	b.obey(order{Do: "fetch", Ref: "f", Token: token})
	s.upAgain(s.note("server-error"), f.Key, &waMmsRetry.MediaRetryNotification{Result: waMmsRetry.MediaRetryNotification_NOT_FOUND.Enum()})
	want(t, b.next("file"), news{"error": plain(errGone), "gone": true})
	want(t, fetch(token), news{"error": plain(errPhone), "gone": nil})
	if files(b.drop) != 2 {
		t.Errorf("%d files lie around", files(b.drop))
	}
}

func TestSendFiles(t *testing.T) {
	t.Parallel()
	s, a, _ := linked(t)
	s.write(s.friend, "d1", &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("gone soon"), ContextInfo: &waE2E.ContextInfo{Expiration: proto.Uint32(86400)}}}, nil)
	a.next("message")
	lay := func(name string, b []byte) string {
		path := filepath.Join(a.drop, name)
		must(t, os.WriteFile(path, b, 0o600))
		return path
	}
	send := func(f file, words string) *waE2E.Message {
		t.Helper()
		a.obey(order{Do: "send", Chat: mali, Ref: "s", Text: words, File: &f})
		n := a.next("sent")
		if n["error"] != nil {
			t.Fatalf("%v", n)
		}
		return s.read(s.friend, <-s.got)
	}
	back := func(class whatsmeow.MediaType, m whatsmeow.DownloadableMessage) string { // what the friend sees
		t.Helper()
		k := &ticket{Class: class, Path: m.GetDirectPath(), Key: m.GetMediaKey(), Sum: m.GetFileSHA256(), Lock: m.GetFileEncSHA256()}
		a.obey(order{Do: "fetch", Ref: "f", Token: k.String()})
		b, err := os.ReadFile(a.next("file")["path"].(string))
		must(t, err)
		return string(b)
	}
	var pic bytes.Buffer
	must(t, png.Encode(&pic, image.NewRGBA(image.Rect(0, 0, 300, 150))))
	p := send(file{Path: lay("a.png", pic.Bytes()), Mime: "image/png"}, "look").GetImageMessage()
	if p.GetCaption() != "look" || p.GetWidth() != 300 || p.GetContextInfo().GetExpiration() != 86400 || back(whatsmeow.MediaImage, p) != pic.String() {
		t.Errorf("photo: %v", p)
	}
	if c, _, err := image.DecodeConfig(bytes.NewReader(p.GetJPEGThumbnail())); err != nil || c.Width != 72 || c.Height != 36 {
		t.Errorf("small picture: %v %v", c, err)
	}
	v := send(file{Path: lay("b", []byte("mp4")), Mime: "video/mp4", W: 10, H: 20, Gif: true}, "").GetVideoMessage()
	if !v.GetGifPlayback() || v.GetWidth() != 10 || back(whatsmeow.MediaVideo, v) != "mp4" {
		t.Errorf("gif: %v", v)
	}
	webp := []byte("RIFF....WEBPVP8X\x0a\x00\x00\x00\x02\x00\x00\x00 and so on")
	k := send(file{Path: lay("c", webp), Mime: "image/webp", W: 512, H: 512}, "").GetStickerMessage()
	if !k.GetIsAnimated() || back(whatsmeow.MediaImage, k) != string(webp) {
		t.Errorf("sticker: %v", k)
	}
	n := send(file{Path: lay("n", []byte("OggS")), Mime: "audio/ogg", Voice: true, Seconds: 7, Wave: []byte{0, 50, 100}}, "").GetAudioMessage()
	if !n.GetPTT() || n.GetSeconds() != 7 || n.GetMimetype() != "audio/ogg; codecs=opus" || !bytes.Equal(n.GetWaveform(), []byte{0, 50, 100}) || back(whatsmeow.MediaAudio, n) != "OggS" {
		t.Errorf("voice: %v", n)
	}
	d := send(file{Path: lay("d", []byte("GIF89a")), Mime: "image/gif", Name: "cat.gif"}, "cat").GetDocumentWithCaptionMessage().GetMessage().GetDocumentMessage()
	if d.GetFileName() != "cat.gif" || d.GetCaption() != "cat" || back(whatsmeow.MediaDocument, d) != "GIF89a" {
		t.Errorf("file: %v", d)
	}

	// a big one goes from the disk, and you see how far it is
	film := strings.Repeat("solcrux ", 1<<18)
	at := lay("film.mkv", []byte(film))
	a.obey(order{Do: "send", Chat: mali, Ref: "big", Text: "watch this", File: &file{Path: at, Name: "film.mkv", Mime: "video/mp4"}})
	if n := a.until("progress", func(n news) bool { return n["on"] == "progress" && n["part"] == 1.0 }); n["ref"] != "big" {
		t.Errorf("%v", n)
	}
	if n := a.next("sent"); n["error"] != nil {
		t.Fatalf("%v", n)
	}
	d = s.read(s.friend, <-s.got).GetDocumentWithCaptionMessage().GetMessage().GetDocumentMessage()
	if d.GetFileName() != "film.mkv" || d.GetCaption() != "watch this" || d.GetFileLength() != uint64(len(film)) || back(whatsmeow.MediaDocument, d) != film {
		t.Error("the big file did not arrive as it was")
	}
	if now, _ := os.ReadFile(at); string(now) != film {
		t.Error("changed the file on the disk")
	}

	// what must not leave
	outside := filepath.Join(t.TempDir(), "secret.txt")
	must(t, os.WriteFile(outside, []byte("x"), 0o600))
	for _, o := range []order{
		{File: &file{Path: outside, Mime: "text/plain"}},
		{File: &file{Path: filepath.Join(a.drop, "..", "x"), Mime: "text/plain"}},
		{File: &file{Path: a.drop, Mime: "text/plain"}},
		{File: &file{Path: lay("e", webp), Mime: "image/webp"}, Text: "words"},
	} {
		o.Do, o.Chat, o.Ref = "send", mali, "no"
		a.obey(o)
		if n := a.next("sent"); n["error"] == nil || n["unsure"] != nil {
			t.Errorf("let it go: %v", n)
		}
	}
	if len(s.got) != 0 {
		t.Error("sent anyway")
	}

	// no answer from WhatsApp: it may have gone out, and is not sent again
	s.mu.Lock()
	s.slow = true
	s.mu.Unlock()
	a.obey(order{Do: "send", Chat: mali, Ref: "u", Text: "maybe"})
	<-s.got
	a.stop()
	want(t, a.until("an answer", func(n news) bool { return n["on"] == "sent" }), news{"ref": "u", "unsure": true})
}

func TestRead(t *testing.T) {
	t.Parallel()
	s, a, _ := linked(t)
	in := wa.Attrs{"from": jid(theGroup), "participant": s.friend.lid, "participant_pn": s.friend.pn, "addressing_mode": "lid", "sender_pn": nil}
	s.write(s.friend, "g1", text("one"), in)
	s.write(s.friend, "g2", text("two"), in)
	a.next("message")
	last := a.next("message")["time"].(int64)
	a.obey(order{Do: "read", Chat: theGroup, spot: spot{ID: "g2", Who: mali, Time: last}})
	n := s.note("read")
	list := n.GetChildByTag("list")
	if n.Attrs["to"] != jid(theGroup) || n.Attrs["participant"] != s.friend.lid || n.Attrs["id"] != "g1" || len(list.GetChildren()) != 1 {
		t.Errorf("group: %v", n)
	}
	a.obey(order{Do: "read", Chat: mali, spot: spot{ID: "older", Who: mali, Time: 5}}) // from before a restart
	if n = s.note("read"); n.Attrs["to"] != s.friend.lid || n.Attrs["id"] != "older" {
		t.Errorf("friend: %v", n)
	}
	s.now().send(wa.Node{Tag: "receipt", Attrs: wa.Attrs{"from": s.phone.lid, "recipient": s.friend.lid, "peer_recipient_pn": s.friend.pn, "id": "z", "type": "read", "t": "1700000000"}})
	want(t, a.next("read"), news{"chat": mali, "time": int64(1700000000000)})

	// an admin may delete what others wrote, others may not
	key := &waCommon.MessageKey{ID: proto.String("mine1"), Participant: proto.String(s.meLID.ToNonAD().String())}
	s.write(s.friend, "x1", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: key}}, in)
	want(t, a.next("edit"), news{"id": "mine1", "deleted": true, "who": self, "mine": true})
	acc := a.engine.live
	acc.mu.Lock()
	clear(acc.groups[jid(theGroup)].admins)
	acc.mu.Unlock()
	s.write(s.friend, "x2", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: key}}, in)
	s.write(s.friend, "x3", text("after"), in)
	want(t, a.next("message"), news{"id": "x3"})
}

// WhatsApp says "too much at once" when asked for the groups: they still come, a little later.
func TestGroupsComeLater(t *testing.T) {
	t.Parallel()
	s, dir := newServer(t), t.TempDir()
	s.noGroups = 2
	a := open(t, s, dir)
	a.join(s)
	want(t, a.in("chats", "chat", theGroup), news{"name": "Family", "group": true})
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.noGroups != 0 {
		t.Errorf("asked too seldom: %d left", s.noGroups)
	}
}

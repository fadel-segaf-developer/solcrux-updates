package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	wa "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

func TestMain(m *testing.M) {
	if os.Getenv("REAL") == "" {
		whatsmeow.WACertPubKey = *root.Pub
	}
	askAgain, inMemory = 300*time.Millisecond, 1<<20
	pause, quiet, retry, patient = 200*time.Millisecond, 8*time.Second, time.Second, 2*time.Second
	os.Exit(m.Run())
}

type app struct {
	*engine
	t    *testing.T
	news chan news
}

func open(t *testing.T, s *server, dir string) *app {
	a := &app{t: t, news: make(chan news, 1000)}
	a.engine = newEngine(safe(dir), t.TempDir(), func(n news) { a.news <- n })
	if s != nil {
		a.tune = s.lead
	}
	a.start()
	t.Cleanup(a.stop)
	return a
}

// next waits for news of this kind; skip lists what may pass by first.
func (a *app) next(on string, skip ...string) news {
	a.t.Helper()
	late := time.After(15 * time.Second)
	for {
		select {
		case n := <-a.news:
			name := n["on"].(string)
			if name == "state" {
				name = n["state"].(string)
			}
			if name == on {
				return n
			}
			if name != "people" && name != "chats" && name != "loading" && !strings.Contains(strings.Join(skip, " "), name) { // lists may come at any time
				a.t.Fatalf("waited for %s, got %v", on, n)
			}
		case <-late:
			a.t.Fatalf("waited for %s, nothing came", on)
		}
	}
}

func (a *app) join(s *server) {
	a.t.Helper()
	a.next("unlinked")
	a.obey(order{Do: "link"})
	a.next("linking")
	s.scan(a.next("qr")["url"].(string))
	if a.next("linking")["scanned"] != true {
		a.t.Fatal("not told about the scan")
	}
	if n := a.next("online"); n["name"] != "+66000000001" {
		a.t.Fatalf("wrong name: %v", n)
	}
}

func files(dir string) int { all, _ := os.ReadDir(dir); return len(all) }

func want(t *testing.T, n news, all news) {
	t.Helper()
	for k, v := range all {
		if n[k] != v {
			t.Errorf("%s is %v, want %v", k, n[k], v)
		}
	}
}

func text(s string) *waE2E.Message { return &waE2E.Message{Conversation: proto.String(s)} }

func TestWholeWay(t *testing.T) {
	t.Parallel()
	s, dir := newServer(t), t.TempDir()
	a := open(t, s, dir)

	// change your mind first
	a.next("unlinked")
	a.obey(order{Do: "link"})
	a.next("linking")
	if dots := a.next("qr")["dots"].([][]bool); len(dots) < 30 {
		t.Fatal("no real QR code")
	}
	a.obey(order{Do: "cancel"})
	if n := a.next("unlinked"); n["why"] != nil || files(dir) != 0 {
		t.Fatalf("cancel left something: %v, %d files", n, files(dir))
	}
	a.news <- state("unlinked")
	a.join(s)

	// a friend writes, and gets an answer
	const thai = "กินข้าวยัง 🔥 secret-words"
	s.write(s.friend, "m1", text(thai), nil)
	want(t, a.next("message"), news{"id": "m1", "chat": "66000000002@s.whatsapp.net", "chatName": "Mali", "from": "Mali", "group": false, "mine": false, "text": thai, "kind": ""})
	a.obey(order{Do: "send", Chat: "66000000002@s.whatsapp.net", Text: "ยังเลย one", Ref: "1"})
	a.obey(order{Do: "send", Chat: "66000000002@s.whatsapp.net", Text: "two", Ref: "2"})
	for i, words := range []string{"ยังเลย one", "two"} {
		sent, done := <-s.got, a.next("sent")
		if done["error"] != nil || done["ref"] != string(rune('1'+i)) || done["id"] != sent.Attrs["id"] {
			t.Fatalf("not sent: %v", done)
		}
		if got := s.read(s.friend, sent).GetConversation(); got != words {
			t.Fatalf("friend read %q", got)
		}
		if got := s.read(s.phone, sent).GetDeviceSentMessage().GetMessage().GetConversation(); got != words {
			t.Fatalf("my phone read %q", got)
		}
	}
	a.obey(order{Do: "send", Chat: "66000000002@s.whatsapp.net", Text: "  ", Ref: "3"})
	if a.next("sent")["error"] == nil {
		t.Fatal("sent nothing")
	}
	s.mu.Lock()
	s.refuse = true
	s.mu.Unlock()
	a.obey(order{Do: "send", Chat: "66000000002@s.whatsapp.net", Text: "x", Ref: "4"})
	want(t, a.next("sent"), news{"ref": "4", "error": "WhatsApp said no to that."})
	s.mu.Lock()
	s.refuse = false
	s.mu.Unlock()

	// written on my own phone
	s.write(s.phone, "p1", &waE2E.Message{DeviceSentMessage: &waE2E.DeviceSentMessage{DestinationJID: proto.String(s.friend.lid.String()), Message: text("from my phone")}},
		wa.Attrs{"sender_pn": nil, "recipient": s.friend.lid, "peer_recipient_pn": s.friend.pn, "notify": "Me"})
	want(t, a.next("message"), news{"id": "p1", "mine": true, "chat": "66000000002@s.whatsapp.net", "chatName": "Mali", "text": "from my phone"})

	// other kinds of messages
	key := func(id string) *waCommon.MessageKey { return &waCommon.MessageKey{ID: &id} }
	s.write(s.friend, "k1", &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Text: proto.String("👍"), Key: key("m1")}}, nil)
	want(t, a.next("reaction"), news{"id": "m1", "chat": "66000000002@s.whatsapp.net", "who": "66000000002@s.whatsapp.net", "emoji": "👍", "mine": false})
	s.write(s.friend, "k2", &waE2E.Message{ImageMessage: &waE2E.ImageMessage{Caption: proto.String("the beach")}}, nil)
	want(t, a.next("message"), news{"id": "k2", "kind": "", "text": "the beach"})
	s.write(s.friend, "k3", &waE2E.Message{ViewOnceMessageV2: &waE2E.FutureProofMessage{Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{Caption: proto.String("psst")}}}}, nil)
	want(t, a.next("message"), news{"id": "k3", "kind": viewOnce})
	s.write(s.friend, "k4", &waE2E.Message{InvoiceMessage: &waE2E.InvoiceMessage{Note: proto.String("x")}}, nil)
	want(t, a.next("message"), news{"id": "k4", "kind": "SOLCRUX cannot show this yet. Look at your phone."})
	s.write(s.friend, "k5", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: key("m1"), EditedMessage: text("better words")}}, nil)
	want(t, a.next("edit"), news{"id": "m1", "text": "better words", "who": "66000000002@s.whatsapp.net"})
	s.write(s.friend, "k6", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: key("m1")}}, nil)
	want(t, a.next("edit"), news{"id": "m1", "deleted": true, "who": "66000000002@s.whatsapp.net"})
	s.write(s.friend, "k7", text("my status"), wa.Attrs{"from": jid("status@broadcast"), "participant": s.friend.lid, "participant_pn": s.friend.pn}) // stays quiet
	s.now().send(wa.Node{Tag: "message", Attrs: wa.Attrs{"id": "k8", "from": s.friend.lid, "sender_pn": s.friend.pn, "type": "text", "t": "1700000000"}, Content: []wa.Node{{Tag: "enc", Attrs: wa.Attrs{"v": "2", "type": "msg"}, Content: []byte("broken")}}})
	want(t, a.next("message"), news{"id": "k8", "locked": true})

	// a group, with somebody mentioned
	group := "120363000000000001@g.us"
	s.write(s.friend, "g1", &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("hey @900222"), ContextInfo: &waE2E.ContextInfo{MentionedJID: []string{s.friend.lid.String()}}}},
		wa.Attrs{"from": jid(group), "participant": s.friend.lid, "participant_pn": s.friend.pn, "addressing_mode": "lid", "sender_pn": nil})
	want(t, a.next("message"), news{"id": "g1", "group": true, "chat": group, "chatName": "Family", "from": "Mali", "text": "hey @Mali"})

	// where messages disappear, answers do too
	s.write(s.friend, "d1", &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("gone soon"), ContextInfo: &waE2E.ContextInfo{Expiration: proto.Uint32(86400)}}}, nil)
	a.next("message")
	a.obey(order{Do: "send", Chat: "66000000002@s.whatsapp.net", Text: "ok", Ref: "5"})
	if m := s.read(s.friend, <-s.got).GetExtendedTextMessage(); m.GetText() != "ok" || m.GetContextInfo().GetExpiration() != 86400 {
		t.Fatalf("does not disappear: %v", m)
	}
	a.next("sent")

	// the internet goes and comes back
	s.drop()
	a.next("offline")
	a.next("online")
	s.write(s.friend, "m2", text("still there?"), nil)
	want(t, a.next("message"), news{"id": "m2", "text": "still there?"})

	// nothing readable on the disk
	a.stop()
	for _, name := range []string{"session.db", "session.key"} {
		b, err := os.ReadFile(dir + "/" + name)
		must(t, err)
		for _, plain := range []string{"SQLite", "66000000001", "66000000002", "Mali", "secret-words", "CREATE TABLE"} {
			if bytes.Contains(b, []byte(plain)) {
				t.Errorf("%s shows %q", name, plain)
			}
		}
	}

	// closing and opening again needs no QR code
	b := open(t, s, dir)
	b.next("connecting")
	b.next("online")
	s.write(s.friend, "m3", text("back again"), nil)
	want(t, b.next("message"), news{"id": "m3", "chatName": "Mali", "text": "back again"})
	b.obey(order{Do: "unlink"})
	if n := b.next("unlinked"); n["why"] != nil || !s.removed || files(dir) != 0 {
		t.Fatalf("unlink: %v, told WhatsApp %v, %d files left", n, s.removed, files(dir))
	}
	b.obey(order{Do: "send", Chat: "66000000002@s.whatsapp.net", Text: "x", Ref: "9"})
	want(t, b.next("sent"), news{"ref": "9", "error": "WhatsApp is not connected right now."})
}

func TestRemovedOnPhone(t *testing.T) {
	t.Parallel()
	s, dir := newServer(t), t.TempDir()
	a := open(t, s, dir)
	a.join(s)
	s.now().send(wa.Node{Tag: "stream:error", Attrs: wa.Attrs{"code": "401"}, Content: []wa.Node{{Tag: "conflict", Attrs: wa.Attrs{"type": "device_removed"}}}})
	if n := a.next("unlinked"); n["why"] == nil || files(dir) != 0 {
		t.Fatalf("%v, %d files left", n, files(dir))
	}
	a.news <- state("unlinked")
	a.join(s) // and it can be linked again
}

func TestPausedAccount(t *testing.T) {
	t.Parallel()
	s, dir := newServer(t), t.TempDir()
	a := open(t, s, dir)
	a.join(s)
	s.mu.Lock()
	s.greet = func(l *line) bool {
		l.send(wa.Node{Tag: "failure", Attrs: wa.Attrs{"reason": "402", "code": "101", "expire": "3600"}})
		return true
	}
	s.mu.Unlock()
	s.drop()
	n := a.next("stopped", "offline")
	if !strings.Contains(n["why"].(string), "paused your account until") || files(dir) == 0 {
		t.Fatalf("%v, %d files", n, files(dir))
	}
	calls := s.calls
	time.Sleep(3 * time.Second)
	if s.calls != calls {
		t.Fatal("kept knocking on a closed door")
	}
	s.mu.Lock()
	s.greet = nil
	s.mu.Unlock()
	a.obey(order{Do: "again"})
	a.next("connecting")
	a.next("online")
}

func TestCancelTooLate(t *testing.T) {
	t.Parallel()
	s := newServer(t)
	s.hold = true
	a := open(t, s, t.TempDir())
	a.next("unlinked")
	a.obey(order{Do: "link"})
	a.next("linking")
	s.scan(a.next("qr")["url"].(string))
	a.next("linking")
	a.obey(order{Do: "cancel"}) // the phone was faster, so the link stays
	a.next("connecting")
	a.next("online")
}

func TestCodesChangeAndRunOut(t *testing.T) {
	t.Parallel()
	s, dir := newServer(t), t.TempDir()
	s.refs = 2
	a := open(t, s, dir)
	a.next("unlinked")
	a.obey(order{Do: "link"})
	a.next("linking")
	one := a.next("qr")["url"]
	time.Sleep(10 * time.Second)
	if two := a.next("qr")["url"]; one == two {
		t.Fatal("the code did not change")
	}
	time.Sleep(10 * time.Second)
	want(t, a.next("unlinked"), news{"why": "The QR code ran out. Get a new one and try again."})
	if files(dir) != 0 {
		t.Fatal("files left")
	}
}

func TestBrokenKey(t *testing.T) {
	t.Parallel()
	s, dir := newServer(t), t.TempDir()
	must(t, os.WriteFile(safe(dir).key(), []byte("not a key"), 0o600))
	a := open(t, s, dir)
	if n := a.next("unlinked"); n["why"] == nil {
		t.Fatal("no reason given")
	}
	a.news <- state("unlinked")
	a.join(s)
}

func TestNoInternet(t *testing.T) {
	t.Parallel()
	s := newServer(t)
	a := open(t, s, t.TempDir())
	s.http.Close()
	a.next("unlinked")
	a.obey(order{Do: "link"})
	a.next("linking")
	want(t, a.next("unlinked"), news{"why": "WhatsApp could not be reached. Check your internet."})
}

// The real WhatsApp gives a real QR code. No account needed.
func TestRealCode(t *testing.T) {
	if os.Getenv("REAL") == "" {
		t.Skip("set REAL=1 to ask the real WhatsApp")
	}
	a := open(t, nil, t.TempDir())
	a.next("unlinked")
	a.obey(order{Do: "link"})
	a.next("linking")
	if n := a.next("qr"); !strings.HasPrefix(n["url"].(string), "https://wa.me/") {
		t.Fatal("strange code")
	}
	a.obey(order{Do: "cancel"})
	a.next("unlinked")
}

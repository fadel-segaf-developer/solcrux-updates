package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/proto/waCommon"
	app "go.mau.fi/whatsmeow/proto/waConsumerApplication"
	jid "go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/mautrix-meta/pkg/messagix/socket"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
)

func TestMain(m *testing.M) {
	zerolog.SetGlobalLevel(zerolog.Disabled)
	// Nothing here ever reaches the internet: questions go to the pretend site, and every real connection is refused.
	settings = settings.WithDial(func(context.Context, string, string) (net.Conn, error) {
		dialed.Add(1)
		return nil, &net.OpError{Op: "dial", Err: errors.New("refused by the test")}
	})
	tune = func(c *httpclient.HTTPClient) { c.SetTransportOverride(fake) }
	os.Exit(m.Run())
}

// web is the pretend Facebook and Instagram. Every account has a site of its own, known by its number.
type web struct {
	mu    sync.Mutex
	sites map[string]func(r *http.Request) (*http.Response, error)
	asked map[string][]string
}

var (
	fake   = &web{sites: map[string]func(r *http.Request) (*http.Response, error){}, asked: map[string][]string{}}
	dialed atomic.Int32
)

func (w *web) RoundTrip(r *http.Request) (*http.Response, error) {
	who := ""
	for _, name := range []string{"c_user", "ds_user_id"} {
		if c, err := r.Cookie(name); err == nil {
			who = c.Value
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.asked[who] = append(w.asked[who], r.URL.Host+r.URL.Path)
	if w.sites[who] == nil {
		return nil, errors.New("no internet")
	}
	return w.sites[who](r)
}

func reply(r *http.Request, code int, body string, head ...string) *http.Response {
	h := http.Header{"Content-Type": {"text/html"}}
	for i := 0; i < len(head); i += 2 {
		h.Add(head[i], head[i+1])
	}
	return &http.Response{StatusCode: code, Status: fmt.Sprint(code), Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1, Header: h, Body: io.NopCloser(strings.NewReader(body)), Request: r}
}

// ear keeps the news.
type ear struct {
	mu  sync.Mutex
	all []news
}

func (e *ear) say(n news) {
	body, _ := json.Marshal(n) // as the app gets it
	n = news{}
	_ = json.Unmarshal(body, &n)
	e.mu.Lock()
	defer e.mu.Unlock()
	e.all = append(e.all, n)
}

func (e *ear) list(on string) (some []news) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, n := range e.all {
		if on == "" || n["on"] == on {
			some = append(some, n)
		}
	}
	return
}

func (e *ear) wait(t *testing.T, what string, ok func(n news) bool) news {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		for _, n := range e.list("") {
			if ok(n) {
				return n
			}
		}
	}
	t.Fatalf("no news: %s. There was: %v", what, e.list(""))
	return nil
}

func isState(s string) func(news) bool {
	return func(n news) bool { return n["on"] == "state" && n["state"] == s }
}

func want(t *testing.T, n news, pairs ...any) {
	t.Helper()
	for i := 0; i < len(pairs); i += 2 {
		if a, b := fmt.Sprint(n[pairs[i].(string)]), fmt.Sprint(pairs[i+1]); a != b {
			t.Errorf("%s is %q, not %q, in %v", pairs[i], a, b, n)
		}
	}
}

func testBook(t *testing.T) *book {
	t.Helper()
	all, err := safe(t.TempDir()).open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = all.Close() })
	return newBook(all)
}

func testMessenger(t *testing.T) (*messenger, *ear) {
	b, hears := testBook(t), &ear{}
	b.me = self{"1", "Me"}
	e := newEngine("messenger", "", hears.say)
	m := newMessenger(e, b).(*messenger)
	m.me = 1
	return m, hears
}

// pretend is a line without a network.
type pretend struct {
	b    *book
	stop chan error
	up   func(p *pretend)
	sent []order
	fail error
}

func (p *pretend) stay(ctx context.Context) error {
	p.up(p)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-p.stop:
		return err
	}
}
func (p *pretend) send(_ context.Context, o order) (receipt, error) {
	p.sent = append(p.sent, o)
	return receipt{id: "m1", time: 5}, p.fail
}
func (p *pretend) change(context.Context, order) error { return p.fail }
func (p *pretend) read(context.Context, order) error   { return p.fail }
func (p *pretend) load(context.Context, ticket, string) (string, string, error) {
	return "", "", p.fail
}
func (p *pretend) older(context.Context, order) (bool, error) { return true, p.fail }
func (p *pretend) leave(context.Context) error                { return p.fail }

const key = "xs-very-secret-41%3Aabcdefghijklmnop%3A2%3A1700000000"

func testEngine(t *testing.T, up func(p *pretend)) (*engine, *ear, chan *pretend) {
	hears, lines := &ear{}, make(chan *pretend, 50)
	e := newEngine("messenger", safe(filepath.Join(t.TempDir(), "a folder # with names")), hears.say)
	e.wait = func(int) time.Duration { return time.Millisecond }
	e.network.line = func(e *engine, b *book) line {
		p := &pretend{b: b, stop: make(chan error, 1), up: up}
		lines <- p
		return p
	}
	t.Cleanup(e.stop)
	return e, hears, lines
}

func TestLoginStaysAndIsLocked(t *testing.T) {
	up := func(p *pretend) {
		p.b.welcome(self{"1", "Me"}, p.b.login)
		p.b.update("7", func(r *room) { r.Who = "7" })
		p.b.call("7", "Friend")
	}
	e, hears, lines := testEngine(t, up)
	e.start()
	hears.wait(t, "nothing linked yet", isState("unlinked"))
	e.obey(order{Do: "login", Login: map[string]string{"xs": key, "c_user": "1"}})
	hears.wait(t, "linking", isState("linking"))
	p := <-lines
	for !p.b.keep() {
		time.Sleep(time.Millisecond)
	}
	e.stop()

	for _, file := range []string{e.safe.db(), e.safe.key()} {
		body, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		} else if bytes.Contains(body, []byte("secret")) || bytes.Contains(body, []byte("Friend")) || bytes.Contains(body, []byte("SQLite")) {
			t.Error("readable on the disk:", file)
		}
	}
	e.start()
	want(t, hears.wait(t, "connecting", isState("connecting")), "me", "1", "name", "Me")
	p = <-lines
	if p.b.login["xs"] != key || p.b.title(p.b.room("7")) != "Friend" {
		t.Error("something was forgotten")
	}
	for _, n := range hears.list("") {
		if strings.Contains(fmt.Sprint(n), "secret") {
			t.Error("the login is in the news:", n)
		}
	}

	e.obey(order{Do: "unlink"})
	hears.wait(t, "unlinked", isState("unlinked"))
	if !e.safe.empty() {
		t.Error("the session is still there")
	}
}

func TestEnds(t *testing.T) {
	works := func(p *pretend) { p.b.welcome(self{"1", "Me"}, p.b.login) }
	login := order{Do: "login", Login: map[string]string{"xs": key}}
	t.Run("a login that does not work is not kept", func(t *testing.T) {
		e, hears, lines := testEngine(t, func(*pretend) {})
		e.obey(login)
		(<-lines).stop <- fmt.Errorf("x: %w", httpclient.ErrCheckpointRequired)
		n := hears.wait(t, "the reason", func(n news) bool { return n["why"] != nil })
		want(t, n, "state", "unlinked")
		if !strings.Contains(n["why"].(string), "facebook.com") {
			t.Error(n)
		}
		e.stop()
		if !e.safe.empty() {
			t.Error("kept")
		}
	})
	t.Run("thrown out: forget it", func(t *testing.T) {
		e, hears, lines := testEngine(t, works)
		e.obey(login)
		(<-lines).stop <- httpclient.ErrUserIDIsZero
		want(t, hears.wait(t, "the reason", func(n news) bool { return n["why"] != nil }), "state", "unlinked")
		e.stop()
		if !e.safe.empty() {
			t.Error("kept")
		}
	})
	t.Run("something to check first: keep it and do not ask again and again", func(t *testing.T) {
		e, hears, lines := testEngine(t, works)
		e.obey(login)
		(<-lines).stop <- httpclient.ErrChallengeRequired
		hears.wait(t, "stopped", isState("stopped"))
		if e.safe.empty() || len(lines) > 0 {
			t.Error("gone, or tried again")
		}
		e.obey(order{Do: "again"})
		<-lines
	})
	t.Run("a broken line is tried again, without end if it is the internet", func(t *testing.T) {
		e, hears, lines := testEngine(t, works)
		e.obey(login)
		for range 20 {
			(<-lines).stop <- httpclient.ErrRequestFailed
		}
		<-lines
		if hears.list("state")[len(hears.list("state"))-1]["state"] == "stopped" {
			t.Error("gave up")
		}
	})
	t.Run("an answer nobody understands ends after some tries", func(t *testing.T) {
		e, hears, lines := testEngine(t, works)
		e.obey(login)
		go func() {
			for p := range lines {
				p.stop <- errors.New("what is this")
			}
		}()
		hears.wait(t, "stopped", isState("stopped"))
	})
}

func TestSendingOnce(t *testing.T) {
	e, hears, lines := testEngine(t, func(p *pretend) { p.b.welcome(self{"1", "Me"}, p.b.login) })
	e.obey(order{Do: "send", Ref: "a", Chat: "7", Text: "hi"})
	want(t, hears.wait(t, "not connected", func(n news) bool { return n["ref"] == "a" }), "error", "Messenger is not connected right now.", "unsure", nil)
	e.obey(order{Do: "login", Login: map[string]string{"xs": key}})
	p := <-lines
	for e.line() == nil || !p.b.keep() {
		time.Sleep(time.Millisecond)
	}
	e.obey(order{Do: "send", Ref: "b", Chat: "7", Text: "hi"})
	want(t, hears.wait(t, "sent", func(n news) bool { return n["ref"] == "b" }), "id", "m1", "error", nil)
	p.fail = unsure{errors.New("read wss://gateway.facebook.com/ws?token=abc: cut")}
	e.obey(order{Do: "send", Ref: "c", Chat: "7", Text: "hi"})
	n := hears.wait(t, "unsure", func(n news) bool { return n["ref"] == "c" })
	want(t, n, "unsure", true, "detail", "read (address) cut")
	if len(p.sent) != 2 {
		t.Error("sent", len(p.sent), "times")
	}
}

func TestTable(t *testing.T) {
	m, hears := testMessenger(t)
	m.seen = 1000
	m.table(&table.LSTable{
		LSDeleteThenInsertContact:  []*table.LSDeleteThenInsertContact{{Id: 7, Name: "Anna Ant"}, {Id: 8, Name: "Bo Bee"}, {Id: 9, Name: "Cy Cat"}},
		LSVerifyHybridThreadExists: []*table.LSVerifyHybridThreadExists{{ThreadKey: 777, ThreadJID: 8, ThreadType: table.ENCRYPTED_OVER_WA_ONE_TO_ONE}},
		LSDeleteThenInsertThread: []*table.LSDeleteThenInsertThread{
			{ThreadKey: 7, ThreadType: table.ONE_TO_ONE, LastActivityTimestampMs: 900, LastReadWatermarkTimestampMs: 2500, FolderName: "inbox"},
			{ThreadKey: 777, ThreadType: table.ENCRYPTED_OVER_WA_ONE_TO_ONE, LastActivityTimestampMs: 800, FolderName: "inbox"},
			{ThreadKey: 50, ThreadType: table.GROUP_THREAD, FolderName: "inbox"},
			{ThreadKey: 60, ThreadType: table.GROUP_THREAD, ThreadName: "Ads", FolderName: "pending"},
			{ThreadKey: 70, ThreadType: table.FOLDER, ThreadName: "no chat"},
		},
		LSAddParticipantIdToGroupThread: []*table.LSAddParticipantIdToGroupThread{{ThreadKey: 50, ContactId: 1}, {ThreadKey: 50, ContactId: 7}, {ThreadKey: 50, ContactId: 9}},
		LSInsertNewMessageRange:         []*table.LSInsertNewMessageRange{{ThreadKey: 7}},
		LSUpsertMessage:                 []*table.LSUpsertMessage{{ThreadKey: 7, MessageId: "mid.old", SenderId: 7, Text: "before", TimestampMs: 900}, {ThreadKey: 7, MessageId: "mid.phone", SenderId: 7, Text: "read on the phone", TimestampMs: 2000}, {ThreadKey: 7, MessageId: "mid.missed", SenderId: 7, Text: "while you were away", TimestampMs: 2600}},
	}, true)
	cards := map[string]news{}
	for _, n := range hears.list("chats") {
		for _, c := range n["list"].([]any) {
			cards[c.(map[string]any)["chat"].(string)] = c.(map[string]any)
		}
	}
	want(t, cards["7"], "name", "Anna Ant", "group", false, "sealed", false, "who", "7")
	want(t, cards["8"], "name", "Bo Bee", "sealed", true, "time", 800)
	want(t, cards["50"], "name", "Anna, Cy", "group", true, "hidden", false)
	want(t, cards["60"], "name", "Ads", "hidden", true)
	if len(cards) != 4 {
		t.Error("too many chats:", cards)
	}
	old := hears.list("message")
	want(t, old[0], "id", "mid.old", "old", true)
	want(t, old[1], "id", "mid.phone", "old", true)
	want(t, old[2], "id", "mid.missed", "old", false)
	want(t, hears.list("read")[0], "chat", "7", "time", 2500)

	m.table(&table.LSTable{
		LSInsertMessage: []*table.LSInsertMessage{
			{ThreadKey: 50, MessageId: "mid.1", SenderId: 9, Text: "hello 👋", TimestampMs: 3000, ReplySourceId: "mid.0", ReplyToUserId: 7, ReplyMessageText: "hey"},
			{ThreadKey: 7, MessageId: "mid.2", SenderId: 1, TimestampMs: 3001},
			{ThreadKey: 50, MessageId: "mid.3", SenderId: 9, IsAdminMessage: true, Text: "Cy named the group", TimestampMs: 3002},
		},
		LSInsertBlobAttachment:  []*table.LSInsertBlobAttachment{{MessageId: "mid.2", ThreadKey: 7, AttachmentType: table.AttachmentTypeImage}},
		LSUpdateTypingIndicator: []*table.LSUpdateTypingIndicator{{ThreadKey: 7, SenderId: 7, IsTyping: true}},
		LSUpsertReaction:        []*table.LSUpsertReaction{{ThreadKey: 50, MessageId: "mid.1", ActorId: 7, Reaction: "❤"}},
	}, false)
	got := hears.list("message")[3:]
	want(t, got[0], "chat", "50", "chatName", "Anna, Cy", "from", "Cy Cat", "text", "hello 👋", "mine", false, "old", false, "reply", map[string]any{"id": "mid.0", "from": "Anna Ant", "text": "hey"})
	want(t, got[1], "kind", "Photo", "mine", true)
	want(t, got[2], "kind", "Cy named the group", "text", "")
	want(t, hears.list("typing")[0], "chat", "7", "from", "Anna Ant")
	want(t, hears.list("reaction")[0], "id", "mid.1", "emoji", "❤", "mine", false)

	m.table(&table.LSTable{
		LSEditMessage:             []*table.LSEditMessage{{MessageID: "mid.1", Text: "hello again"}, {MessageID: "mid.unknown", Text: "x"}},
		LSDeleteThenInsertMessage: []*table.LSDeleteThenInsertMessage{{ThreadKey: 7, MessageId: "mid.2", IsUnsent: true}},
	}, false)
	edits := hears.list("edit")
	if len(edits) != 2 {
		t.Fatal(edits)
	}
	want(t, edits[0], "chat", "50", "text", "hello again")
	want(t, edits[1], "chat", "7", "deleted", true)
}

func TestMessengerSends(t *testing.T) {
	m, _ := testMessenger(t)
	m.b.update("7", func(r *room) { r.Who = "7" })
	var asked []socket.Task
	answer := &table.LSTable{}
	m.do = func(_ context.Context, tasks ...socket.Task) (*table.LSTable, error) {
		asked = append(asked, tasks...)
		if s, ok := tasks[0].(*socket.SendMessageTask); ok && len(answer.LSMarkOptimisticMessageFailed) == 0 {
			return &table.LSTable{LSReplaceOptimsiticMessage: []*table.LSReplaceOptimsiticMessage{{OfflineThreadingId: num(s.Otid), MessageId: "mid.new"}}}, nil
		}
		return answer, nil
	}
	got, err := m.send(t.Context(), order{Chat: "7", Text: "hi", Reply: &spot{ID: "mid.1"}})
	if err != nil || got.id != "mid.new" || got.time < time.Now().UnixMilli()-5000 {
		t.Error(got, err)
	}
	if s := asked[0].(*socket.SendMessageTask); s.ThreadId != 7 || s.Text != "hi" || s.ReplyMetaData.ReplyMessageId != "mid.1" {
		t.Error(s)
	}
	if _, err = m.send(t.Context(), order{Chat: "99", Text: "hi"}); !errors.Is(err, errNoChat) || len(asked) != 1 {
		t.Error(err)
	}
	answer = &table.LSTable{LSMarkOptimisticMessageFailed: []*table.LSMarkOptimisticMessageFailed{{Message: "no"}}}
	if _, err = m.send(t.Context(), order{Chat: "7", Text: "hi"}); !errors.Is(err, errRefused) {
		t.Error(err)
	}
	answer = &table.LSTable{LSEditMessage: []*table.LSEditMessage{{MessageID: "mid.new", Text: "hi"}}}
	if err = m.change(t.Context(), order{Do: "edit", Chat: "7", Text: "ho", spot: spot{ID: "mid.new"}}); !errors.Is(err, errRefused) {
		t.Error(err)
	}
	answer = &table.LSTable{}
	if err = m.change(t.Context(), order{Do: "delete", Chat: "7", spot: spot{ID: "mid.new"}}); err != nil || asked[len(asked)-1].(*socket.DeleteMessageTask).MessageId != "mid.new" {
		t.Error(err)
	}
}

func TestSealedMessages(t *testing.T) {
	m, hears := testMessenger(t)
	m.b.call("8", "Bo Bee")
	at := jid.NewJID("8", jid.MessengerServer)
	say := func(id string, p *app.ConsumerApplication_Payload) {
		m.hearSealed(nil, &events.FBMessage{Info: jid.MessageInfo{ID: id, Timestamp: time.UnixMilli(5000), MessageSource: jid.MessageSource{Chat: at, Sender: at}}, Message: &app.ConsumerApplication{Payload: p}})
	}
	content := func(c *app.ConsumerApplication_Content) *app.ConsumerApplication_Payload {
		return &app.ConsumerApplication_Payload{Payload: &app.ConsumerApplication_Payload_Content{Content: c}}
	}
	first := &waCommon.MessageKey{ID: proto.String("11")}
	say("11", content(&app.ConsumerApplication_Content{Content: &app.ConsumerApplication_Content_MessageText{MessageText: words("psst")}}))
	say("12", content(&app.ConsumerApplication_Content{Content: &app.ConsumerApplication_Content_EditMessage{EditMessage: &app.ConsumerApplication_EditMessage{Key: first, Message: words("psst!")}}}))
	say("13", content(&app.ConsumerApplication_Content{Content: &app.ConsumerApplication_Content_ReactionMessage{ReactionMessage: &app.ConsumerApplication_ReactionMessage{Key: first, Text: proto.String("😮")}}}))
	say("14", content(&app.ConsumerApplication_Content{Content: &app.ConsumerApplication_Content_ImageMessage{ImageMessage: &app.ConsumerApplication_ImageMessage{Caption: words("look")}}}))
	say("15", &app.ConsumerApplication_Payload{Payload: &app.ConsumerApplication_Payload_ApplicationData{ApplicationData: &app.ConsumerApplication_ApplicationData{ApplicationContent: &app.ConsumerApplication_ApplicationData_Revoke{Revoke: &app.ConsumerApplication_RevokeMessage{Key: first}}}}})
	m.hearSealed(nil, &events.UndecryptableMessage{Info: jid.MessageInfo{ID: "16", MessageSource: jid.MessageSource{Chat: at, Sender: at}}})

	got := hears.list("message")
	if len(got) != 3 {
		t.Fatal(got)
	}
	want(t, got[0], "id", "sealed:11", "chat", "8", "from", "Bo Bee", "text", "psst", "sealed", true, "mine", false)
	want(t, got[1], "kind", "Photo", "text", "look")
	want(t, got[2], "locked", true)
	want(t, hears.list("edit")[0], "id", "sealed:11", "text", "psst!")
	want(t, hears.list("edit")[1], "id", "sealed:11", "deleted", true)
	want(t, hears.list("reaction")[0], "id", "sealed:11", "emoji", "😮")
	if r := m.b.room("8"); !r.Sealed || whereTo("8", r) != at {
		t.Error("not an encrypted chat:", r)
	}
}

func TestInstagram(t *testing.T) {
	b, hears := testBook(t), &ear{}
	b.me = self{"1", "Me"}
	g := newInstagram(newEngine("instagram", "", hears.say), b).(*instagram)
	g.thread(&slidetypes.ThreadInfo{ID: "t1", ThreadID: "340", Users: []*slidetypes.User{{InteropMessagingUserFBID: 7, FullName: "Anna Ant", ID: "70"}}})
	g.thread(&slidetypes.ThreadInfo{ID: "t2", IsGroup: true, ThreadTitle: "Trip", Users: []*slidetypes.User{{InteropMessagingUserFBID: 7, FullName: "Anna Ant"}, {InteropMessagingUserFBID: 8, Username: "bo"}}})
	tell := func(chat string, what slidetypes.DeltaEvent) {
		if err := g.hear(t.Context(), &slidetypes.Delta{ThreadIGID: chat, Data: what}); err != nil {
			t.Error(err)
		}
	}
	tell("t1", &slidetypes.NewMessageEvent{Message: &slidetypes.Message{ID: "mid.1", SenderFBID: 7, TextBody: "hi", Content: slidetypes.MessageContentWrapper{Content: &slidetypes.MessageContentText{TextBody: "hi"}}}})
	tell("t2", &slidetypes.NewMessageEvent{Message: &slidetypes.Message{ID: "mid.2", SenderFBID: 1, Content: slidetypes.MessageContentWrapper{Content: &slidetypes.MessageContentImage{}}, RepliedToMessage: &slidetypes.Message{ID: "mid.1", SenderFBID: 7, TextBody: "hi"}}})
	tell("t1", &slidetypes.EditMessageEvent{MessageID: "mid.1", TextBody: "hi!"})
	tell("t1", &slidetypes.DeleteMessageEvent{MessageID: "mid.1"})
	tell("t1", &slidetypes.CreateReactionEvent{MessageID: "mid.1", Reaction: slidetypes.Reaction{Reaction: "😂", SenderFBID: 7}})
	got := hears.list("message")
	want(t, got[0], "chat", "t1", "chatName", "Anna Ant", "group", false, "from", "Anna Ant", "text", "hi", "mine", false)
	want(t, got[1], "chat", "t2", "chatName", "Trip", "group", true, "kind", "Photo", "mine", true, "reply", map[string]any{"id": "mid.1", "from": "Anna Ant", "text": "hi"})
	want(t, hears.list("edit")[0], "text", "hi!")
	want(t, hears.list("edit")[1], "deleted", true)
	want(t, hears.list("reaction")[0], "emoji", "😂", "from", "Anna Ant")

	_ = g.hear(t.Context(), &slidetypes.SeqIDUpdate{SeqID: 44, Timestamp: time.Now()})
	if again := newInstagram(g.e, b).(*instagram); !again.cli.HasSeqID() {
		t.Error("the place is forgotten")
	}
	_ = g.hear(t.Context(), &slidetypes.ResnapshotRequired{})
	if again := newInstagram(g.e, b).(*instagram); again.cli.HasSeqID() {
		t.Error("the old place is still there")
	}
}

// Should the library ever go around the pretend site, the dialer has to stop it.
func TestNoWayOut(t *testing.T) {
	was := tune
	tune = func(*httpclient.HTTPClient) {}
	defer func() { tune = was }()
	for _, net := range []string{"messenger", "instagram"} {
		before, hears := dialed.Load(), &ear{}
		e := newEngine(net, safe(t.TempDir()), hears.say)
		e.obey(order{Do: "login", Login: map[string]string{"xs": key, "c_user": "1", "datr": "d", "sessionid": key, "csrftoken": "c", "ds_user_id": "1"}})
		for end := time.Now().Add(40 * time.Second); dialed.Load() == before && time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		}
		e.stop()
		if dialed.Load() == before {
			t.Error(net, "does not use our dialer")
		}
	}
}

// The real library against a pretend site: what does the app get to hear?
func TestRealLibrary(t *testing.T) {
	type site = func(r *http.Request) (*http.Response, error)
	sendTo := func(where string) site {
		return func(r *http.Request) (*http.Response, error) {
			if r.URL.String() == where {
				return reply(r, 200, "<html><body>please log in</body></html>"), nil
			}
			return reply(r, 302, "", "Location", where), nil
		}
	}
	page := func(r *http.Request) (*http.Response, error) {
		return reply(r, 200, "<html><body>hello</body></html>"), nil
	}
	for i, c := range []struct {
		name, net string
		site      site
		says      string
	}{
		{"no internet", "messenger", nil, "could not be reached"},
		{"no internet", "instagram", nil, "could not be reached"},
		{"sent back to the login page", "messenger", sendTo("https://www.facebook.com/login.php?next=x"), "ended this login"},
		{"sent back to the login page", "instagram", sendTo("https://www.instagram.com/accounts/login/"), "did not recognise this login"},
		{"something to check", "messenger", sendTo("https://www.facebook.com/checkpoint/828281030927956/"), "check something first"},
		{"something to check", "instagram", sendTo("https://www.instagram.com/challenge/?next=/"), "check something first"},
		{"a page nobody knows", "messenger", page, "does not understand"},
		{"a page nobody knows", "instagram", page, "did not recognise this login"},
	} {
		t.Run(c.net+": "+c.name, func(t *testing.T) {
			t.Parallel() // the library itself tries for 45 seconds before it says there is no internet
			who := strconv.Itoa(100 + i)
			fake.mu.Lock()
			fake.sites[who] = c.site
			fake.mu.Unlock()
			hears := &ear{}
			e := newEngine(c.net, safe(t.TempDir()), hears.say)
			defer e.stop()
			e.obey(order{Do: "login", Login: map[string]string{"xs": key, "c_user": who, "datr": "d", "sessionid": key, "csrftoken": "c", "ds_user_id": who}})
			var n news
			for end := time.Now().Add(55 * time.Second); n == nil && time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
				for _, s := range hears.list("state") {
					if s["why"] != nil {
						n = s
					}
				}
			}
			if n == nil {
				t.Fatal("no end", hears.list(""))
			}
			want(t, n, "state", "unlinked")
			if !strings.Contains(n["why"].(string), c.says) || strings.Contains(fmt.Sprint(n), "secret") {
				t.Error(n)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if len(fake.asked[who]) == 0 {
				t.Error("the pretend site was never asked")
			}
		})
	}
}

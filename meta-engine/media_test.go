package main

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waCommon"
	app "go.mau.fi/whatsmeow/proto/waConsumerApplication"
	"go.mau.fi/whatsmeow/proto/waMediaTransport"
	jid "go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/responses"
	"go.mau.fi/mautrix-meta/pkg/messagix/socket"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
)

const pic = "https://scontent.xx.fbcdn.net/v/photo.jpg?oe=7FFFFFFF"

type road func(r *http.Request) (*http.Response, error)

func (f road) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func media(t *testing.T, n news) map[string]any {
	t.Helper()
	list, _ := n["media"].([]any)
	if len(list) != 1 {
		t.Fatal("no file in", n)
	}
	return list[0].(map[string]any)
}

func TestOnlyTheirServers(t *testing.T) {
	for address, ok := range map[string]bool{
		pic: true, "https://cdn.fbsbx.com/v/a.pdf": true, "https://scontent.cdninstagram.com/a": true, "http://scontent.xx.fbcdn.net/a": false, "https://fbcdn.net.evil.example/a": false, "https://evilfbcdn.net/a": false,
		"https://scontent.xx.fbcdn.net:8080/a": false, "https://me@scontent.xx.fbcdn.net/a": false, "https://127.0.0.1/a": false, "file:///C:/Windows/win.ini": false, "": false,
	} {
		if good(address) != ok {
			t.Error(address, "is", !ok)
		}
	}
}

func TestLoad(t *testing.T) {
	was := carrier.Transport
	defer func() { carrier.Transport = was }()
	asked := []string{}
	carrier.Transport = road(func(r *http.Request) (*http.Response, error) {
		asked = append(asked, r.URL.Host+r.URL.Path)
		switch r.URL.Path {
		case "/away":
			return reply(r, 302, "", "Location", "https://evil.example/x"), nil
		case "/old":
			return reply(r, 403, "no"), nil
		case "/empty":
			return reply(r, 200, ""), nil
		}
		if len(r.Cookies()) > 0 {
			t.Error("the login goes along")
		}
		return reply(r, 200, "a picture"), nil
	})
	hears := &ear{}
	e := newEngine("messenger", "", hears.say)
	e.drop = t.TempDir()
	m, _ := testMessenger(t)
	get := func(token string) news {
		before := len(hears.list("file"))
		e.fetch(order{Ref: "r", Token: token})
		return hears.list("file")[before]
	}
	want(t, get("x"), "error", "Messenger does not have this file any more.")
	want(t, get(ticket{URL: pic}.String()), "error", "Messenger is not connected right now.")
	e.setLine(m)
	n := get(ticket{URL: pic, Mime: "image/jpeg"}.String())
	if body, err := os.ReadFile(n["path"].(string)); err != nil || string(body) != "a picture" || n["mime"] != "text/html" || !strings.HasPrefix(n["path"].(string), e.drop) {
		t.Error(n, err)
	}
	for _, bad := range []string{"https://scontent.xx.fbcdn.net/away", "https://scontent.xx.fbcdn.net/old", "https://scontent.xx.fbcdn.net/empty", "https://evil.example/x", ""} {
		if n := get(ticket{URL: bad}.String()); n["error"] == nil || n["path"] != nil {
			t.Error(bad, n)
		}
	}
	for _, a := range asked {
		if !strings.Contains(a, "fbcdn.net") {
			t.Error("asked", a)
		}
	}
	if left, _ := os.ReadDir(e.drop); len(left) != 1 {
		t.Error("files left over:", left)
	}
}

func TestPicturesArrive(t *testing.T) {
	m, hears := testMessenger(t)
	m.table(&table.LSTable{
		LSDeleteThenInsertContact: []*table.LSDeleteThenInsertContact{{Id: 7, Name: "Anna Ant", ProfilePictureUrl: pic}},
		LSDeleteThenInsertThread:  []*table.LSDeleteThenInsertThread{{ThreadKey: 7, ThreadType: table.ONE_TO_ONE, FolderName: "inbox"}},
		LSInsertMessage:           []*table.LSInsertMessage{{ThreadKey: 7, MessageId: "mid.1", SenderId: 7, TimestampMs: 5}, {ThreadKey: 7, MessageId: "mid.2", SenderId: 7, TimestampMs: 6}},
		LSInsertBlobAttachment: []*table.LSInsertBlobAttachment{
			{MessageId: "mid.1", ThreadKey: 7, AttachmentType: table.AttachmentTypeImage, PreviewUrl: pic, PreviewWidth: 40, PreviewHeight: 30},
			{MessageId: "mid.2", ThreadKey: 7, AttachmentType: table.AttachmentTypeFile, PlayableUrl: "https://evil.example/x.exe", Filename: "x.exe"},
		},
		LSMarkThreadRead:    []*table.LSMarkThreadRead{{ThreadKey: 7, LastReadWatermarkTimestampMs: 50}},
		LSUpdateReadReceipt: []*table.LSUpdateReadReceipt{{ThreadKey: 7, ContactId: 7, ReadWatermarkTimestampMs: 60}},
	}, false)
	got := hears.list("message")
	p := media(t, got[0])
	want(t, p, "type", "photo", "w", 40, "h", 30)
	if back, err := readTicket(p["token"].(string)); err != nil || back.URL != pic || got[0]["kind"] != nil {
		t.Error(back, err, got[0])
	}
	want(t, got[1], "kind", "File", "media", nil)
	want(t, hears.list("read")[0], "chat", "7", "time", 50)
	want(t, hears.list("receipt")[0], "chat", "7", "who", "7", "read", true, "time", 60)
	first := hears.list("people")[0]["list"].([]any)[0].(map[string]any)["pic"]
	if same := m.b.face("7", strings.Replace(pic, "?", "?new=1&", 1)); same != first || first == nil {
		t.Error("the same picture got another ticket")
	}
	if other := m.b.face("7", strings.Replace(pic, "photo", "other", 1)); other == first || m.b.face("7", "https://evil.example/a") != "" {
		t.Error("a new picture is not noticed")
	}
	if u, _ := url.Parse("https://a.fbcdn.net/x?oe=5F000000"); !past(u) {
		t.Error("an old address counts as good")
	}
}

func TestReactAndRead(t *testing.T) {
	m, _ := testMessenger(t)
	m.b.update("7", func(r *room) { r.Who = "7" })
	var asked []socket.Task
	m.do = func(_ context.Context, tasks ...socket.Task) (*table.LSTable, error) {
		asked = append(asked, tasks...)
		return &table.LSTable{}, nil
	}
	if err := m.change(t.Context(), order{Do: "react", Chat: "7", Emoji: "❤", spot: spot{ID: "mid.1", Who: "7"}}); err != nil {
		t.Error(err)
	}
	if x := asked[0].(*socket.SendReactionTask); x.Reaction != "❤" || x.MessageID != "mid.1" || x.ActorID != 1 || x.ThreadKey != 7 {
		t.Error(x)
	}
	if err := m.read(t.Context(), order{Chat: "7", spot: spot{ID: "mid.1", Time: 77}}); err != nil || asked[1].(*socket.ThreadMarkReadTask).LastReadWatermarkTs != 77 {
		t.Error(err, asked[1])
	}
	if err := m.read(t.Context(), order{Chat: "9", spot: spot{ID: "mid.1"}}); !errors.Is(err, errNoChat) {
		t.Error(err)
	}

	e, hears, _ := testEngine(t, func(p *pretend) {})
	e.setLine(&pretend{})
	e.obey(order{Do: "react", Chat: "7", Emoji: "❤", spot: spot{ID: "mid.1"}})
	want(t, hears.wait(t, "the reaction", func(n news) bool { return n["on"] == "reaction" }), "id", "mid.1", "mine", true, "emoji", "❤")
	e.setLine(&pretend{fail: errRefused})
	e.obey(order{Do: "react", Chat: "7", Emoji: "", spot: spot{ID: "mid.1"}})
	want(t, hears.wait(t, "the refusal", func(n news) bool { return n["on"] == "error" }), "what", "react", "error", "Messenger said no to that.")
}

func TestSealedPicture(t *testing.T) {
	m, hears := testMessenger(t)
	at := jid.NewJID("8", jid.MessengerServer)
	from := jid.MessageSource{Chat: at, Sender: at}
	key := &waMediaTransport.WAMediaTransport{Integral: &waMediaTransport.WAMediaTransport_Integral{MediaKey: []byte("key"), DirectPath: proto.String("/v/x")}, Ancillary: &waMediaTransport.WAMediaTransport_Ancillary{Mimetype: proto.String("image/jpeg"), FileLength: proto.Uint64(9)}}
	inside, _ := proto.Marshal(&waMediaTransport.ImageTransport{Integral: &waMediaTransport.ImageTransport_Integral{Transport: key}, Ancillary: &waMediaTransport.ImageTransport_Ancillary{Width: proto.Uint32(40)}})
	m.hearSealed(nil, &events.FBMessage{Info: jid.MessageInfo{ID: "1", Timestamp: time.UnixMilli(5000), MessageSource: from}, Message: &app.ConsumerApplication{Payload: &app.ConsumerApplication_Payload{Payload: &app.ConsumerApplication_Payload_Content{Content: &app.ConsumerApplication_Content{
		Content: &app.ConsumerApplication_Content_ImageMessage{ImageMessage: &app.ConsumerApplication_ImageMessage{Caption: words("look"), Image: &waCommon.SubProtocol{Payload: inside, Version: proto.Int32(1)}}},
	}}}}})
	n := hears.list("message")[0]
	p := media(t, n)
	want(t, p, "type", "photo", "mime", "image/jpeg", "size", 9, "w", 40)
	if back, err := readTicket(p["token"].(string)); err != nil || len(back.Key) == 0 || back.Type != "WhatsApp Image Keys" || n["text"] != "look" {
		t.Error(back, err, n)
	}
	m.hearSealed(nil, &events.Receipt{MessageSource: from, MessageIDs: []string{"2"}, Timestamp: time.UnixMilli(9), Type: jid.ReceiptTypeRead})
	m.hearSealed(nil, &events.Receipt{MessageSource: from, MessageIDs: []string{"1"}, Timestamp: time.UnixMilli(9), Type: jid.ReceiptTypeReadSelf})
	want(t, hears.list("receipt")[0], "id", "sealed:2", "read", true, "who", "8")
	want(t, hears.list("read")[0], "id", "sealed:1", "chat", "8")
}

func TestInstagramPicture(t *testing.T) {
	g := newInstagram(newEngine("instagram", "", (&ear{}).say), testBook(t)).(*instagram)
	hears := &ear{}
	g.e.say = hears.say
	g.thread(&slidetypes.ThreadInfo{ID: "t1", ThreadID: "340", Users: []*slidetypes.User{{InteropMessagingUserFBID: 7, FullName: "Anna Ant", ID: "70", ProfilePicURL: "https://scontent.cdninstagram.com/a.jpg?oe=7FFFFFFF"}}})
	if p := hears.list("people")[0]["list"].([]any)[0].(map[string]any); p["pic"] == nil || p["who"] != "7" {
		t.Error(p)
	}
	_ = g.hear(t.Context(), &slidetypes.Delta{ThreadIGID: "t1", Data: &slidetypes.NewMessageEvent{Message: &slidetypes.Message{ID: "mid.1", SenderFBID: 7, Content: slidetypes.MessageContentWrapper{Content: &slidetypes.MessageContentVideo{Videos: []*slidetypes.Attachment{{AttachmentCDNURL: "https://scontent.cdninstagram.com/v.mp4", PreviewCDNURL: pic}}}}}}})
	p := media(t, hears.list("message")[0])
	want(t, p, "type", "video")
	if p["preview"] == nil {
		t.Error("no still picture")
	}
}

func TestInstagramShared(t *testing.T) {
	g := newInstagram(newEngine("instagram", "", (&ear{}).say), testBook(t)).(*instagram)
	g.thread(&slidetypes.ThreadInfo{ID: "t1", ThreadID: "340", Users: []*slidetypes.User{{InteropMessagingUserFBID: 7, FullName: "Anna Ant", ID: "70"}}})
	still := &slidetypes.XMAPreviewImage{URL: pic, Width: 360, Height: 640}
	say := func(c *slidetypes.MessageContentXMA) map[string]any {
		hears := &ear{}
		g.e.say = hears.say
		_ = g.hear(t.Context(), &slidetypes.Delta{ThreadIGID: "t1", Data: &slidetypes.NewMessageEvent{Message: &slidetypes.Message{ID: "mid.x", SenderFBID: 7, Content: slidetypes.MessageContentWrapper{Content: c}}}})
		return hears.list("message")[0]
	}
	n := say(&slidetypes.MessageContentXMA{XMATextBody: "look at this", XMA: &slidetypes.XMAContent{HeaderTitleText: "iconic_viral", TargetID: "3214", TargetURL: "https://www.instagram.com/reel/DAbCdEfGhIj/?igsh=abc", PreviewImage: still}})
	want(t, n, "text", "look at this\nReel from iconic_viral\nhttps://www.instagram.com/reel/DAbCdEfGhIj/", "kind", nil)
	p := media(t, n)
	want(t, p, "type", "video")
	if back, err := readTicket(p["token"].(string)); err != nil || back.Post != "3214" || back.Code != "DAbCdEfGhIj" || p["preview"] == nil {
		t.Error(back, err, p)
	}
	n = say(&slidetypes.MessageContentXMA{XMA: &slidetypes.XMAContent{TargetURL: "https://www.instagram.com/reel/BA/"}})
	if back, _ := readTicket(media(t, n)["token"].(string)); back.Post != "64" {
		t.Error("the number of the post", back)
	}
	n = say(&slidetypes.MessageContentXMA{XMA: &slidetypes.XMAContent{HeaderTitleText: "anna", TargetURL: "https://www.instagram.com/p/DAbCdEfGhIj/", XMAPreviewImage: still}})
	want(t, n, "text", "Post from anna\nhttps://www.instagram.com/p/DAbCdEfGhIj/")
	want(t, media(t, n), "type", "photo")
	n = say(&slidetypes.MessageContentXMA{XMATextBody: "https://example.com/a", XMA: &slidetypes.XMAContent{TitleText: "A page", TargetURL: "https://l.instagram.com/?u=https%3A%2F%2Fexample.com%2Fa&e=1"}})
	want(t, n, "text", "https://example.com/a\nA page", "media", nil)
	want(t, say(&slidetypes.MessageContentXMA{XMA: &slidetypes.XMAContent{TargetURL: "javascript:alert(1)"}}), "kind", "Shared", "text", "")
}

func TestFilm(t *testing.T) {
	small, big, bad := responses.VideoVersions{URL: "https://scontent.cdninstagram.com/s.mp4", Width: 2, Height: 2}, responses.VideoVersions{URL: "https://scontent.cdninstagram.com/b.mp4", Width: 9, Height: 9}, responses.VideoVersions{URL: "https://evil.example/b.mp4", Width: 9, Height: 9}
	for address, all := range map[string]*responses.FetchMediaResponse{
		big.URL:   {Items: []*responses.Items{{VideoVersions: []responses.VideoVersions{small, big}}}},
		small.URL: {Items: []*responses.Items{{CarouselMedia: []*responses.Items{{}, {VideoVersions: []responses.VideoVersions{small}}}}}},
		"":        {Items: []*responses.Items{{VideoVersions: []responses.VideoVersions{bad}}, nil}},
	} {
		if got := film(all); got != address {
			t.Error(got, "is not", address)
		}
	}
}

func TestMessengerShared(t *testing.T) {
	x := &table.WrappedXMA{LSInsertXmaAttachment: &table.LSInsertXmaAttachment{TitleText: "A cat", PreviewUrl: pic, PlayableUrl: "https://video.xx.fbcdn.net/c.mp4", PreviewWidth: 300, PreviewHeight: 200}, CTA: &table.LSInsertAttachmentCta{ActionUrl: "https://l.facebook.com/l.php?u=https%3A%2F%2Fwww.facebook.com%2Freel%2F55&h=x"}}
	text, all := sharedThing(x, "haha")
	if text != "haha\nA cat\nhttps://www.facebook.com/reel/55" || len(all) != 1 || all[0]["type"] != "video" || all[0]["preview"] == nil {
		t.Error(text, all)
	}
	x.PlayableUrl = ""
	if _, all = sharedThing(x, ""); len(all) != 1 || all[0]["type"] != "photo" {
		t.Error(all)
	}
}

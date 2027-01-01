package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-meta/pkg/instameow"
	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/cookies"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/mautrix-meta/pkg/messagix/methods"
	"go.mau.fi/mautrix-meta/pkg/messagix/types"
)

// instagram is one connection to Instagram's direct messages.
type instagram struct {
	e    *engine
	b    *book
	cli  *instameow.Client
	jar  *cookies.Cookies
	seen int64
	lost chan error
	mu   sync.Mutex
}

// bookmark is how far we have read. With it Instagram hands over what came while the PC was off.
type bookmark struct {
	Place int64
	Time  time.Time
}

func newInstagram(e *engine, b *book) line {
	g := &instagram{e: e, b: b, jar: jarOf(types.Instagram, b), seen: b.newest(), lost: make(chan error, 1)}
	var mark bookmark
	_ = b.box.each("mark", func(_ string, body []byte) { mark = readMark(body) })
	g.cli = instameow.NewClient(instameow.ClientParams{Cookies: g.jar, Log: zerolog.Nop(), Settings: settings, SeqID: mark.Place, SeqIDTS: mark.Time, EventHandler: g.hear, DisableTyping: true})
	tune(g.cli.GetHTTP())
	return g
}

func (g *instagram) end(err error) {
	select {
	case g.lost <- err:
	default:
	}
}

func (g *instagram) stay(ctx context.Context) error {
	if g.cli.HasSeqID() && g.b.keep() {
		if _, err := g.cli.ReloadIndex(ctx); err != nil {
			return err
		}
		g.b.welcome(self{}, plainJar(g.jar))
		g.e.say(news{"on": "chats", "list": g.b.cards()})
	} else {
		who, box, err := g.cli.LoadIndex(ctx)
		if err != nil {
			return err
		}
		me := num(g.cli.GetOwnFBID())
		g.b.welcome(self{me, cmp.Or(who.GetName(), who.GetUsername())}, plainJar(g.jar))
		g.b.call(me, cmp.Or(who.GetName(), who.GetUsername()))
		for _, t := range box.ThreadsByFolder.Edges {
			g.thread(t.Node.AsIGDirectThread)
		}
		g.e.say(news{"on": "chats", "list": g.b.cards()})
		for _, t := range box.ThreadsByFolder.Edges {
			if t := t.Node.AsIGDirectThread; t != nil && t.SlideMessages != nil {
				for _, i := range t.SlideMessages.Edges {
					g.message(ctx, t.ID, i.Node, true)
				}
			}
		}
		g.b.put("mark", "", bookmark{box.UQSeqID, time.Now()})
	}
	on, cancel := context.WithCancel(ctx)
	gone := make(chan struct{})
	go func() { defer close(gone); g.cli.Connect(on) }()
	defer func() {
		cancel()
		g.cli.Disconnect()
		<-gone
		g.b.welcome(self{}, plainJar(g.jar))
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-g.lost:
		return err
	case <-gone:
		select {
		case err := <-g.lost:
			return err
		default:
			return errReload
		}
	case <-time.After(refresh):
		return errReload
	}
}

// hear gets everything that happens. An error from here stops the connection.
func (g *instagram) hear(ctx context.Context, what slidetypes.ClientEvent) error {
	switch what := what.(type) {
	case *slidetypes.Connected:
		g.e.say(state("online", g.b.hello()))
	case *slidetypes.Disconnected:
		g.e.say(state("offline", g.b.hello()))
		if what.FailureCount > 5 {
			g.end(errReload)
			return errReload
		}
	case *slidetypes.AuthError:
		g.end(what.Error)
	case *slidetypes.ResnapshotRequired:
		_ = g.b.box.drop("mark", "") // too long ago: start from the list of chats again
		g.end(errReload)
	case *slidetypes.SeqIDUpdate:
		g.b.put("mark", "", bookmark{what.SeqID, what.Timestamp})
	case *slidetypes.Delta:
		g.mu.Lock()
		defer g.mu.Unlock()
		g.delta(ctx, what)
	}
	return nil
}

func (g *instagram) person(u *slidetypes.User) string {
	if u == nil || u.InteropMessagingUserFBID == 0 {
		return ""
	}
	who := num(u.InteropMessagingUserFBID)
	if cards := g.b.call(who, cmp.Or(u.FullName, u.Username)); len(cards) > 0 {
		g.e.say(news{"on": "chats", "list": cards})
	}
	n := news{"who": who, "name": cmp.Or(u.FullName, u.Username)}
	if pic := g.b.face(who, u.ProfilePicURL); pic != "" {
		n["pic"] = pic
	}
	g.e.say(news{"on": "people", "list": []news{n}})
	return who
}

func (g *instagram) thread(t *slidetypes.ThreadInfo) news {
	if t == nil || t.ID == "" {
		return nil
	}
	var all []string
	for _, u := range t.Users {
		if who := g.person(u); who != "" {
			all = append(all, who)
		}
	}
	return g.b.update(t.ID, func(r *room) {
		r.Thread, r.Time = t.ThreadID, max(r.Time, t.LastActivityTimestampMS.UnixMilli())
		if r.Group = t.IsGroup || len(t.Users) > 1; r.Group {
			r.Name, r.Members = t.ThreadTitle, all
		} else if len(all) > 0 {
			r.Who = all[0]
		}
		r.Hidden = slices.Contains([]string{"PENDING", "SPAM", "pending", "spam"}, cmp.Or(t.Folder, t.SystemFolder))
	})
}

// room gives a chat we may not know yet.
func (g *instagram) room(ctx context.Context, chat string) *room {
	if r := g.b.room(chat); r != nil {
		return r
	}
	if answer, err := g.cli.GetThread(ctx, slidetypes.MakeGetThreadInfoRequest(chat)); err == nil && answer != nil {
		if card := g.thread(answer.ThreadInfo.AsIGDirectThread); card != nil {
			g.e.say(news{"on": "chats", "list": []news{card}})
		}
	}
	return g.b.room(chat)
}

func (g *instagram) delta(ctx context.Context, d *slidetypes.Delta) {
	chat := d.ThreadIGID
	switch what := d.Data.(type) {
	case *slidetypes.NewMessageEvent:
		g.message(ctx, chat, what.Message, false)
	case *slidetypes.AdminMessageEvent:
		g.message(ctx, chat, what.Message, false)
	case *slidetypes.EditMessageEvent:
		g.e.say(news{"on": "edit", "id": what.MessageID, "chat": chat, "text": what.TextBody})
	case *slidetypes.DeleteMessageEvent:
		g.e.say(news{"on": "edit", "id": what.MessageID, "chat": chat, "deleted": true})
	case *slidetypes.CreateReactionEvent:
		who := num(what.Reaction.SenderFBID)
		g.e.say(news{"on": "reaction", "id": what.MessageID, "chat": chat, "who": who, "from": g.b.name(who), "mine": who == g.me(), "emoji": what.Reaction.Reaction})
	case *slidetypes.MarkReadEvent: // by you, maybe on your phone
		g.e.say(news{"on": "read", "chat": chat, "time": what.ReadTimestampMS.UnixMilli()})
	case *slidetypes.ReadReceiptEvent:
		if at, who := what.ReadReceipt.WatermarkTimestampMS.UnixMilli(), num(what.ReadReceipt.ParticipantFBID); who == g.me() {
			g.e.say(news{"on": "read", "chat": chat, "time": at})
		} else if at > 0 {
			g.e.say(news{"on": "receipt", "chat": chat, "who": who, "read": true, "time": at})
		}
	case *slidetypes.UpdateThreadNameEvent:
		if g.b.room(chat) != nil {
			if card := g.b.update(chat, func(r *room) { r.Name = what.ThreadName }); card != nil {
				g.e.say(news{"on": "chats", "list": []news{card}})
			}
		}
	}
}

func (g *instagram) me() string {
	id, _ := g.b.hello()["me"].(string)
	return id
}

func (g *instagram) message(ctx context.Context, chat string, w *slidetypes.Message, old bool) {
	if w == nil || w.ID == "" {
		return
	}
	r := g.room(ctx, chat)
	if r == nil {
		return
	}
	if w.Sender != nil {
		g.person(&w.Sender.UserDict)
	}
	who, text, kind := num(w.SenderFBID), w.TextBody, ""
	switch c := w.Content.Content.(type) {
	case *slidetypes.MessageContentText:
		text = cmp.Or(c.TextBody, text)
	case *slidetypes.MessageContentAdminText:
		kind, text = cmp.Or(text, w.IGDSnippet, "Something changed in this chat"), ""
	case *slidetypes.MessageContentImage:
		kind = "Photo"
	case *slidetypes.MessageContentVideo:
		kind = "Video"
	case *slidetypes.MessageContentAudio:
		kind = "Voice message"
	case *slidetypes.MessageContentAnimatedMedia:
		kind = "GIF"
	case *slidetypes.MessageContentRavenImage, *slidetypes.MessageContentRavenVideo:
		kind = "Photo or video to see once, on your phone"
	case *slidetypes.MessageContentMultiMedia:
		kind = strconv.Itoa(len(c.Attachments)) + " photos and videos"
	case *slidetypes.MessageContentSticker, *slidetypes.MessageContentMusicSticker:
		kind = "Sticker"
	case *slidetypes.MessageContentXMA:
		kind, text = "Shared", cmp.Or(c.XMATextBody, text)
		if c.XMA != nil {
			if title := cmp.Or(c.XMA.HeaderTitleText, c.XMA.TitleText, c.XMA.XMATitle); title != "" {
				kind += ": " + title
			}
		}
	}
	if kind == "" && text == "" {
		kind = "Something SOLCRUX cannot show yet"
	}
	time := w.TimestampMS.UnixMilli()
	n := news{"on": "message", "id": w.ID, "chat": chat, "chatName": g.title(r), "group": r.Group, "mine": who == g.me(), "who": who, "from": g.b.name(who), "time": time, "text": text, "old": old}
	if all := views(w.Content.Content); len(all) > 0 {
		n["media"] = all
	} else if kind != "" {
		n["kind"] = kind
	}
	if q := w.RepliedToMessage; q != nil {
		n["reply"] = news{"id": q.ID, "from": g.b.name(num(q.SenderFBID)), "text": q.TextBody}
	}
	g.b.note(w.ID, chat, time)
	g.e.say(n)
}

func (g *instagram) title(r *room) string {
	g.b.mu.Lock()
	defer g.b.mu.Unlock()
	return g.b.title(r)
}

// doubt: after these it may have gone out anyway.
func doubt(err error) error {
	var wrong *types.ErrorResponse
	switch {
	case errors.Is(err, httpclient.ErrTokenInvalidated), errors.Is(err, httpclient.ErrChallengeRequired), errors.Is(err, httpclient.ErrCheckpointRequired),
		errors.Is(err, httpclient.ErrConsentRequired), errors.Is(err, httpclient.ErrAccountSuspended), errors.Is(err, httpclient.ErrRateLimited):
		return err
	case errors.As(err, &wrong), errors.As(err, new(*types.GraphQLError)):
		return errRefused
	}
	return unsure{err}
}

func (g *instagram) send(ctx context.Context, o order) (receipt, error) {
	if g.b.room(o.Chat) == nil {
		return receipt{}, errNoChat
	} else if !g.cli.IsAuthenticated() {
		return receipt{}, errOffline
	}
	from := "igd_web_chat_tab:in_thread" // what Instagram's own page says
	ask := &slidetypes.SendTextRequest{IGThreadIGID: &o.Chat, OfflineThreadingID: num(methods.GenerateEpochID()), Text: slidetypes.SensitiveString{Value: o.Text}, SendAttribution: &from}
	if o.Reply != nil {
		ask.ReplyToMessageID = &o.Reply.ID
	}
	answer, err := g.cli.SendMessage(ctx, ask)
	if err != nil {
		return receipt{}, doubt(err)
	} else if answer == nil || answer.Message.ID == "" {
		return receipt{}, unsure{errors.New("no message number in the answer")}
	}
	at := answer.Message.TimestampMS.UnixMilli()
	g.b.note(answer.Message.ID, o.Chat, at)
	return receipt{id: answer.Message.ID, time: at}, nil
}

func (g *instagram) change(ctx context.Context, o order) error {
	r := g.b.room(o.Chat)
	if r == nil {
		return errNoChat
	}
	var err error
	if o.Do == "delete" {
		_, err = g.cli.UnsendMessage(ctx, &slidetypes.UnsendMessageRequest{MessageID: o.ID, SendData: slidetypes.SendData{ThreadID: r.Thread}})
	} else if o.Do == "react" {
		with := slidetypes.ReactionInput{Emoji: o.Emoji, MessageID: o.ID, ReactionStatus: slidetypes.ReactionStatusCreated, ThreadID: o.Chat}
		if o.Emoji == "" {
			with.Emoji, with.ReactionStatus = o.Was, slidetypes.ReactionStatusDeleted
		}
		_, err = g.cli.SendReaction(ctx, &slidetypes.CreateReactionRequest{Input: with})
	} else {
		_, err = g.cli.EditMessage(ctx, &slidetypes.EditMessageRequest{ThreadID: o.Chat, Body: slidetypes.SensitiveString{Value: o.Text}, OfflineThreadingID: num(methods.GenerateEpochID()), TargetMessageID: o.ID})
	}
	if err != nil {
		return doubt(err)
	}
	return nil
}

func (g *instagram) read(ctx context.Context, o order) error {
	r := g.b.room(o.Chat)
	if r == nil || r.Thread == "" {
		return errNoChat
	}
	_, err := g.cli.MarkRead(ctx, &slidetypes.MarkReadRequest{Metadata: slidetypes.MarkReadMetadata{IGThreadIGID: r.Thread}, Data: slidetypes.MarkReadData{MessageID: o.ID, ItemID: new(string)}})
	return err
}

func (g *instagram) older(ctx context.Context, o order) (bool, error) {
	var page *slidetypes.SlideMessages
	if o.Before == nil {
		answer, err := g.cli.GetThread(ctx, slidetypes.MakeGetThreadInfoRequest(o.Chat))
		if err != nil {
			return false, err
		} else if t := answer.ThreadInfo.AsIGDirectThread; t != nil {
			g.thread(t)
			page = t.SlideMessages
		}
	} else {
		answer, err := g.cli.PaginateMessages(ctx, &slidetypes.PaginateMessagesRequest{OlderThanMessageID: &o.Before.ID, ThreadID: o.Chat, FirstN: 20, InitialMessagePageCount: 20})
		if err != nil {
			return false, err
		} else if t := answer.ThreadInfo.AsIGDirectThread; t != nil {
			page = t.Messages
		}
	}
	if page == nil {
		return true, errNoChat
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, i := range page.Edges {
		g.message(ctx, o.Chat, i.Node, true)
	}
	return !page.PageInfo.HasNextPage, nil
}

func (g *instagram) leave(ctx context.Context) error { return g.cli.Logout(ctx) }

func readMark(body []byte) (m bookmark) {
	_ = json.Unmarshal(body, &m)
	return
}

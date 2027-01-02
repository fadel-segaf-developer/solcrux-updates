package main

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/exhttp"
	"go.mau.fi/whatsmeow"
	jid "go.mau.fi/whatsmeow/types"

	"go.mau.fi/mautrix-meta/pkg/messagix"
	"go.mau.fi/mautrix-meta/pkg/messagix/cookies"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/mautrix-meta/pkg/messagix/methods"
	"go.mau.fi/mautrix-meta/pkg/messagix/socket"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	"go.mau.fi/mautrix-meta/pkg/messagix/types"
)

// settings of every connection, and a last look at its web part. Tests put their own pretend server in here.
var (
	settings = exhttp.SensibleClientSettings
	tune     = func(*httpclient.HTTPClient) {}
)

const refresh = 20 * time.Hour // the page knows things that grow old, so it is loaded again once a day

// messenger is one connection to Messenger. Normal chats come through Facebook's own socket,
// encrypted ones through a second one (sealed.go).
type messenger struct {
	e    *engine
	b    *book
	cli  *messagix.Client
	jar  *cookies.Cookies
	do   func(ctx context.Context, tasks ...socket.Task) (*table.LSTable, error)
	me   int64
	seen int64 // the newest message from before this connection
	lost chan error

	mu    sync.Mutex // one piece of news after the other
	first *table.LSTable

	lock   sync.Mutex // the encrypted side
	sealed *whatsmeow.Client
}

func jarOf(platform types.Platform, b *book) *cookies.Cookies {
	jar, all := &cookies.Cookies{Platform: platform}, map[cookies.MetaCookieName]string{}
	b.mu.Lock()
	defer b.mu.Unlock()
	for k, v := range b.login {
		all[cookies.MetaCookieName(k)] = v
	}
	jar.UpdateValues(all)
	return jar
}

func plainJar(jar *cookies.Cookies) map[string]string {
	all := map[string]string{}
	for k, v := range jar.GetAll() {
		all[string(k)] = v
	}
	return all
}

func newMessenger(e *engine, b *book) line {
	m := &messenger{e: e, b: b, jar: jarOf(types.Facebook, b), seen: b.newest(), lost: make(chan error, 1)}
	if m.seen == 0 { // just logged in: what is already there is not news
		m.seen = time.Now().UnixMilli()
	}
	m.cli = messagix.NewClient(m.jar, zerolog.Nop(), &messagix.Config{ClientSettings: settings})
	tune(m.cli.GetHTTP())
	m.do = func(ctx context.Context, tasks ...socket.Task) (*table.LSTable, error) {
		if err := m.cli.WaitUntilCanSendMessages(ctx, 15*time.Second); err != nil {
			return nil, errOffline
		}
		answer, err := m.cli.ExecuteTasks(ctx, tasks...)
		if err != nil {
			return nil, unsure{err}
		}
		return answer, nil
	}
	return m
}

func (m *messenger) end(err error) {
	select {
	case m.lost <- err:
	default:
	}
}

func (m *messenger) stay(ctx context.Context) error {
	who, first, err := m.cli.LoadMessagesPage(ctx)
	if err != nil {
		return err
	}
	m.me, m.first = who.GetFBID(), first
	m.b.welcome(self{num(m.me), who.GetName()}, plainJar(m.jar))
	m.b.call(num(m.me), who.GetName())
	m.e.say(news{"on": "chats", "list": m.b.cards()})

	m.cli.SetEventHandler(m.hear)
	defer func() {
		m.cli.SetEventHandler(nil)
		m.cli.Disconnect()
		m.shut()
		m.b.welcome(self{}, plainJar(m.jar))
	}()
	if err = m.cli.Connect(ctx); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err = <-m.lost:
		return err
	case <-time.After(refresh):
		return errReload
	}
}

func (m *messenger) hear(ctx context.Context, what any) {
	switch what := what.(type) {
	case *table.LSTable:
		m.table(what, false)
		m.cli.PostHandlePublishResponse(what)
	case *messagix.ConnectedEvent:
		m.mu.Lock()
		first := m.first
		m.first = nil
		m.mu.Unlock()
		if first != nil {
			m.table(first, true)
		}
		m.e.say(state("online", m.b.hello()))
		go m.openSealed(ctx)
	case *messagix.ReconnectedEvent:
		m.e.say(state("online", m.b.hello()))
	case *messagix.TransientDisconnectEvent:
		if errors.Is(what.Err, messagix.ErrFatalSocketSyncError) {
			m.end(errReload)
		}
		m.e.say(state("offline", m.b.hello()))
	case *messagix.PermanentErrorEvent:
		m.end(errReload) // loading the page tells whether the login is over
	}
}

func num(n int64) string { return strconv.FormatInt(n, 10) }

// table turns what Facebook sends into our news. It always comes as rows for a table, like in a database.
func (m *messenger) table(t *table.LSTable, first bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cards := map[string]news{}
	card := func(n news) {
		if n != nil {
			cards[n["chat"].(string)] = n
		}
	}

	// Names first, then chats, then messages.
	people := []news{}
	person := func(u types.UserInfo) {
		id := num(u.GetFBID())
		for _, c := range m.b.call(id, u.GetName()) {
			card(c)
		}
		one := news{"who": id, "chat": id, "name": u.GetName()}
		if pic := m.b.face(id, u.GetAvatarURL()); pic != "" {
			one["pic"] = pic
		}
		people = append(people, one)
	}
	for _, c := range t.LSDeleteThenInsertContact {
		if c.PageType != 0 {
			people = append(people, news{"who": num(c.Id), "firm": true}) // the page of a shop or a club
		}
		person(c)
	}
	for _, c := range t.LSVerifyContactRowExists {
		person(c)
	}
	for _, h := range t.LSUpdateThreadAuthorityAndMappingWithOTIDFromJID {
		m.b.link(num(h.ThreadKey), num(h.ThreadJID))
	}
	for _, h := range t.LSVerifyHybridThreadExists {
		m.b.link(num(h.ThreadKey), num(h.ThreadJID))
		card(m.b.update(num(h.ThreadJID), func(r *room) {
			r.Sealed = true
			if r.Group = h.IsGroupThread || h.ThreadType == table.ENCRYPTED_OVER_WA_GROUP; !r.Group {
				r.Who = num(h.ThreadJID)
			}
		}))
	}
	done := map[string]int64{} // how far you have read, maybe on your phone
	thread := func(i table.ThreadInfo, time int64) {
		kind, chat := i.GetThreadType(), m.b.home(num(i.GetThreadKey()))
		one := kind.IsOneToOne()
		if !one && !slices.Contains([]table.ThreadType{table.GROUP_THREAD, table.ROOM, table.MARKETPLACE, table.ENCRYPTED_OVER_WA_GROUP}, kind) {
			return // folders, communities, stories
		}
		if at := i.GetLastReadWatermarkTimestampMs(); at > 0 {
			done[chat] = at
		}
		card(m.b.update(chat, func(r *room) {
			moved := strings.HasPrefix(i.GetFolderName(), "e2ee_cutover") // it goes on in an encrypted chat
			if r.Group = !one; one {
				r.Who = chat
				r.Sealed = r.Sealed || moved
			}
			r.Sealed = r.Sealed || kind.IsWhatsApp()
			r.Name, r.Time = cmp.Or(i.GetThreadName(), r.Name), max(r.Time, time)
			r.Hidden = (moved && !one) || slices.Contains([]string{"pending", "other", "spam", "hidden", "disabled", "blocked", "restricted"}, i.GetFolderName())
		}))
	}
	for _, i := range t.LSDeleteThenInsertThread {
		thread(i, i.LastActivityTimestampMs)
	}
	for _, i := range t.LSUpdateOrInsertThread {
		thread(i, i.LastActivityTimestampMs)
	}
	for _, i := range t.LSVerifyThreadExists {
		if kind, chat := i.ThreadType, m.b.home(num(i.ThreadKey)); (kind.IsOneToOne() || kind == table.GROUP_THREAD) && m.b.room(chat) == nil {
			card(m.b.update(chat, func(r *room) {
				if r.Group = !kind.IsOneToOne(); !r.Group {
					r.Who = chat
				}
			}))
		}
	}
	for _, i := range t.LSMoveThreadToE2EECutoverFolder {
		card(m.b.update(m.b.home(num(i.ThreadKey)), func(r *room) { r.Sealed, r.Hidden = r.Sealed || !r.Group, r.Hidden || r.Group }))
	}
	for _, i := range t.LSSyncUpdateThreadName {
		card(m.b.update(m.b.home(num(i.ThreadKey)), func(r *room) { r.Name = i.ThreadName }))
	}
	for _, i := range t.LSAddParticipantIdToGroupThread {
		chat, who := m.b.home(num(i.ThreadKey)), num(i.ContactId)
		if r := m.b.room(chat); r != nil && r.Group && !slices.Contains(r.Members, who) {
			card(m.b.update(chat, func(r *room) { r.Members = append(r.Members, who) }))
		}
	}
	for _, i := range t.LSRemoveParticipantFromThread {
		if chat := m.b.home(num(i.ThreadKey)); m.b.room(chat) != nil {
			card(m.b.update(chat, func(r *room) {
				r.Members = slices.DeleteFunc(r.Members, func(who string) bool { return who == num(i.ParticipantId) })
			}))
		}
	}
	if len(people) > 0 {
		m.e.say(news{"on": "people", "list": people})
	}
	if len(cards) > 0 {
		list := []news{}
		for _, c := range cards {
			list = append(list, c)
		}
		m.e.say(news{"on": "chats", "list": list})
	}

	seenIt := func(w *table.WrappedMessage) bool { return w.TimestampMs <= done[m.b.home(num(w.ThreadKey))] }
	past, fresh := t.WrapMessages()
	for _, some := range past {
		for _, w := range some.Messages {
			m.message(w, w.TimestampMs <= m.seen || seenIt(w))
		}
	}
	for _, w := range fresh {
		m.message(w, first && (w.TimestampMs <= m.seen || seenIt(w)))
	}
	for chat, time := range done {
		m.e.say(news{"on": "read", "chat": chat, "time": time})
	}

	for _, i := range t.LSEditMessage {
		if chat := m.b.place(i.MessageID); chat != "" {
			m.e.say(news{"on": "edit", "id": i.MessageID, "chat": chat, "text": i.Text})
		}
	}
	gone := func(chat int64, id string) {
		m.e.say(news{"on": "edit", "id": id, "chat": m.b.home(num(chat)), "deleted": true})
	}
	for _, i := range t.LSDeleteMessage {
		gone(i.ThreadKey, i.MessageId)
	}
	for _, i := range t.LSDeleteThenInsertMessage {
		if i.IsUnsent {
			gone(i.ThreadKey, i.MessageId)
		}
	}
	react := func(chat int64, id string, who int64, emoji string) {
		m.e.say(news{"on": "reaction", "id": id, "chat": m.b.home(num(chat)), "who": num(who), "from": m.b.name(num(who)), "mine": who == m.me, "emoji": emoji})
	}
	for _, i := range t.LSUpsertReaction {
		react(i.ThreadKey, i.MessageId, i.ActorId, i.Reaction)
	}
	for _, i := range t.LSDeleteReaction {
		react(i.ThreadKey, i.MessageId, i.ActorId, "")
	}
	seen := func(chat, time int64) {
		if time > 0 {
			m.e.say(news{"on": "read", "chat": m.b.home(num(chat)), "time": time})
		}
	}
	for _, i := range t.LSMarkThreadRead { // by you, maybe on your phone
		seen(i.ThreadKey, i.LastReadWatermarkTimestampMs)
	}
	for _, i := range t.LSMarkThreadReadV2 {
		seen(i.ThreadKey, i.LastReadWatermarkTimestampMs)
	}
	for _, i := range t.LSUpdateReadReceipt { // by them
		if i.ContactId == m.me {
			seen(i.ThreadKey, i.ReadWatermarkTimestampMs)
		} else if i.ReadWatermarkTimestampMs > 0 {
			m.e.say(news{"on": "receipt", "chat": m.b.home(num(i.ThreadKey)), "who": num(i.ContactId), "read": true, "time": i.ReadWatermarkTimestampMs})
		}
	}
	for _, i := range t.LSUpdateTypingIndicator {
		if i.IsTyping {
			m.e.say(news{"on": "typing", "chat": m.b.home(num(i.ThreadKey)), "who": num(i.SenderId), "from": m.b.name(num(i.SenderId))})
		}
	}
}

func (m *messenger) message(w *table.WrappedMessage, old bool) {
	chat, who := m.b.home(num(w.ThreadKey)), num(w.SenderId)
	r := m.b.room(chat)
	if r == nil || w.IsUnsent {
		return
	}
	text, kind, all := strings.TrimSpace(w.Text), "", files(w)
	for _, a := range w.BlobAttachments {
		kind = cmp.Or(map[table.AttachmentType]string{
			table.AttachmentTypeImage: "Photo", table.AttachmentTypeEphemeralImage: "Photo", table.AttachmentTypeAnimatedImage: "GIF",
			table.AttachmentTypeVideo: "Video", table.AttachmentTypeEphemeralVideo: "Video", table.AttachmentTypeAudio: "Voice message", table.AttachmentTypeSoundBite: "Sound",
		}[a.AttachmentType], "File")
	}
	if len(w.Stickers) > 0 || w.StickerId != 0 {
		kind = "Sticker"
	}
	for _, x := range w.XMAAttachments {
		if x.CTA != nil && (strings.HasPrefix(x.CTA.Type_, "xma_rtc_") || strings.HasPrefix(x.CTA.Type_, "xma_poll_")) { // a call, a vote
			kind = cmp.Or(x.TitleText, x.ListItemsDescriptionText, "Shared")
			continue
		}
		words, more := sharedThing(x, text)
		if all = append(all, more...); words == "" && kind == "" {
			kind = "Shared"
		}
		text = words
	}
	if w.IsAdminMessage {
		kind, text = cmp.Or(text, "Something changed in this chat"), ""
	} else if kind == "" && text == "" {
		kind = "Something SOLCRUX cannot show yet"
	}
	n := news{"on": "message", "id": w.MessageId, "chat": chat, "chatName": m.title(r), "group": r.Group, "mine": w.SenderId == m.me, "who": who, "from": m.b.name(who), "time": w.TimestampMs, "text": text, "old": old}
	if len(all) > 0 {
		n["media"] = all
	} else if kind != "" {
		n["kind"] = kind
	}
	if w.ReplySourceId != "" {
		n["reply"] = news{"id": w.ReplySourceId, "from": m.b.name(num(w.ReplyToUserId)), "text": cmp.Or(w.ReplyMessageText, w.ReplySnippet)}
	}
	m.b.note(w.MessageId, chat, w.TimestampMs)
	m.e.say(n)
}

func (m *messenger) title(r *room) string {
	m.b.mu.Lock()
	defer m.b.mu.Unlock()
	return m.b.title(r)
}

func (m *messenger) send(ctx context.Context, o order) (receipt, error) {
	r, key := m.b.room(o.Chat), number(o.Chat)
	if r == nil || key == 0 {
		return receipt{}, errNoChat
	} else if r.Sealed {
		return m.sendSealed(ctx, o, r)
	}
	ticket := methods.GenerateEpochID()
	task := &socket.SendMessageTask{ThreadId: key, Otid: ticket, Source: table.MESSENGER_INBOX_IN_THREAD, InitiatingSource: table.FACEBOOK_INBOX, SendType: table.TEXT, SyncGroup: 1, Text: o.Text}
	if o.Reply != nil && !strings.HasPrefix(o.Reply.ID, sealedID) {
		task.ReplyMetaData = &socket.ReplyMetaData{ReplyMessageId: o.Reply.ID, ReplySourceType: 1}
	}
	answer, err := m.do(ctx, task)
	if err != nil {
		return receipt{}, err
	}
	for _, i := range answer.LSReplaceOptimsiticMessage {
		if i.OfflineThreadingId == num(ticket) && i.MessageId != "" {
			at, err := methods.ParseMessageID(i.MessageId)
			if now := time.Now().UnixMilli(); err != nil || at < now-3600e3 || at > now+3600e3 {
				at = now
			}
			m.b.note(i.MessageId, o.Chat, at)
			return receipt{id: i.MessageId, time: at}, nil
		}
	}
	if len(answer.LSMarkOptimisticMessageFailed)+len(answer.LSHandleFailedTask) > 0 {
		return receipt{}, errRefused
	}
	return receipt{}, unsure{errors.New("no message number in the answer")}
}

func (m *messenger) change(ctx context.Context, o order) error {
	r := m.b.room(o.Chat)
	if r == nil {
		return errNoChat
	} else if strings.HasPrefix(o.ID, sealedID) {
		return m.changeSealed(ctx, o, r)
	}
	if o.Do == "delete" {
		_, err := m.do(ctx, &socket.DeleteMessageTask{MessageId: o.ID})
		return err
	}
	if o.Do == "react" {
		_, err := m.do(ctx, &socket.SendReactionTask{ThreadKey: number(o.Chat), TimestampMs: time.Now().UnixMilli(), MessageID: o.ID, ActorID: m.me, Reaction: o.Emoji, SyncGroup: 1, SendAttribution: table.MESSENGER_INBOX_IN_THREAD})
		return err
	}
	answer, err := m.do(ctx, &socket.EditMessageTask{MessageID: o.ID, Text: o.Text})
	if err == nil && len(answer.LSEditMessage) > 0 && answer.LSEditMessage[0].MessageID == o.ID && answer.LSEditMessage[0].Text != o.Text {
		return errRefused // Facebook gives the old words back
	}
	return err
}

func (m *messenger) read(ctx context.Context, o order) error {
	r := m.b.room(o.Chat)
	if r == nil {
		return errNoChat
	} else if !strings.HasPrefix(o.ID, sealedID) {
		_, err := m.do(ctx, &socket.ThreadMarkReadTask{ThreadId: number(o.Chat), LastReadWatermarkTs: o.Time, SyncGroup: 1})
		return err
	}
	cli, err := m.ready(ctx)
	if err != nil {
		return err
	}
	return cli.MarkRead(ctx, []string{strings.TrimPrefix(o.ID, sealedID)}, time.Now(), whereTo(o.Chat, r), jid.NewJID(o.Who, jid.MessengerServer))
}

// older asks for messages. They arrive as news like all the others, a moment before or after the answer.
func (m *messenger) older(ctx context.Context, o order) (bool, error) {
	r := m.b.room(o.Chat)
	if r == nil {
		return true, errNoChat
	} else if r.Sealed {
		return true, errSealed
	}
	task := socket.Task(&socket.CreateThreadTask{ThreadFBID: number(o.Chat), SyncGroup: 1})
	if o.Before != nil {
		task = &socket.FetchMessagesTask{ThreadKey: number(o.Chat), ReferenceTimestampMs: o.Before.Time, ReferenceMessageId: o.Before.ID, SyncGroup: 1, Cursor: m.cursor()}
	}
	answer, err := m.do(ctx, task)
	if err != nil {
		return false, err
	}
	m.table(answer, true)
	for _, i := range answer.LSInsertNewMessageRange {
		if m.b.home(num(i.ThreadKey)) == o.Chat {
			return !i.HasMoreBefore, nil
		}
	}
	return false, nil
}

func (m *messenger) cursor() string {
	if m.cli == nil || !m.cli.IsAuthenticatedAndLoaded() {
		return ""
	}
	return m.cli.GetCursor(1)
}

// leave takes this PC off the list of encrypted devices, then ends the login.
func (m *messenger) leave(ctx context.Context) error {
	m.lock.Lock()
	sealed := m.sealed
	m.lock.Unlock()
	if sealed != nil && sealed.IsConnected() {
		_ = sealed.Logout(ctx)
	}
	return m.cli.Facebook.Logout(ctx)
}

func number(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

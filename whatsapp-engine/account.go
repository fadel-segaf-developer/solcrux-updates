package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// account is one WhatsApp account and its line to WhatsApp.
//
// It never tells WhatsApp that you are "available": then your phone would stop ringing.
type account struct {
	e      *engine
	cli    *whatsmeow.Client
	box    *box
	life   context.Context // ends when we hang up
	finish context.CancelFunc
	again  chan struct{} // WhatsApp wants us to call again, right after linking
	end    chan news     // the last news, when WhatsApp ends it
	outbox chan order
	more   chan struct{} // old chats are waiting
	fresh  chan struct{} // names or groups changed
	hands  chan struct{} // downloads at the same time

	mu      sync.Mutex // guards everything below
	groups  map[types.JID]*group
	timers  map[types.JID]*waE2E.ContextInfo // chats where messages disappear
	pics    map[types.JID]string             // number of the picture, "-" for none
	blocked map[types.JID]bool
	unread  map[types.JID][]heard
	raw     map[types.JID]types.JID            // how WhatsApp itself addresses a chat
	asked   map[string]chan answer             // by request, for older messages
	redo    map[string]chan *events.MediaRetry // by message, for files the phone sends up again
	rings   map[string]*ring                   // who calls me right now, by call
	rung    map[string]bool                    // calls that are over
	known   bool                               // the lists of groups and blocked people are here
}

type group struct {
	*types.GroupInfo
	admins map[types.JID]bool
}

type heard struct {
	id   string
	from types.JID
	time int64
}

func newAccount(e *engine, d *store.Device, b *box) *account {
	a := &account{e: e, cli: whatsmeow.NewClient(d, nil), box: b, again: make(chan struct{}, 1), end: make(chan news, 1), outbox: make(chan order, 1000),
		more: make(chan struct{}, 1), fresh: make(chan struct{}, 1), hands: make(chan struct{}, 3),
		groups: map[types.JID]*group{}, timers: map[types.JID]*waE2E.ContextInfo{}, pics: map[types.JID]string{}, blocked: map[types.JID]bool{},
		unread: map[types.JID][]heard{}, raw: map[types.JID]types.JID{}, asked: map[string]chan answer{}, redo: map[string]chan *events.MediaRetry{}}
	a.life, a.finish = context.WithCancel(context.Background())
	a.cli.ManualHistorySyncDownload = true // past.go does it, so nothing is lost when the app closes halfway
	a.cli.DisableManualHistorySyncReceipt = true
	a.cli.SynchronousAck = true       // tell WhatsApp we have a message only after the app has it
	a.cli.UseRetryMessageStore = true // a friend's phone may ask for a message again after a restart
	a.cli.DisableLoginAutoReconnect = true
	a.cli.AutoReconnectHook = func(error) bool { // each failure waits 2 seconds longer, up to a minute
		a.cli.AutoReconnectErrors = min(a.cli.AutoReconnectErrors, 30)
		return true
	}
	_ = b.each("timer", func(chat string, body []byte) {
		c := new(waE2E.ContextInfo)
		if jid, err := types.ParseJID(chat); err == nil && proto.Unmarshal(body, c) == nil {
			a.timers[jid] = c
		}
	})
	_ = b.each("pic", func(who string, body []byte) {
		if jid, err := types.ParseJID(who); err == nil {
			a.pics[jid] = string(body)
		}
	})
	if e.tune != nil {
		e.tune(a.cli)
	}
	a.cli.AddEventHandler(a.hear)
	return a
}

func (a *account) hangUp() {
	defer time.AfterFunc(3*time.Second, a.finish).Stop() // do not wait long for a line that hangs
	a.cli.Disconnect()
	a.finish()
}

// check asks for what you read, muted or archived on your phone, in case the note about it got lost.
// After sleep the old line looks fine and says nothing, so then there is a new one. WhatsApp hands over everything that waited.
func (a *account) check(wake bool) {
	if !a.cli.IsLoggedIn() {
		return
	}
	if wake {
		a.cli.ResetConnection()
		return
	}
	ctx, cancel := context.WithTimeout(a.life, time.Minute)
	defer cancel()
	if a.cli.FetchAppState(ctx, appstate.WAPatchRegularLow, false, false) == nil {
		a.e.say(news{"on": "checked"})
	}
}

func (a *account) over(last news) {
	select {
	case a.end <- last:
	default:
	}
}

func poke(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

func (a *account) hello() news {
	me := a.me()
	return news{"name": a.myName(), "me": me.String(), "pic": a.pic(me)}
}

func (a *account) hear(event any) {
	switch v := event.(type) {
	case *events.Connected, *events.KeepAliveRestored:
		a.e.say(state("online", a.hello()))
		poke(a.fresh)
		poke(a.more)
	case *events.PushNameSetting:
		if a.cli.IsLoggedIn() {
			a.e.say(state("online", a.hello()))
		}
	case *events.Disconnected, *events.KeepAliveTimeout:
		if a.cli.Store.ID != nil {
			a.e.say(state("offline", a.hello()))
		}
	case *events.ManualLoginReconnect:
		poke(a.again)

	case *events.LoggedOut:
		why := "WhatsApp logged this PC out. That happens when you remove it on your phone, or do not open WhatsApp on your phone for two weeks."
		if v.Reason != events.ConnectFailureLoggedOut {
			why = "WhatsApp ended this link. Open WhatsApp on your phone to see if the account is all right."
		}
		a.over(unlinked(why, errors.New(v.Reason.String())))
	case *events.TemporaryBan:
		why := "WhatsApp has paused your account for now. Open WhatsApp on your phone to see why."
		if v.Expire > 0 {
			why = fmt.Sprintf("WhatsApp has paused your account until %s. Open WhatsApp on your phone to see why.", time.Now().Add(v.Expire).Format("2 January 15:04"))
		}
		a.over(stopped(why, errors.New(v.String())))
	case *events.ClientOutdated:
		a.over(stopped("WhatsApp wants a newer version of SOLCRUX. Please update it.", nil))
	case *events.StreamReplaced:
		a.over(stopped("Another program on this PC is using the same link.", nil))
	case *events.ConnectFailure:
		a.over(stopped("WhatsApp refused the connection.", errors.New(v.Reason.String()+" "+v.Message)))

	case *events.JoinedGroup:
		a.learnGroup(&v.GroupInfo)
		a.sayGroups(v.JID)
	case *events.GroupInfo:
		if v.Ephemeral != nil {
			a.setTimer(v.JID, v.Ephemeral.DisappearingTimer, v.Timestamp.Unix())
		}
		go a.askGroup(v.JID, true)
	case *events.Contact, *events.AppStateSyncComplete:
		poke(a.fresh)
	case *events.Blocklist:
		a.mu.Lock()
		a.known = false
		a.mu.Unlock()
		poke(a.fresh)
	case *events.Mute:
		a.sayChat(v.JID, news{"muted": v.Action.GetMuted()})
	case *events.Archive:
		a.sayChat(v.JID, news{"hidden": v.Action.GetArchived()})
	case *events.MarkChatAsRead: // the other way your phone tells that you read a chat
		if v.Action.GetRead() {
			at := v.Timestamp.UnixMilli()
			if last := v.Action.GetMessageRange().GetLastMessageTimestamp(); last > 0 {
				at = last * 1000
			}
			chat := a.home(v.JID, types.EmptyJID)
			a.haveRead(chat, at)
			a.e.say(news{"on": "read", "chat": chat.String(), "time": at})
		}
	case *events.Picture:
		a.newPic(v)

	case *events.Message:
		a.message(v)
	case *events.UndecryptableMessage:
		if v.DecryptFailMode == events.DecryptFailHide {
			return
		}
		if n, _ := a.envelope(&v.Info); n != nil {
			n["locked"], n["kind"] = true, "Waiting for this message. It can take a moment."
			if v.UnavailableType == events.UnavailableTypeViewOnce {
				n["kind"] = viewOnce
			}
			a.e.say(n)
		}
	case *events.Receipt: // you read it on another device, or somebody got or read what you wrote
		if far := v.Type == types.ReceiptTypeRead || v.Type == types.ReceiptTypePlayed; !v.IsFromMe && (far || v.Type == types.ReceiptTypeDelivered) {
			chat, who := a.home(v.Chat, types.EmptyJID), a.home(v.Sender.ToNonAD(), v.SenderAlt.ToNonAD())
			if !v.IsGroup && chat.Server == types.HiddenUserServer {
				chat = who // we did not know the number behind it yet
			}
			for _, id := range v.MessageIDs {
				a.e.say(news{"on": "receipt", "chat": chat.String(), "id": id, "read": far, "who": who.String(), "time": v.Timestamp.UnixMilli()})
			}
		}
		if v.IsFromMe && (v.Type == types.ReceiptTypeRead || v.Type == types.ReceiptTypeReadSelf) && len(v.MessageIDs) > 0 {
			chat := a.home(v.Chat, v.RecipientAlt)
			a.haveRead(chat, v.Timestamp.UnixMilli())
			a.e.say(news{"on": "read", "chat": chat.String(), "ids": v.MessageIDs, "time": v.Timestamp.UnixMilli()})
		}
	case *events.MediaRetry:
		a.mu.Lock()
		c := a.redo[v.MessageID]
		a.mu.Unlock()
		if c != nil {
			select {
			case c <- v:
			default:
			}
		} else {
			a.newPlace(v)
		}
	case *events.CallOffer:
		_, video := v.Data.GetOptionalChildByTag("video")
		a.call(&v.BasicCallMeta, video)
	case *events.CallOfferNotice:
		a.call(&v.BasicCallMeta, v.Media == "video")
	case *events.CallAccept: // on another device of mine
		a.ringOver(v.CallID, "elsewhere")
	case *events.CallReject:
		a.ringOver(v.CallID, "declined")
	case *events.CallTerminate:
		why := "no answer"
		switch v.Reason {
		case "accepted_elsewhere":
			why = "elsewhere"
		case "rejected_elsewhere":
			why = "declined"
		}
		a.ringOver(v.CallID, why)
	}
}

/* ---------- Reading ---------- */

// envelope is everything about a message except what it says. No envelope means: not a chat we show.
func (a *account) envelope(info *types.MessageInfo) (news, types.JID) {
	chat, alt := info.Chat, info.SenderAlt
	if info.IsFromMe {
		alt = info.RecipientAlt
	} else if info.IsIncomingBroadcast() { // sent to a list, but it belongs in the chat with the sender
		chat = info.Sender
	}
	if !shown(chat) {
		return nil, chat
	}
	at := chat.ToNonAD()
	chat = a.home(chat, alt)
	a.mu.Lock()
	a.raw[chat] = at
	a.mu.Unlock()
	from := a.home(info.Sender, info.SenderAlt)
	n := news{"on": "message", "id": info.ID, "chat": chat.String(), "group": chat.Server == types.GroupServer, "chatName": a.chatName(chat), "mine": info.IsFromMe,
		"who": from.String(), "from": a.name(from, info.PushName), "time": info.Timestamp.UnixMilli(), "sealed": true}
	if info.IsFromMe {
		n["who"], n["from"] = a.me().String(), a.myName()
	} else if chat == from {
		n["chatName"] = n["from"]
		n["firm"] = a.firm(chat, info.VerifiedName != nil)
	}
	return n, chat
}

// shown is false for status updates, channels and bots.
func shown(chat types.JID) bool {
	return chat.Server == types.DefaultUserServer || chat.Server == types.HiddenUserServer || chat.Server == types.GroupServer
}

func (a *account) message(v *events.Message) {
	if p := v.Message.GetProtocolMessage(); p.GetHistorySyncNotification() != nil {
		if v.Info.IsFromMe {
			a.keepPast(v.Info.ID, p.GetHistorySyncNotification())
		}
		return
	}
	n, chat := a.envelope(&v.Info)
	if n == nil {
		return
	}
	m := v.Message
	if m.GetEncReactionMessage() != nil {
		r, err := a.cli.DecryptReaction(a.life, v)
		if err != nil {
			return
		}
		r.Key = m.GetEncReactionMessage().GetTargetMessageKey()
		m = &waE2E.Message{ReactionMessage: r}
	}
	if r := m.GetReactionMessage(); r != nil {
		a.e.say(news{"on": "reaction", "id": r.GetKey().GetID(), "chat": n["chat"], "who": n["who"], "from": n["from"], "mine": n["mine"], "emoji": r.GetText()})
		return
	}
	if p := m.GetProtocolMessage(); p != nil {
		a.change(n, chat, p)
		return
	}
	if !a.fill(n, v) {
		return
	}
	a.learnTimer(chat, extras(m), v.Info.Timestamp)
	if !v.Info.IsFromMe {
		a.mu.Lock()
		list := append(a.unread[chat], heard{v.Info.ID, v.Info.Sender.ToNonAD(), v.Info.Timestamp.UnixMilli()})
		a.unread[chat] = list[max(0, len(list)-200):]
		a.mu.Unlock()
	} else {
		a.haveRead(chat, v.Info.Timestamp.UnixMilli()) // who answers has read
	}
	a.e.say(n)
}

// fill puts what a message says into its envelope. False means there is nothing to show.
func (a *account) fill(n news, v *events.Message) bool {
	text, kind, media := a.words(v.Message)
	if text == "" && kind == "" && media == nil {
		return false
	}
	if v.IsViewOnce {
		text, kind, media = "", viewOnce, nil
	}
	n["text"], n["kind"] = text, kind
	if media != nil {
		if t, ok := media["key"].(*ticket); ok {
			delete(media, "key") // only now we know which message it is in
			t.Chat, t.From, t.ID, t.Mine = v.Info.Chat.String(), v.Info.Sender.ToNonAD().String(), v.Info.ID, v.Info.IsFromMe
			media["token"] = t.String()
		}
		n["media"] = []news{media}
	}
	if c := extras(v.Message); c.GetStanzaID() != "" && c.GetQuotedMessage() != nil {
		reply := news{"id": c.GetStanzaID(), "text": a.short(c.GetQuotedMessage())}
		if who, err := types.ParseJID(c.GetParticipant()); err == nil && who.User != "" {
			if who = a.home(who, types.EmptyJID); who == a.me() {
				reply["from"] = a.myName()
			} else {
				reply["from"] = a.name(who, "")
			}
		}
		n["reply"] = reply
	}
	return true
}

// change is an edit, a deletion or a new timer.
func (a *account) change(n news, chat types.JID, p *waE2E.ProtocolMessage) {
	n = news{"on": "edit", "id": p.GetKey().GetID(), "chat": n["chat"], "who": n["who"], "mine": n["mine"]}
	switch p.GetType() {
	case waE2E.ProtocolMessage_REVOKE:
		n["deleted"] = true
		if by, err := types.ParseJID(p.GetKey().GetParticipant()); err == nil && by.User != "" && chat.Server == types.GroupServer {
			if writer := a.home(by, types.EmptyJID); writer.String() != n["who"] { // only admins may delete what others wrote
				who, _ := types.ParseJID(n["who"].(string))
				if g := a.askGroup(chat, false); g == nil || !g.admins[who] {
					return
				}
				n["who"], n["mine"] = writer.String(), writer == a.me()
			}
		}
	case waE2E.ProtocolMessage_MESSAGE_EDIT:
		text, _, _ := a.words(p.GetEditedMessage())
		if text == "" {
			return
		}
		n["text"] = text
	case waE2E.ProtocolMessage_EPHEMERAL_SETTING:
		a.setTimer(chat, p.GetEphemeralExpiration(), p.GetEphemeralSettingTimestamp())
		return
	default:
		return
	}
	a.e.say(n)
}

func (a *account) call(c *types.BasicCallMeta, video bool) {
	info := types.MessageInfo{ID: c.CallID, Timestamp: c.Timestamp, MessageSource: types.MessageSource{Chat: c.CallCreator.ToNonAD(), Sender: c.CallCreator, SenderAlt: c.CallCreatorAlt}}
	if !c.GroupJID.IsEmpty() {
		info.Chat, info.IsGroup = c.GroupJID, true
	}
	if n, _ := a.envelope(&info); n != nil && n["who"] != a.me().String() {
		n["text"], n["kind"] = "", "Call"
		if video {
			n["kind"] = "Video call"
		}
		a.e.say(n)
		a.rang(c, n, video)
	}
}

/* ---------- Names ---------- */

func (a *account) me() types.JID { return a.cli.Store.GetJID().ToNonAD() }

// home gives one person one address. WhatsApp knows people by phone number and by a hidden number.
func (a *account) home(jid, alt types.JID) types.JID {
	jid, alt = jid.ToNonAD(), alt.ToNonAD()
	if jid.Server != types.HiddenUserServer {
		return jid
	}
	if alt.Server == types.DefaultUserServer {
		return alt
	}
	if jid.User == a.cli.Store.GetLID().User {
		return a.me()
	}
	if number, err := a.cli.Store.LIDs.GetPNForLID(a.life, jid); err == nil && !number.IsEmpty() {
		return number.ToNonAD()
	}
	return jid
}

// away is the other direction: how WhatsApp itself addresses a chat, the best guess first.
func (a *account) away(chat types.JID) []types.JID {
	a.mu.Lock()
	at := a.raw[chat]
	a.mu.Unlock()
	var all []types.JID
	if !at.IsEmpty() {
		all = append(all, at)
	}
	if chat.Server == types.DefaultUserServer {
		if lid, err := a.cli.Store.LIDs.GetLIDForPN(a.life, chat); err == nil && !lid.IsEmpty() && !slices.Contains(all, lid) {
			all = append(all, lid)
		}
	}
	if !slices.Contains(all, chat) {
		all = append(all, chat)
	}
	return all
}

func (a *account) name(jid types.JID, push string) string {
	known, _ := a.cli.Store.Contacts.GetContact(a.life, jid)
	var hidden types.ContactInfo // WhatsApp may have filed the name under the hidden number
	if jid.Server == types.DefaultUserServer {
		if lid, err := a.cli.Store.LIDs.GetLIDForPN(a.life, jid); err == nil && !lid.IsEmpty() {
			hidden, _ = a.cli.Store.Contacts.GetContact(a.life, lid)
		}
	}
	number := known.RedactedPhone
	if jid.Server == types.DefaultUserServer {
		number = "+" + jid.User
	}
	for _, name := range []string{known.FullName, hidden.FullName, known.FirstName, hidden.FirstName, known.BusinessName, hidden.BusinessName, push, known.PushName, hidden.PushName, number} {
		if name != "" && name != "-" {
			return name
		}
	}
	return "Someone"
}

// firm: a business, unless you have them in your address book. Then it is somebody you know.
func (a *account) firm(jid types.JID, verified bool) bool {
	known, _ := a.cli.Store.Contacts.GetContact(a.life, jid)
	var hidden types.ContactInfo
	if jid.Server == types.DefaultUserServer {
		if lid, err := a.cli.Store.LIDs.GetLIDForPN(a.life, jid); err == nil && !lid.IsEmpty() {
			hidden, _ = a.cli.Store.Contacts.GetContact(a.life, lid)
		}
	}
	return known.FullName+hidden.FullName+known.FirstName+hidden.FirstName == "" && (verified || known.BusinessName+hidden.BusinessName != "")
}

func (a *account) myName() string {
	if name := a.cli.Store.PushName; name != "" {
		return name
	}
	return "+" + a.cli.Store.GetJID().User
}

func (a *account) chatName(chat types.JID) string {
	if chat.Server != types.GroupServer {
		if chat == a.me() {
			return "You"
		}
		return a.name(chat, "")
	}
	if g := a.askGroup(chat, false); g != nil && g.Name != "" {
		return g.Name
	}
	return "Group"
}

/* ---------- Disappearing messages ---------- */

func (a *account) learnTimer(chat types.JID, c *waE2E.ContextInfo, at time.Time) {
	since := c.GetEphemeralSettingTimestamp()
	if since == 0 {
		since = at.Unix()
	}
	a.setTimer(chat, c.GetExpiration(), since)
}

func (a *account) setTimer(chat types.JID, seconds uint32, since int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	old := a.timers[chat]
	if old.GetExpiration() == seconds {
		return
	}
	if seconds == 0 {
		delete(a.timers, chat)
		_ = a.box.drop("timer", chat.String())
		return
	}
	c := &waE2E.ContextInfo{Expiration: &seconds, EphemeralSettingTimestamp: &since}
	a.timers[chat] = c
	if b, err := proto.Marshal(c); err == nil {
		_ = a.box.put("timer", chat.String(), b)
	}
}

func (a *account) timer(chat types.JID) *waE2E.ContextInfo {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.timers[chat]
}

func pack(v any) []byte { b, _ := json.Marshal(v); return b }

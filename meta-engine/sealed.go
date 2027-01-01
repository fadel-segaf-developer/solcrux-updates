package main

import (
	"cmp"
	"context"
	"errors"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waArmadilloApplication"
	"go.mau.fi/whatsmeow/proto/waCommon"
	app "go.mau.fi/whatsmeow/proto/waConsumerApplication"
	"go.mau.fi/whatsmeow/proto/waMsgApplication"
	jid "go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/mautrix-meta/pkg/messagix"
	"go.mau.fi/mautrix-meta/pkg/messagix/methods"
)

// The encrypted chats of Messenger. Underneath it is the same machinery as WhatsApp's, with this PC
// as one more device of yours. The keys lie in the locked session file.

const sealedID = "sealed:" // in front of the numbers of encrypted messages, they have their own way to edit and unsend

// openSealed connects the encrypted side. If that fails the normal chats go on, and it tries again.
func (m *messenger) openSealed(ctx context.Context) {
	for try := 0; ; try++ {
		err := m.trySealed(ctx)
		if err == nil || ctx.Err() != nil {
			return
		} else if errors.Is(err, messagix.ErrICDCUnauthorized) {
			m.end(errReload)
			return
		} else if try == 4 {
			m.e.say(news{"on": "error", "what": "sealed", "error": "Your encrypted Messenger chats could not be opened on this PC. The others work.", "detail": clean(err)})
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(m.e.wait(try) + rand.N(2*time.Second)):
		}
	}
}

func (m *messenger) trySealed(ctx context.Context) error {
	m.lock.Lock()
	defer m.lock.Unlock()
	if m.sealed != nil {
		return nil
	}
	all, err := m.b.box.GetAllDevices(ctx)
	if err != nil {
		return err
	}
	me := num(m.me)
	for _, d := range all {
		if d.ID != nil && d.ID.User == me {
			m.cli.SetDevice(d)
			return m.dial()
		}
	}
	if m.b.fresh >= 2 { // every time adds a device to the account, so not in circles
		return errors.New("the encryption was refused twice")
	}
	m.b.fresh++
	d := m.b.box.NewDevice()
	m.cli.SetDevice(d)
	if err = m.cli.RegisterE2EE(ctx, m.me); err != nil {
		return err
	}
	if old, err := m.b.box.GetDevice(ctx, *d.ID); err != nil {
		return err
	} else if old != nil { // the same number again: its old keys are worth nothing now
		if err = old.Delete(ctx); err != nil {
			return err
		}
	}
	if err = d.Save(ctx); err != nil {
		return err
	}
	return m.dial()
}

func (m *messenger) dial() error {
	cli, err := m.cli.PrepareE2EEClient()
	if err != nil {
		return err
	}
	cli.AddEventHandler(func(what any) { m.hearSealed(cli, what) })
	if err = cli.Connect(); err != nil {
		cli.Disconnect()
		return err
	}
	m.sealed = cli
	return nil
}

func (m *messenger) shut() {
	m.lock.Lock()
	cli := m.sealed
	m.sealed = nil
	m.lock.Unlock()
	if cli != nil {
		cli.RemoveEventHandlers()
		cli.Disconnect()
	}
}

func (m *messenger) hearSealed(cli *whatsmeow.Client, what any) {
	switch what := what.(type) {
	case *events.FBMessage:
		m.opened(what)
	case *events.UndecryptableMessage:
		if what.DecryptFailMode != events.DecryptFailHide {
			m.tellSealed(what.Info, "", "", nil, true, nil)
		}
	case *events.Receipt:
		chat, at := what.Chat.User, what.Timestamp.UnixMilli()
		for _, id := range what.MessageIDs {
			if what.Type == jid.ReceiptTypeReadSelf || (what.Type == jid.ReceiptTypeRead && what.IsFromMe) {
				m.e.say(news{"on": "read", "chat": chat, "id": sealedID + id, "time": at})
			} else if what.Type == jid.ReceiptTypeRead || what.Type == jid.ReceiptTypeDelivered {
				m.e.say(news{"on": "receipt", "chat": chat, "id": sealedID + id, "who": what.Sender.User, "read": what.Type == jid.ReceiptTypeRead})
			}
		}
	case *events.ChatPresence:
		if what.State == jid.ChatPresenceComposing {
			m.e.say(news{"on": "typing", "chat": what.Chat.User, "who": what.Sender.User, "from": m.b.name(what.Sender.User)})
		}
	case *events.CATRefreshError:
		m.end(errReload)
	case events.PermanentDisconnect: // this device is not known any more: forget its keys and start over
		if _, other := what.(*events.StreamReplaced); !other {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if fail, ok := what.(*events.ConnectFailure); !ok || fail.Reason == events.ConnectFailureNotFound || fail.Reason == events.ConnectFailureClientUnknown {
				_ = cli.Store.Delete(ctx)
			}
		}
		m.end(errReload)
	}
}

// opened is an encrypted message that could be read.
func (m *messenger) opened(w *events.FBMessage) {
	info, text, kind, media := w.Info, "", "", []news(nil)
	if x := w.GetArmadillo(); x != nil {
		switch c := x.GetPayload().GetContent().GetContent().(type) {
		case *waArmadilloApplication.Armadillo_Content_ExtendedContentMessage:
			text, kind = c.ExtendedContentMessage.GetMessageText(), strings.TrimSuffix("Shared: "+c.ExtendedContentMessage.GetTitleText(), ": ")
			for _, button := range c.ExtendedContentMessage.GetCtas() {
				if u := button.GetNativeURL(); strings.HasPrefix(u, "https://") && !strings.Contains(text, u) {
					text = strings.TrimSpace(text + "\n" + u)
				}
			}
		case nil:
			return // for the devices among themselves
		default:
			kind = "Something SOLCRUX cannot show yet"
		}
		m.tellSealed(info, text, kind, nil, false, w.FBApplication.GetMetadata())
		return
	}
	a := w.GetConsumerApplication()
	if gone := a.GetPayload().GetApplicationData().GetRevoke(); gone != nil {
		m.e.say(news{"on": "edit", "id": sealedID + gone.GetKey().GetID(), "chat": info.Chat.User, "deleted": true})
		return
	}
	switch c := a.GetPayload().GetContent().GetContent().(type) {
	case nil:
		return
	case *app.ConsumerApplication_Content_MessageText:
		text = c.MessageText.GetText()
	case *app.ConsumerApplication_Content_ExtendedTextMessage:
		text = c.ExtendedTextMessage.GetText().GetText()
	case *app.ConsumerApplication_Content_EditMessage:
		m.e.say(news{"on": "edit", "id": sealedID + c.EditMessage.GetKey().GetID(), "chat": info.Chat.User, "text": c.EditMessage.GetMessage().GetText()})
		return
	case *app.ConsumerApplication_Content_ReactionMessage:
		who := info.Sender.User
		m.e.say(news{"on": "reaction", "id": sealedID + c.ReactionMessage.GetKey().GetID(), "chat": info.Chat.User, "who": who, "from": m.b.name(who), "mine": info.IsFromMe, "emoji": c.ReactionMessage.GetText()})
		return
	case *app.ConsumerApplication_Content_ImageMessage:
		kind, text = "Photo", c.ImageMessage.GetCaption().GetText()
		media = locked(c.ImageMessage)
	case *app.ConsumerApplication_Content_VideoMessage:
		kind, text = "Video", c.VideoMessage.GetCaption().GetText()
		media = locked(c.VideoMessage)
	case *app.ConsumerApplication_Content_ViewOnceMessage:
		kind = "Photo or video to see once, on your phone"
	case *app.ConsumerApplication_Content_StickerMessage:
		kind = "Sticker"
		media = locked(c.StickerMessage)
	case *app.ConsumerApplication_Content_AudioMessage:
		kind = "Voice message"
		media = locked(c.AudioMessage)
	case *app.ConsumerApplication_Content_DocumentMessage:
		kind = "File"
		media = locked(c.DocumentMessage)
	case *app.ConsumerApplication_Content_LocationMessage, *app.ConsumerApplication_Content_LiveLocationMessage:
		kind = "Place"
	case *app.ConsumerApplication_Content_ContactMessage, *app.ConsumerApplication_Content_ContactsArrayMessage:
		kind = "Contact"
	default:
		kind = "Something SOLCRUX cannot show yet"
	}
	m.tellSealed(info, text, kind, media, false, w.FBApplication.GetMetadata())
}

func (m *messenger) tellSealed(info jid.MessageInfo, text, kind string, media []news, locked bool, more *waMsgApplication.MessageApplication_Metadata) {
	chat, who, time := info.Chat.User, info.Sender.User, info.Timestamp.UnixMilli()
	if card := m.b.update(chat, func(r *room) {
		r.Sealed, r.Server, r.Time = true, info.Chat.Server, max(r.Time, time)
		if r.Group = info.IsGroup; !r.Group {
			r.Who = chat
		}
	}); card != nil {
		m.e.say(news{"on": "chats", "list": []news{card}})
	}
	r := m.b.room(chat)
	// Never old: the encrypted side only hands over what this PC has not had yet.
	n := news{"on": "message", "id": sealedID + info.ID, "chat": chat, "chatName": m.title(r), "group": r.Group, "mine": info.IsFromMe, "who": who, "from": m.b.name(who), "time": time, "text": text, "sealed": true}
	if locked {
		n["locked"] = true
	}
	if len(media) > 0 {
		n["media"] = media
	} else if kind != "" {
		n["kind"] = kind
	}
	if q := more.GetQuotedMessage(); q.GetStanzaID() != "" {
		n["reply"] = news{"id": sealedID + q.GetStanzaID()}
	}
	m.b.note(sealedID+info.ID, chat, time)
	m.e.say(n)
}

// ready waits a little for the encrypted side: it opens a moment after the normal one.
func (m *messenger) ready(ctx context.Context) (*whatsmeow.Client, error) {
	for end := time.Now().Add(20 * time.Second); ; {
		var cli *whatsmeow.Client
		if m.lock.TryLock() { // taken: it is being set up right now
			cli = m.sealed
			m.lock.Unlock()
		}
		if cli != nil && cli.IsLoggedIn() {
			return cli, nil
		} else if time.Now().After(end) {
			return nil, errOffline
		}
		select {
		case <-ctx.Done():
			return nil, errOffline
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func whereTo(chat string, r *room) jid.JID {
	where := r.Server
	if where == "" {
		if where = jid.MessengerServer; r.Group {
			where = jid.GroupServer
		}
	}
	return jid.NewJID(chat, where)
}

func words(text string) *waCommon.MessageText { return &waCommon.MessageText{Text: &text} }

func (m *messenger) sendSealed(ctx context.Context, o order, r *room) (receipt, error) {
	cli, err := m.ready(ctx)
	if err != nil {
		return receipt{}, err
	}
	more := &waMsgApplication.MessageApplication_Metadata{}
	if o.Reply != nil && strings.HasPrefix(o.Reply.ID, sealedID) {
		more.QuotedMessage = &waMsgApplication.MessageApplication_Metadata_QuotedMessage{
			StanzaID:    proto.String(strings.TrimPrefix(o.Reply.ID, sealedID)),
			Participant: proto.String(jid.NewJID(o.Reply.Who, jid.MessengerServer).String()),
		}
	}
	return m.ship(ctx, cli, whereTo(o.Chat, r), o.Chat, more, &app.ConsumerApplication_Payload{Payload: &app.ConsumerApplication_Payload_Content{Content: &app.ConsumerApplication_Content{
		Content: &app.ConsumerApplication_Content_MessageText{MessageText: words(o.Text)},
	}}})
}

func (m *messenger) changeSealed(ctx context.Context, o order, r *room) error {
	cli, err := m.ready(ctx)
	if err != nil {
		return err
	}
	to := whereTo(o.Chat, r)
	key := &waCommon.MessageKey{RemoteJID: proto.String(to.String()), ID: proto.String(strings.TrimPrefix(o.ID, sealedID)), FromMe: proto.Bool(o.Do != "react" || o.Mine)}
	if who := num(m.me); r.Group {
		if !key.GetFromMe() {
			who = o.Who
		}
		key.Participant = proto.String(jid.NewJID(who, jid.MessengerServer).String())
	}
	what := &app.ConsumerApplication_Payload{Payload: &app.ConsumerApplication_Payload_Content{Content: &app.ConsumerApplication_Content{
		Content: &app.ConsumerApplication_Content_EditMessage{EditMessage: &app.ConsumerApplication_EditMessage{Key: key, Message: words(o.Text), TimestampMS: proto.Int64(time.Now().UnixMilli())}},
	}}}
	if o.Do == "delete" {
		what = &app.ConsumerApplication_Payload{Payload: &app.ConsumerApplication_Payload_ApplicationData{ApplicationData: &app.ConsumerApplication_ApplicationData{
			ApplicationContent: &app.ConsumerApplication_ApplicationData_Revoke{Revoke: &app.ConsumerApplication_RevokeMessage{Key: key}},
		}}}
	}
	if o.Do == "react" {
		what = &app.ConsumerApplication_Payload{Payload: &app.ConsumerApplication_Payload_Content{Content: &app.ConsumerApplication_Content{
			Content: &app.ConsumerApplication_Content_ReactionMessage{ReactionMessage: &app.ConsumerApplication_ReactionMessage{Key: key, Text: &o.Emoji, SenderTimestampMS: proto.Int64(time.Now().UnixMilli())}},
		}}}
	}
	_, err = m.ship(ctx, cli, to, o.Chat, &waMsgApplication.MessageApplication_Metadata{}, what)
	return err
}

func (m *messenger) ship(ctx context.Context, cli *whatsmeow.Client, to jid.JID, chat string, more *waMsgApplication.MessageApplication_Metadata, what *app.ConsumerApplication_Payload) (receipt, error) {
	id := strconv.FormatInt(methods.GenerateEpochID()&^(0x1f<<17), 10) // the numbers Messenger's own page uses
	done, err := cli.SendFBMessage(ctx, to, &app.ConsumerApplication{Payload: what}, more, whatsmeow.SendRequestExtra{ID: id})
	if err != nil {
		if errors.Is(err, whatsmeow.ErrNotConnected) || errors.Is(err, whatsmeow.ErrNotLoggedIn) {
			return receipt{}, err
		} else if errors.Is(err, whatsmeow.ErrServerReturnedError) {
			return receipt{}, errRefused
		}
		return receipt{}, unsure{err}
	}
	at := cmp.Or(done.Timestamp, time.Now()).UnixMilli()
	m.b.note(sealedID+id, chat, at)
	return receipt{id: sealedID + id, time: at, sealed: true}, nil
}

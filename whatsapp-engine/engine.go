package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/socket"
	"go.mau.fi/whatsmeow/store"
	"google.golang.org/protobuf/proto"
)

func init() { // what your phone shows in its list of linked devices
	store.DeviceProps.Os = proto.String("SOLCRUX")
	store.DeviceProps.PlatformType = waCompanionReg.DeviceProps_DESKTOP.Enum()
	// and how much of the old chats it hands over: a year, up to 500 MB
	store.DeviceProps.RequireFullSync = proto.Bool(true)
	store.DeviceProps.HistorySyncConfig.FullSyncDaysLimit = proto.Uint32(365)
	store.DeviceProps.HistorySyncConfig.FullSyncSizeMbLimit = proto.Uint32(500)
}

// engine holds at most one thing at a time: a linking attempt or a linked account.
type engine struct {
	say  func(news)
	safe safe
	drop string                  // the folder for files on their way
	tune func(*whatsmeow.Client) // tests lead the client to their own server here

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
	live   *account
}

func newEngine(s safe, drop string, say func(news)) *engine {
	return &engine{say: say, safe: s, drop: drop}
}

func state(name string, more ...news) news {
	n := news{"on": "state", "state": name}
	for _, m := range more {
		for k, v := range m {
			n[k] = v
		}
	}
	return n
}

// The two ways it can end: unlinked means the session is gone, stopped means it is kept.
func unlinked(why string, err error) news { return ended("unlinked", why, err) }
func stopped(why string, err error) news  { return ended("stopped", why, err) }

func ended(name, why string, err error) news {
	n := state(name, news{"why": why})
	if err != nil {
		n["detail"] = err.Error()
	}
	return n
}

func (e *engine) start() {
	if e.safe.empty() {
		e.say(state("unlinked"))
	} else {
		e.run(false)
	}
}

// run stops whatever was going on and opens the session. Only with link set may it start a new one.
func (e *engine) run(link bool) {
	e.stop()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	e.mu.Lock()
	e.cancel, e.done = cancel, done
	e.mu.Unlock()
	go func() {
		defer close(done)
		defer cancel()
		if last := e.visit(ctx, link); ctx.Err() == nil {
			e.say(last)
		}
	}()
}

func (e *engine) stop() {
	e.mu.Lock()
	cancel, done := e.cancel, e.done
	e.cancel, e.done = nil, nil
	e.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

func (e *engine) account() *account {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.live
}

func (e *engine) setAccount(a *account) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.live = a
}

func (e *engine) obey(o order) {
	a := e.account()
	switch o.Do {
	case "link":
		if a == nil {
			e.run(true)
		}
	case "again", "cancel": // cancel: if the phone was faster, the link is there and start uses it
		if a == nil {
			e.stop()
			e.start()
		}
	case "send":
		if a == nil {
			e.say(news{"on": "sent", "ref": o.Ref, "error": plain(errOffline)})
			return
		}
		a.outbox <- o
	case "react":
		if a == nil {
			e.say(news{"on": "error", "what": "react", "chat": o.Chat, "error": plain(errOffline)})
			return
		}
		a.outbox <- o // in line with the messages, so nothing overtakes
	case "edit", "delete":
		if a == nil {
			e.say(news{"on": "error", "what": o.Do, "chat": o.Chat, "error": plain(errOffline)})
			return
		}
		a.outbox <- o
	case "check":
		if a != nil {
			go a.check(o.Wake)
		}
	case "history":
		if a == nil {
			e.say(news{"on": "history", "ref": o.Ref, "chat": o.Chat, "error": plain(errOffline)})
			return
		}
		go a.older(o)
	case "fetch":
		if a == nil {
			e.say(news{"on": "file", "ref": o.Ref, "error": plain(errOffline)})
			return
		}
		go a.fetch(o)
	case "find":
		if a == nil {
			e.say(news{"on": "found", "ref": o.Ref, "error": plain(errOffline)})
			return
		}
		go a.find(o)
	case "read":
		if a != nil {
			go a.markRead(o)
		}
	case "hangup":
		if a != nil {
			go a.decline(o)
		}
	case "unlink":
		e.unlink(a)
	}
}

func (e *engine) unlink(a *account) {
	err := errOffline
	if a != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		err = a.cli.Logout(ctx)
	}
	e.stop()
	if gone := e.safe.forget(); gone != nil {
		e.say(unlinked("The session files could not be deleted.", gone))
	} else if err != nil {
		e.say(unlinked("Forgotten on this PC, but WhatsApp did not answer. On your phone, open Settings, Linked devices, tap SOLCRUX and log it out.", err))
	} else {
		e.say(state("unlinked"))
	}
}

// visit opens the session, links it if needed, and stays until it is stopped or WhatsApp ends it.
func (e *engine) visit(ctx context.Context, link bool) (last news) {
	if link {
		if err := e.safe.forget(); err != nil {
			return unlinked("The old session files could not be deleted.", err)
		}
	}
	all, err := e.safe.open(ctx)
	if err != nil {
		return unlinked("The saved link could not be opened, so please link again.", err)
	}
	keep := false
	defer func() {
		_ = all.Close()
		if !keep || last["state"] == "unlinked" {
			_ = e.safe.forget()
		}
	}()
	device, err := all.GetFirstDevice(ctx)
	if err != nil {
		keep = true
		return stopped("The saved link could not be read.", err)
	}
	if device.ID == nil && !link { // left over from a linking that never finished
		return state("unlinked")
	}

	a := newAccount(e, device, all)
	defer a.hangUp()
	defer context.AfterFunc(ctx, a.hangUp)()
	if device.ID == nil {
		last = e.link(ctx, a)
		keep = device.ID != nil
		if last != nil || ctx.Err() != nil {
			return last
		}
		_ = all.put("loading", "", nil) // the old chats are on their way
	} else {
		keep = true
		e.say(state("connecting", a.hello()))
	}

	e.setAccount(a)
	defer e.setAccount(nil)
	go a.post()
	go a.past()
	go a.lists()
	a.cli.InitialAutoReconnect = true // from here on it keeps trying by itself
	if err = a.cli.ConnectContext(a.life); err != nil {
		return stopped(plain(err), err)
	}
	select {
	case <-ctx.Done():
		return nil
	case last = <-a.end:
		return last
	}
}

var (
	errOffline = errors.New("not connected")
	errPasskey = errors.New("WhatsApp asked for a passkey")
	errExpired = errors.New("the QR codes ran out before one was scanned")
	errOldLink = errors.New("the phone does not know linked devices yet")
)

// link shows QR codes until the phone scans one. WhatsApp changes the code every 20 seconds.
func (e *engine) link(ctx context.Context, a *account) news {
	e.say(state("linking"))
	codes, err := a.cli.GetQRChannel(a.life)
	if err == nil {
		err = a.cli.ConnectContext(a.life)
	}
	for err == nil {
		select {
		case <-ctx.Done():
			return nil
		case c := <-codes: // the zero item, once closed, has no event
			switch c.Event {
			case whatsmeow.QRChannelEventCode:
				code, bad := qrcode.New(c.Code, qrcode.Low)
				if bad != nil {
					err = bad
					break
				}
				code.DisableBorder = true
				e.say(news{"on": "qr", "url": c.Code, "dots": code.Bitmap()})
			case whatsmeow.QRChannelSuccess.Event:
				e.say(state("linking", news{"scanned": true}))
				select { // WhatsApp hangs up once the link is made, and wants a fresh call
				case <-ctx.Done():
				case <-a.again:
				case <-time.After(10 * time.Second):
				}
				a.cli.Disconnect()
				return nil
			case whatsmeow.QRChannelEventPasskeyRequest:
				err = errPasskey
			case whatsmeow.QRChannelScannedWithoutMultidevice.Event:
				err = errOldLink
			case whatsmeow.QRChannelEventError:
				err = c.Error
			case whatsmeow.QRChannelTimeout.Event:
				err = errExpired
			default: // WhatsApp refused, and the account hears the reason
				select {
				case <-ctx.Done():
					return nil
				case last := <-a.end:
					last["state"] = "unlinked"
					return last
				case <-time.After(time.Second):
					err = errors.New("linking ended early: " + c.Event)
				}
			}
		}
	}
	if ctx.Err() != nil {
		return nil
	}
	return unlinked(plain(err), err)
}

// plain says what went wrong in words for a person.
func plain(err error) string {
	switch {
	case errors.Is(err, errExpired):
		return "The QR code ran out. Get a new one and try again."
	case errors.Is(err, errPasskey):
		return "WhatsApp wants a passkey before it links this PC. SOLCRUX cannot do that yet."
	case errors.Is(err, errOldLink):
		return "Update WhatsApp on your phone first, then try again."
	case errors.Is(err, errOffline), errors.Is(err, whatsmeow.ErrNotConnected), errors.Is(err, whatsmeow.ErrNotLoggedIn):
		return "WhatsApp is not connected right now."
	case errors.Is(err, whatsmeow.ErrMessageTimedOut), errors.Is(err, whatsmeow.ErrIQTimedOut), errors.Is(err, context.DeadlineExceeded), errors.As(err, new(*whatsmeow.DisconnectedError)):
		return "WhatsApp took too long to answer. Check your phone to see if it went through."
	case errors.Is(err, whatsmeow.ErrNoPermissionInGroup):
		return "Only admins can write in this group."
	case errors.Is(err, whatsmeow.ErrRecipientNotOnWhatsApp):
		return "This person is not on WhatsApp."
	case errors.Is(err, errTooBig):
		return "WhatsApp takes files up to 2 GB."
	case errors.Is(err, errStickerText):
		return "A WhatsApp sticker cannot have words with it. Send them on their own."
	case errors.Is(err, errNoFile):
		return "The file could not be opened."
	case errors.Is(err, errGone), errors.Is(err, whatsmeow.ErrMediaNotAvailableOnPhone):
		return "This is no longer on WhatsApp, and your phone does not have it either."
	case errors.Is(err, errPhone):
		return "Your phone did not answer. Open WhatsApp on your phone, then try again."
	case errors.Is(err, errNoPicture):
		return "There is no picture."
	case errors.Is(err, whatsmeow.ErrServerReturnedError), errors.As(err, new(*whatsmeow.IQError)):
		return "WhatsApp said no to that."
	case errors.Is(err, socket.ErrDialFailed), errors.Is(err, whatsmeow.ErrHandshakeTimeout), errors.Is(err, socket.ErrSocketClosed):
		return "WhatsApp could not be reached. Check your internet."
	}
	return "That did not work."
}

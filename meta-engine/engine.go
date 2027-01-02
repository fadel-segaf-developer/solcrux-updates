package main

import (
	"context"
	"errors"
	"net"
	"regexp"
	"sync"
	"time"

	"go.mau.fi/mautrix-meta/pkg/instameow"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/whatsmeow"
)

// line is one connection to a network, from loading the page until it breaks.
type line interface {
	stay(ctx context.Context) error // returns why it ended
	send(ctx context.Context, o order) (receipt, error)
	change(ctx context.Context, o order) error // edit, delete, react
	read(ctx context.Context, o order) error
	load(ctx context.Context, t ticket, folder string) (place, mime string, err error)
	older(ctx context.Context, o order) (end bool, err error)
	leave(ctx context.Context) error // logs this PC out, as far as the network lets us
}

type receipt struct {
	id     string
	time   int64
	sealed bool
}

type network struct {
	name, site string
	line       func(e *engine, b *book) line
}

var nets = map[string]network{
	"messenger": {"Messenger", "facebook.com", newMessenger},
	"instagram": {"Instagram", "instagram.com", newInstagram},
}

// engine holds at most one account at a time.
type engine struct {
	network
	say  func(news)
	safe safe
	drop string                      // the folder both programs share
	wait func(try int) time.Duration // before the next try

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
	live   line
	outbox chan order
	wake   chan struct{}
}

func newEngine(net string, s safe, say func(news)) *engine {
	e := &engine{network: nets[net], say: say, safe: s, outbox: make(chan order, 100), wake: make(chan struct{}, 1)}
	e.wait = func(try int) time.Duration { return min(5*time.Second<<min(try, 6), 5*time.Minute) }
	go e.post()
	return e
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
func ended(name, why string, err error) news {
	n := state(name, news{"why": why})
	if err != nil {
		n["detail"] = clean(err)
	}
	return n
}

func (e *engine) start() {
	if e.safe.empty() {
		e.say(state("unlinked"))
	} else {
		e.run(nil)
	}
}

// run stops whatever was going on and opens the session, or starts a new one with a fresh login.
func (e *engine) run(login map[string]string) {
	e.stop()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	e.mu.Lock()
	e.cancel, e.done = cancel, done
	e.mu.Unlock()
	go func() {
		defer close(done)
		defer cancel()
		if last := e.visit(ctx, login); ctx.Err() == nil {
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

func (e *engine) line() line {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.live
}

func (e *engine) setLine(l line) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.live = l
}

func (e *engine) running() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.done == nil {
		return false
	}
	select {
	case <-e.done:
		return false
	default:
		return true
	}
}

func (e *engine) obey(o order) {
	switch o.Do {
	case "login":
		if len(o.Login) > 0 {
			e.run(o.Login)
		}
	case "again", "cancel":
		if !e.running() {
			e.start()
		}
	case "send", "edit", "delete", "react":
		e.outbox <- o // one after the other, so nothing overtakes
	case "history":
		go e.history(o)
	case "fetch":
		go e.fetch(o)
	case "read":
		go e.read(o)
	case "check": // their line tells everything by itself. Only after sleep it may be dead and not know it
		if o.Wake && e.running() {
			select {
			case e.wake <- struct{}{}:
			default:
			}
		}
	case "unlink":
		e.unlink()
	}
}

// post sends what you wrote, each thing once. What does not go out is never tried again by itself.
func (e *engine) post() {
	for o := range e.outbox {
		l, err := e.line(), errOffline
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		if o.Do == "send" {
			var r receipt
			if l != nil {
				r, err = l.send(ctx, o)
			}
			if err != nil {
				n := news{"on": "sent", "ref": o.Ref, "chat": o.Chat, "error": e.plain(err), "detail": clean(err)}
				if errors.As(err, new(unsure)) {
					n["unsure"] = true
				}
				e.say(n)
			} else {
				e.say(news{"on": "sent", "ref": o.Ref, "chat": o.Chat, "id": r.id, "time": r.time, "sealed": r.sealed})
			}
		} else {
			if l != nil {
				err = l.change(ctx, o)
			}
			if err != nil {
				e.say(news{"on": "error", "what": o.Do, "chat": o.Chat, "id": o.ID, "error": e.plain(err), "detail": clean(err)})
			} else if o.Do == "react" {
				e.say(news{"on": "reaction", "id": o.ID, "chat": o.Chat, "mine": true, "emoji": o.Emoji})
			} else if o.Do == "edit" {
				e.say(news{"on": "edit", "id": o.ID, "chat": o.Chat, "text": o.Text})
			} else {
				e.say(news{"on": "edit", "id": o.ID, "chat": o.Chat, "deleted": true})
			}
		}
		cancel()
	}
}

func (e *engine) history(o order) {
	l, err, end := e.line(), errOffline, false
	if l != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		end, err = l.older(ctx, o)
	}
	n := news{"on": "history", "ref": o.Ref, "chat": o.Chat, "end": end}
	if err != nil {
		n["error"], n["detail"] = e.plain(err), clean(err)
	}
	e.say(n)
}

func (e *engine) fetch(o order) {
	t, err := readTicket(o.Token)
	n := news{"on": "file", "ref": o.Ref}
	if l := e.line(); err != nil {
		err = errGone
	} else if l == nil {
		err = errOffline
	} else {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		n["path"], n["mime"], err = l.load(ctx, t, e.drop)
	}
	if err != nil {
		n = news{"on": "file", "ref": o.Ref, "error": e.plain(err), "detail": clean(err)}
	}
	e.say(n)
}

// read tells them that you saw it. If that does not work, nothing bad happens.
func (e *engine) read(o order) {
	if l := e.line(); l != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = l.read(ctx, o)
	}
}

func (e *engine) unlink() {
	err := errOffline
	if l := e.line(); l != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		err = l.leave(ctx)
	}
	e.stop()
	if gone := e.safe.forget(); gone != nil {
		e.say(ended("unlinked", "The session files could not be deleted.", gone))
	} else if err != nil {
		e.say(ended("unlinked", "Forgotten on this PC, but "+e.name+" did not confirm it. You can end the login yourself on "+e.site+", under where you are logged in.", err))
	} else {
		e.say(state("unlinked"))
	}
}

// visit opens the session and keeps a connection going until it is stopped or the network ends it.
func (e *engine) visit(ctx context.Context, login map[string]string) (last news) {
	if login != nil {
		if err := e.safe.forget(); err != nil {
			return ended("unlinked", "The old session files could not be deleted.", err)
		}
	}
	all, err := e.safe.open(ctx)
	if err != nil {
		return ended("unlinked", "The saved login could not be opened, so please log in again.", err)
	}
	b := newBook(all)
	defer func() {
		_ = all.Close()
		if !b.keep() || last["state"] == "unlinked" { // never got in, or thrown out
			_ = e.safe.forget()
		}
	}()
	if login != nil {
		b.login = login
		e.say(state("linking"))
	} else if err = b.load(); err != nil {
		return ended("stopped", "The saved login could not be read.", err)
	} else if !b.keep() { // left over from a login that never finished
		return state("unlinked")
	} else {
		e.say(state("connecting", b.hello()))
	}

	for try := 0; ; try++ {
		l, began := e.network.line(e, b), time.Now()
		e.setLine(l)
		turn, stop := context.WithCancel(ctx)
		woke := make(chan bool, 1)
		go func() {
			select {
			case <-e.wake:
				woke <- true
				stop()
			case <-turn.Done():
				woke <- false
			}
		}()
		err = l.stay(turn)
		stop()
		e.setLine(nil)
		if ctx.Err() != nil {
			return nil
		}
		if <-woke {
			try = -1
			continue
		}
		if n := e.verdict(err, b.keep(), try); n != nil {
			return n
		}
		if time.Since(began) > 2*time.Minute {
			try = 0
		}
		e.say(state("offline", b.hello()))
		select {
		case <-ctx.Done():
			return nil
		case <-e.wake:
		case <-time.After(e.wait(try)):
		}
	}
}

// verdict says whether this is the end. nil means: wait a little, then try again.
func (e *engine) verdict(err error, known bool, try int) news {
	out, asks := errors.Is(err, httpclient.ErrTokenInvalidated), e.asks(err)
	if !known || out { // the first time it has to work at once, so you can see what is wrong
		return ended("unlinked", e.plain(err), err)
	}
	if asks || (try >= 6 && !reach(err)) {
		return ended("stopped", e.plain(err), err)
	}
	return nil
}

var (
	errOffline = errors.New("not connected")
	errReload  = errors.New("the page has to be loaded again")
	errRefused = errors.New("the network refused it")
	errNoChat  = errors.New("unknown chat")
	errSealed  = errors.New("older encrypted messages are only on your other devices")
)

// unsure wraps an error after which a message may have gone out anyway.
type unsure struct{ error }

func (u unsure) Unwrap() error { return u.error }

// asks: the network wants you to do something on its own site first.
func (e *engine) asks(err error) bool {
	return errors.Is(err, httpclient.ErrChallengeRequired) || errors.Is(err, httpclient.ErrCheckpointRequired) ||
		errors.Is(err, httpclient.ErrConsentRequired) || errors.Is(err, httpclient.ErrAccountSuspended)
}

// reach: it is the internet, not the network's answer.
func reach(err error) bool {
	return !errors.Is(err, httpclient.ErrTooManyRedirects) && (errors.As(err, new(net.Error)) || errors.Is(err, httpclient.ErrRequestFailed) || errors.Is(err, httpclient.ErrResponseReadFailed) || errors.Is(err, httpclient.ErrMaxRetriesReached))
}

// plain says what went wrong in words for a person.
func (e *engine) plain(err error) string {
	switch {
	case errors.As(err, new(unsure)):
		return e.name + " did not confirm it. Look in the app or on " + e.site + " to see if it went through."
	case errors.Is(err, errOffline), errors.Is(err, whatsmeow.ErrNotConnected), errors.Is(err, whatsmeow.ErrNotLoggedIn):
		return e.name + " is not connected right now."
	case errors.Is(err, errSealed):
		return "This chat is encrypted. Older messages stay on your phone for now; new ones show up here."
	case errors.Is(err, errNoChat):
		return "SOLCRUX does not know this chat yet."
	case errors.Is(err, errGone):
		return e.name + " does not have this file any more."
	case errors.Is(err, errRefused):
		return e.name + " said no to that."
	case errors.Is(err, instameow.ErrInboxMissingViewer), errors.Is(err, httpclient.ErrTooManyRedirects):
		return e.name + " did not recognise this login. Log in again."
	case errors.Is(err, httpclient.ErrTokenInvalidated):
		return e.name + " ended this login. Log in again if you like."
	case errors.Is(err, httpclient.ErrAccountSuspended):
		return e.name + " has locked this account. Open " + e.site + " in your browser to see why."
	case e.asks(err):
		return e.name + " wants you to check something first. Open " + e.site + " in your browser, do what it asks, then try again."
	case errors.Is(err, httpclient.ErrRateLimited):
		return e.name + " says it is too much at once. Wait a while, then try again."
	case reach(err):
		return e.name + " could not be reached. Check your internet."
	}
	return e.name + " answered in a way SOLCRUX does not understand. It may have changed something."
}

var (
	address = regexp.MustCompile(`[a-z]+://[^\s"]+`)
	secret  = regexp.MustCompile(`[\w%:.+/=-]{24,}`)
)

// clean is an error for the curious, without addresses and without anything that looks like a key.
func clean(err error) string {
	s := secret.ReplaceAllString(address.ReplaceAllString(err.Error(), "(address)"), "…")
	return string([]rune(s)[:min(len([]rune(s)), 200)])
}

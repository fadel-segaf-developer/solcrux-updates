package main

import (
	"context"
	"time"

	"go.mau.fi/whatsmeow/types"
)

// Calls. Here we only hear that somebody rings, and can decline. The sound needs WhatsApp's own page (app/core/whatsapp-call.cjs).

const ringFor = 90 * time.Second // if nobody tells us the end
const tooOld = time.Minute       // after a broken line WhatsApp repeats what happened: that is no longer ringing

type ring struct {
	chat  string
	from  types.JID
	timer *time.Timer
}

func (a *account) rang(c *types.BasicCallMeta, n news, video bool) {
	if time.Since(c.Timestamp) > tooOld {
		return
	}
	r := &ring{chat: n["chat"].(string), from: c.CallCreator}
	a.mu.Lock()
	if a.rings == nil {
		a.rings = map[string]*ring{}
	}
	_, old := a.rings[c.CallID]
	old = old || a.rung[c.CallID] // WhatsApp may tell it once more after you picked up on your phone
	if !old {
		r.timer = time.AfterFunc(ringFor, func() { a.ringOver(c.CallID, "no answer") })
		a.rings[c.CallID] = r
	}
	a.mu.Unlock()
	if !old {
		group := !c.GroupJID.IsEmpty()
		a.e.say(news{"on": "call", "chat": r.chat, "call": c.CallID, "state": "in", "who": n["who"], "from": n["from"], "group": group, "video": video, "here": false, "refuse": !group})
	}
}

func (a *account) ringOver(id, why string) {
	a.mu.Lock()
	r := a.rings[id]
	delete(a.rings, id)
	if a.rung == nil || len(a.rung) > 500 {
		a.rung = map[string]bool{}
	}
	a.rung[id] = true
	a.mu.Unlock()
	if r != nil {
		r.timer.Stop()
		a.e.say(news{"on": "call", "chat": r.chat, "call": id, "state": "over", "why": why})
	}
}

func (a *account) decline(o order) {
	a.mu.Lock()
	r := a.rings[o.Call]
	a.mu.Unlock()
	if r == nil {
		return
	}
	ctx, cancel := context.WithTimeout(a.life, 10*time.Second)
	defer cancel()
	if err := a.cli.RejectCall(ctx, r.from, o.Call); err != nil {
		a.e.say(news{"on": "error", "what": "decline", "chat": r.chat, "error": plain(err)})
		return
	}
	a.ringOver(o.Call, "declined")
}

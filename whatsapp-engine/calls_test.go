package main

import (
	"strconv"
	"testing"
	"time"

	wa "go.mau.fi/whatsmeow/binary"
)

func TestCalls(t *testing.T) {
	t.Parallel()
	s, a, _ := linked(t)
	mali := s.friend.pn.String()
	send := func(id, tag string, more wa.Attrs) {
		at := wa.Attrs{"call-creator": s.friend.lid, "call-id": id, "caller_pn": s.friend.pn}
		for k, v := range more {
			at[k] = v
		}
		s.now().send(wa.Node{Tag: "call", Attrs: wa.Attrs{"from": s.friend.lid, "id": id + tag, "t": strconv.FormatInt(time.Now().Unix(), 10), "platform": "android", "version": "2"}, Content: []wa.Node{{Tag: tag, Attrs: at, Content: []wa.Node{}}}})
	}
	call := func(what string) news {
		return a.until(what, func(n news) bool { return n["on"] == "call" })
	}
	send("C1", "offer", nil)
	want(t, call("ringing"), news{"chat": mali, "call": "C1", "state": "in", "here": false, "refuse": true, "group": false})
	send("C1", "terminate", nil)
	want(t, call("the end"), news{"chat": mali, "call": "C1", "state": "over", "why": "no answer"})
	send("C2", "offer", nil)
	call("ringing")
	send("C2", "terminate", wa.Attrs{"reason": "accepted_elsewhere"})
	want(t, call("the end"), news{"call": "C2", "why": "elsewhere"})
	send("C3", "offer", nil)
	call("ringing")
	a.obey(order{Do: "hangup", Chat: mali, Call: "C3"})
	want(t, call("the end"), news{"call": "C3", "why": "declined"})
	select {
	case got := <-calledBack:
		if got != "reject C3" {
			t.Errorf("told WhatsApp %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Error("WhatsApp was not told")
	}
}

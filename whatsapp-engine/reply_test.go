package main

import (
	"testing"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

func TestReplyAndReact(t *testing.T) {
	t.Parallel()
	s, a, _ := linked(t)
	s.write(s.friend, "q1", text("dinner?"), nil)
	a.next("message")

	// an answer to a friend's message, and to one of my own
	ask := func(q quote) *waE2E.ExtendedTextMessage {
		t.Helper()
		a.obey(order{Do: "send", Chat: mali, Ref: "r", Text: "yes", Reply: &q})
		if n := a.next("sent"); n["error"] != nil {
			t.Fatal(n)
		}
		return s.read(s.friend, <-s.got).GetExtendedTextMessage()
	}
	m := ask(quote{spot: spot{ID: "q1", Who: mali}, Text: "dinner?"})
	if c := m.GetContextInfo(); m.GetText() != "yes" || c.GetStanzaID() != "q1" || c.GetParticipant() != s.friend.lid.String() && c.GetParticipant() != mali || c.GetQuotedMessage().GetConversation() != "dinner?" {
		t.Errorf("answer: %v", m)
	}
	mine := ask(quote{spot: spot{ID: "my1", Mine: true}, Text: "hello"}).GetContextInfo().GetParticipant()
	if mine != self && mine != s.meLID.ToNonAD().String() {
		t.Errorf("my own message belongs to %s", mine)
	}

	// where messages disappear, an answer does too, and the timer itself stays clean
	s.write(s.friend, "q2", &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("gone soon"), ContextInfo: &waE2E.ContextInfo{Expiration: proto.Uint32(86400)}}}, nil)
	a.next("message")
	if c := ask(quote{spot: spot{ID: "q2", Who: mali}}).GetContextInfo(); c.GetExpiration() != 86400 || c.GetStanzaID() != "q2" {
		t.Errorf("timer: %v", c)
	}
	a.obey(order{Do: "send", Chat: mali, Ref: "p", Text: "plain"})
	a.next("sent")
	if c := s.read(s.friend, <-s.got).GetExtendedTextMessage().GetContextInfo(); c.GetStanzaID() != "" || c.GetExpiration() != 86400 {
		t.Errorf("the old answer stuck: %v", c)
	}

	// an emoji on a message, and taken back
	for _, emoji := range []string{"🔥", ""} {
		a.obey(order{Do: "react", Chat: mali, Emoji: emoji, spot: spot{ID: "q1", Who: mali}})
		want(t, a.next("reaction"), news{"id": "q1", "chat": mali, "mine": true, "emoji": emoji})
		r := s.read(s.friend, <-s.got).GetReactionMessage()
		if r == nil || r.GetText() != emoji || r.GetKey().GetID() != "q1" || r.GetKey().GetFromMe() {
			t.Errorf("reaction: %v", r)
		}
	}
	a.obey(order{Do: "react", Chat: mali, Emoji: "👍", spot: spot{ID: "my1", Mine: true}})
	a.next("reaction")
	if r := s.read(s.friend, <-s.got).GetReactionMessage(); !r.GetKey().GetFromMe() {
		t.Errorf("on my own: %v", r)
	}
}

func TestEditAndDelete(t *testing.T) {
	t.Parallel()
	s, a, _ := linked(t)
	s.write(s.friend, "q0", &waE2E.Message{Conversation: proto.String("when?")}, nil) // you have talked before, or there would be nothing to change
	a.next("message")
	a.obey(order{Do: "edit", Chat: mali, Text: "at eight", spot: spot{ID: "my1", Mine: true}})
	want(t, a.next("edit"), news{"id": "my1", "chat": mali, "mine": true, "text": "at eight"})
	m := s.read(s.friend, <-s.got)
	p := m.GetEditedMessage().GetMessage().GetProtocolMessage()
	if p == nil {
		p = m.GetProtocolMessage()
	}
	if p.GetType() != waE2E.ProtocolMessage_MESSAGE_EDIT || p.GetKey().GetID() != "my1" || !p.GetKey().GetFromMe() || p.GetEditedMessage().GetConversation() != "at eight" {
		t.Errorf("edit: %v", m)
	}
	a.obey(order{Do: "delete", Chat: mali, spot: spot{ID: "my1", Mine: true}})
	want(t, a.next("edit"), news{"id": "my1", "chat": mali, "mine": true, "deleted": true})
	if p = s.read(s.friend, <-s.got).GetProtocolMessage(); p.GetType() != waE2E.ProtocolMessage_REVOKE || p.GetKey().GetID() != "my1" || !p.GetKey().GetFromMe() {
		t.Errorf("delete: %v", p)
	}
	a.obey(order{Do: "edit", Chat: mali, Text: " ", spot: spot{ID: "my1", Mine: true}})
	if n := a.next("error"); n["what"] != "edit" || len(s.got) != 0 {
		t.Errorf("empty: %v", n)
	}
}

package main

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"sync"
)

// book is what has to be known again after a restart: the login, the chats and who is who.
// It lies in the locked session file and nowhere else.
type book struct {
	box *box

	mu     sync.Mutex
	login  map[string]string
	saved  bool
	me     self
	rooms  map[string]*room
	names  map[string]string
	faces  map[string]string // where their pictures are
	alias  map[string]string // the encrypted side of a chat has a number of its own: that number -> the chat
	places map[string]string // message -> chat, because Messenger does not say where an edit belongs
	seen   int64             // the newest message that was already here
	fresh  int               // how often encryption was set up since the start
}

type self struct{ ID, Name string }

type room struct {
	Name    string
	Group   bool
	Who     string // the other person, if it is only one
	Members []string
	Sealed  bool   // end-to-end encrypted
	Server  string // where the encrypted side lives
	Thread  string // Instagram has a second name for every chat
	Time    int64
	Hidden  bool
}

func newBook(b *box) *book {
	return &book{box: b, rooms: map[string]*room{}, names: map[string]string{}, faces: map[string]string{}, alias: map[string]string{}, places: map[string]string{}}
}

func (b *book) load() (err error) {
	read := func(kind string, do func(id string, body []byte)) {
		if err == nil {
			err = b.box.each(kind, do)
		}
	}
	read("login", func(_ string, body []byte) { b.saved = json.Unmarshal(body, &b.login) == nil && len(b.login) > 0 })
	read("me", func(_ string, body []byte) { _ = json.Unmarshal(body, &b.me) })
	read("seen", func(_ string, body []byte) { _ = json.Unmarshal(body, &b.seen) })
	read("name", func(id string, body []byte) { b.names[id] = string(body) })
	read("face", func(id string, body []byte) { b.faces[id] = string(body) })
	read("alias", func(id string, body []byte) { b.alias[id] = string(body) })
	read("room", func(id string, body []byte) {
		r := new(room)
		if json.Unmarshal(body, r) == nil {
			b.rooms[id] = r
		}
	})
	return
}

func (b *book) put(kind, id string, what any) {
	body, err := json.Marshal(what)
	if s, ok := what.(string); ok {
		body = []byte(s)
	}
	if err == nil {
		_ = b.box.put(kind, id, body)
	}
}

// keep: there is a login that worked.
func (b *book) keep() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.saved
}

// welcome: the login works. The network changes parts of it now and then, so it is saved each time.
func (b *book) welcome(me self, login map[string]string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if me.ID != "" && me != b.me {
		b.me = me
		b.put("me", "", me)
	}
	if !b.saved || !maps.Equal(login, b.login) {
		b.login, b.saved = login, true
		b.put("login", "", login)
	}
}

func (b *book) hello() news {
	b.mu.Lock()
	defer b.mu.Unlock()
	return news{"me": b.me.ID, "name": b.me.Name}
}

func (b *book) room(id string) *room {
	b.mu.Lock()
	defer b.mu.Unlock()
	if r := b.rooms[id]; r != nil {
		r := *r
		return &r
	}
	return nil
}

// update changes a chat, makes it if it is new, and gives back the news about it if something changed.
func (b *book) update(id string, do func(r *room)) news {
	b.mu.Lock()
	defer b.mu.Unlock()
	r := b.rooms[id]
	was, _ := json.Marshal(r)
	if r == nil {
		r = new(room)
		b.rooms[id] = r
	}
	do(r)
	if now, _ := json.Marshal(r); string(now) != string(was) {
		_ = b.box.put("room", id, now)
		return b.card(id, r)
	}
	return nil
}

func (b *book) card(id string, r *room) news {
	n := news{"chat": id, "name": b.title(r), "group": r.Group, "time": r.Time, "hidden": r.Hidden, "sealed": r.Sealed}
	if r.Group {
		who := []news{}
		for _, m := range r.Members {
			who = append(who, news{"who": m, "name": b.names[m]})
		}
		n["members"] = who
	} else {
		n["who"] = r.Who
	}
	return n
}

func (b *book) title(r *room) string {
	if !r.Group && b.names[r.Who] != "" {
		return b.names[r.Who]
	} else if r.Name != "" {
		return r.Name
	}
	var first []string
	for _, m := range r.Members {
		if n, _, _ := strings.Cut(b.names[m], " "); n != "" && m != b.me.ID {
			first = append(first, n)
		}
	}
	if len(first) > 4 {
		first = append(first[:4], "…")
	}
	return strings.Join(first, ", ")
}

// call keeps a name. It gives back the chats that are called differently now.
func (b *book) call(who, name string) (cards []news) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if name == "" || b.names[who] == name {
		return nil
	}
	b.names[who] = name
	_ = b.box.put("name", who, []byte(name))
	for id, r := range b.rooms {
		if r.Who == who || slices.Contains(r.Members, who) {
			cards = append(cards, b.card(id, r))
		}
	}
	return
}

func (b *book) name(who string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.names[who]
}

func (b *book) cards() []news {
	b.mu.Lock()
	defer b.mu.Unlock()
	list := []news{}
	for id, r := range b.rooms {
		list = append(list, b.card(id, r))
	}
	return list
}

func (b *book) link(side, chat string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if side != chat && b.alias[side] != chat {
		b.alias[side] = chat
		_ = b.box.put("alias", side, []byte(chat))
	}
}

// home is the one number SOLCRUX uses for a chat.
func (b *book) home(chat string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if real := b.alias[chat]; real != "" {
		return real
	}
	return chat
}

// note remembers where a message is, and which one was the newest.
func (b *book) note(id, chat string, time int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.places) > 20000 {
		clear(b.places)
	}
	b.places[id] = chat
	if time > b.seen {
		b.seen = time
		b.put("seen", "", time)
	}
}

func (b *book) place(id string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.places[id]
}

func (b *book) newest() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.seen
}

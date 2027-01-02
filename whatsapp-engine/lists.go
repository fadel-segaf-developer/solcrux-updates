package main

import (
	"context"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

const atOnce = 200 // people or chats in one note

// lists tells the app about people, groups and chat settings: after connecting and whenever something changed.
func (a *account) lists() {
	for {
		select {
		case <-a.life.Done():
			return
		case <-a.fresh:
		}
		select { // changes come in bunches
		case <-a.life.Done():
			return
		case <-time.After(pause):
		}
		select {
		case <-a.fresh:
		default:
		}
		if !a.cli.IsLoggedIn() {
			continue
		}
		a.mu.Lock()
		known := a.known
		a.known = true
		a.mu.Unlock()
		if !known {
			a.askBlocked()
			a.askGroups()
		}
		a.sayPeople()
		a.saySettings()
		a.mu.Lock()
		var all []types.JID
		for jid := range a.groups {
			all = append(all, jid)
		}
		a.mu.Unlock()
		a.sayGroups(all...)
	}
}

func (a *account) sayList(on string, list []news) {
	for len(list) > 0 {
		n := min(atOnce, len(list))
		a.e.say(news{"on": on, "list": list[:n]})
		list = list[n:]
	}
}

func (a *account) askBlocked() {
	list, err := a.cli.GetBlocklist(a.life, "")
	if err != nil {
		return
	}
	all := map[types.JID]bool{}
	for _, item := range list.Items {
		all[a.home(item.LID, item.PN)] = true
	}
	a.mu.Lock()
	a.blocked = all
	a.mu.Unlock()
}

// sayPeople lists your address book, as your phone shared it, and whoever you blocked.
func (a *account) sayPeople() {
	all, err := a.cli.Store.Contacts.GetAllContacts(a.life)
	if err != nil {
		return
	}
	who := map[types.JID]bool{}
	for jid, c := range all {
		if shown(jid) && (c.FullName != "" || c.FirstName != "") {
			who[a.home(jid, types.EmptyJID)] = false
		}
	}
	a.mu.Lock()
	for jid := range a.blocked {
		who[jid] = true
	}
	a.mu.Unlock()
	delete(who, a.me())
	var list []news
	for jid, blocked := range who {
		list = append(list, news{"who": jid.String(), "chat": jid.String(), "name": a.name(jid, ""), "pic": a.pic(jid), "blocked": blocked, "firm": a.firm(jid, false)})
	}
	for jid, c := range all { // businesses that wrote to you
		if home := a.home(jid, types.EmptyJID); shown(jid) && c.BusinessName != "" && a.firm(home, false) {
			list = append(list, news{"who": home.String(), "firm": true})
		}
	}
	a.sayList("people", list)
}

// find asks WhatsApp whether somebody has this phone number there. One question for one press of yours, never a list.
func (a *account) find(o order) {
	ctx, cancel := context.WithTimeout(a.life, 20*time.Second)
	defer cancel()
	list, err := a.cli.IsOnWhatsApp(ctx, []string{"+" + o.Text}) // the plus belongs to it
	if err == nil && (len(list) == 0 || !list[0].IsIn) {
		err = whatsmeow.ErrRecipientNotOnWhatsApp
	}
	if err != nil {
		a.e.say(news{"on": "found", "ref": o.Ref, "error": plain(err)})
		return
	}
	jid := a.home(list[0].JID, list[0].PhoneNumber)
	who := news{"who": jid.String(), "chat": jid.String(), "name": a.name(jid, ""), "pic": a.pic(jid)}
	a.sayList("people", []news{who})
	a.e.say(news{"on": "found", "ref": o.Ref, "chat": jid.String()})
}

// saySettings lists every chat that was ever muted or archived.
func (a *account) saySettings() {
	rows, err := a.box.db.QueryContext(a.life, "SELECT chat_jid, muted_until, archived FROM whatsmeow_chat_settings")
	if err != nil {
		return
	}
	defer rows.Close()
	var list []news
	for rows.Next() {
		var chat string
		var until int64
		var hidden bool
		if rows.Scan(&chat, &until, &hidden) != nil {
			return
		}
		if jid, err := types.ParseJID(chat); err == nil && shown(jid) {
			list = append(list, news{"chat": a.home(jid, types.EmptyJID).String(), "group": jid.Server == types.GroupServer, "muted": until < 0 || until > time.Now().Unix(), "hidden": hidden})
		}
	}
	a.sayList("chats", list)
}

func (a *account) sayChat(jid types.JID, n news) {
	if !shown(jid) {
		return
	}
	n["chat"], n["group"] = a.home(jid, types.EmptyJID).String(), jid.Server == types.GroupServer
	a.sayList("chats", []news{n})
}

/* ---------- Groups ---------- */

var askAgain = 30 * time.Second // before asking for the groups once more

func (a *account) askGroups() {
	all, err := a.cli.GetJoinedGroups(a.life)
	if err != nil {
		a.mu.Lock()
		a.known = false
		a.mu.Unlock()
		time.AfterFunc(askAgain, func() { poke(a.fresh) }) // without this, groups would stay unknown until the next restart
		return
	}
	for _, g := range all {
		a.learnGroup(g)
	}
}

// askGroup asks WhatsApp only about groups it has not told us about, or when something in it changed.
func (a *account) askGroup(jid types.JID, changed bool) *group {
	a.mu.Lock()
	g := a.groups[jid]
	a.mu.Unlock()
	if g != nil && !changed {
		return g
	}
	ctx, cancel := context.WithTimeout(a.life, 10*time.Second)
	defer cancel()
	info, err := a.cli.GetGroupInfo(ctx, jid)
	if err != nil {
		return g
	}
	g = a.learnGroup(info)
	if changed {
		a.sayGroups(jid)
	}
	return g
}

func (a *account) learnGroup(info *types.GroupInfo) *group {
	g := &group{GroupInfo: info, admins: map[types.JID]bool{}}
	for _, p := range info.Participants {
		if p.IsAdmin || p.IsSuperAdmin {
			g.admins[a.home(p.JID, p.PhoneNumber)] = true
		}
	}
	if info.DisappearingTimer > 0 || a.timer(info.JID) != nil {
		a.setTimer(info.JID, info.DisappearingTimer, time.Now().Unix())
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.groups[info.JID] = g
	return g
}

func (a *account) sayGroups(all ...types.JID) {
	var list []news
	for _, jid := range all {
		a.mu.Lock()
		g := a.groups[jid]
		a.mu.Unlock()
		if g == nil || g.IsParent { // a community itself is not a chat, only the groups in it are
			continue
		}
		members := []news{}
		for _, p := range g.Participants[:min(len(g.Participants), 300)] {
			who := a.home(p.JID, p.PhoneNumber)
			name := a.myName()
			if who != a.me() {
				name = a.name(who, p.DisplayName)
			}
			members = append(members, news{"who": who.String(), "name": name})
		}
		list = append(list, news{"chat": jid.String(), "name": first(g.Name, "Group"), "group": true, "members": members, "pic": a.pic(jid)})
	}
	a.sayList("chats", list)
}

/* ---------- Pictures of people and groups ---------- */

// pic is the token of a profile picture. It changes when the picture does. Whether there is one shows only when it is fetched.
func (a *account) pic(jid types.JID) string {
	a.mu.Lock()
	number := a.pics[jid]
	a.mu.Unlock()
	switch number {
	case "-":
		return ""
	case "":
		return "p:" + jid.String()
	}
	return "p:" + jid.String() + "#" + number
}

func (a *account) newPic(v *events.Picture) {
	if !shown(v.JID) {
		return
	}
	jid, number := a.home(v.JID, types.EmptyJID), v.PictureID
	if v.Remove {
		number = "-"
	}
	a.mu.Lock()
	a.pics[jid] = number
	a.mu.Unlock()
	_ = a.box.put("pic", jid.String(), []byte(number))
	if jid == a.me() {
		a.e.say(state("online", a.hello()))
		return
	}
	n := news{"chat": jid.String(), "pic": a.pic(jid), "group": jid.Server == types.GroupServer}
	if jid.Server != types.GroupServer {
		n["who"] = jid.String()
		a.sayList("people", []news{{"who": jid.String(), "chat": jid.String(), "name": a.name(jid, ""), "pic": a.pic(jid)}})
	}
	a.sayList("chats", []news{n})
}

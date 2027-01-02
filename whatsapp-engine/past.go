package main

import (
	"errors"
	"slices"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// The old chats. After linking, your phone packs them into files, puts those on WhatsApp's servers and sends us a note
// for each. We write the note down first, so when the app closes halfway, the rest is fetched next time.

var (
	pause   = 1500 * time.Millisecond // before a list is told
	quiet   = 2 * time.Minute         // no more old chats for this long: that was all
	retry   = 10 * time.Second        // after a failed download, longer each time
	patient = 20 * time.Second        // for the phone to answer
)

var errPhone = errors.New("the phone did not answer")

type answer struct{ end bool }

func (a *account) keepPast(id string, n *waE2E.HistorySyncNotification) {
	if b, err := proto.Marshal(n); err == nil && a.box.put("past", id, b) == nil {
		poke(a.more)
	}
}

func (a *account) past() {
	loading := false
	_ = a.box.each("loading", func(string, []byte) { loading = true })
	part, last := 0.0, time.Now()
	if loading {
		a.e.say(news{"on": "loading", "what": "history", "part": part})
	}
	tries, later := map[string]int{}, map[string]time.Time{}
	for {
		id, n, wait := a.nextPast(later)
		switch {
		case !a.cli.IsLoggedIn():
			last, wait = time.Now(), time.Hour // Connected wakes us
		case n.GetSyncType() == waE2E.HistorySyncType_NO_HISTORY:
			part, wait = 1, 0
			_ = a.box.drop("past", id)
		case n != nil:
			h, err := a.cli.DownloadHistorySync(a.life, n, true)
			if a.life.Err() != nil {
				return
			}
			last, wait = time.Now(), 0
			if err != nil {
				tries[id]++
				later[id] = time.Now().Add(time.Duration(tries[id]) * retry)
				if missing(err) && tries[id] == 1 { // the phone can put it up again
					_ = a.cli.SendHistorySyncServerErrorReceipt(a.life, id, n.GetMediaKey())
				}
				if tries[id] > 6 {
					_ = a.box.drop("past", id)
				}
				break
			}
			a.tellPast(h, n)
			_ = a.box.drop("past", id)
			_ = a.cli.SendProtocolMessageReceipt(a.life, id, types.ReceiptTypeHistorySync)
			_ = a.cli.DeleteMedia(a.life, whatsmeow.MediaHistory, n.GetDirectPath(), n.GetFileEncSHA256(), n.GetEncHandle())
			if now := progress(h); loading && now > part {
				if part = now; part < 1 {
					a.e.say(news{"on": "loading", "what": "history", "part": part})
				}
			}
		case loading && (part >= 1 || id == "" && time.Since(last) > quiet):
			loading, wait = false, time.Hour
			_ = a.box.drop("loading", "")
			a.e.say(news{"on": "loading", "what": "history", "part": 1})
			poke(a.fresh) // by now we know more names
		case loading:
			wait = min(wait, quiet/10)
		}
		select {
		case <-a.life.Done():
			return
		case <-a.more:
		case <-time.After(wait):
		}
	}
}

// nextPast picks the next note: first what somebody is waiting for, then the oldest one. A note that failed has to wait a little:
// then there is an id but no note.
func (a *account) nextPast(later map[string]time.Time) (id string, next *waE2E.HistorySyncNotification, wait time.Duration) {
	wait = time.Hour
	_ = a.box.each("past", func(at string, body []byte) {
		n := new(waE2E.HistorySyncNotification)
		if proto.Unmarshal(body, n) != nil {
			return
		}
		if left := time.Until(later[at]); left > 0 {
			wait = min(wait, left)
			if next == nil {
				id = at
			}
		} else if next == nil || n.GetSyncType() == waE2E.HistorySyncType_ON_DEMAND && next.GetSyncType() != waE2E.HistorySyncType_ON_DEMAND {
			id, next = at, n
		}
	})
	return id, next, wait
}

// newPlace: the phone put a file with old chats up again.
func (a *account) newPlace(v *events.MediaRetry) {
	_ = a.box.each("past", func(id string, body []byte) {
		n := new(waE2E.HistorySyncNotification)
		if id != v.MessageID || proto.Unmarshal(body, n) != nil {
			return
		}
		if got, err := whatsmeow.DecryptMediaRetryNotification(v, n.GetMediaKey()); err == nil && got.GetDirectPath() != "" {
			n.DirectPath = got.DirectPath
			go a.keepPast(id, n) // not now: the list is still open
		}
	})
}

// progress: the phone counts from 0 to 100 three times, for the newest messages, the recent ones and all the rest.
func progress(h *waHistorySync.HistorySync) float64 {
	p := float64(min(h.GetProgress(), 100)) / 100
	switch h.GetSyncType() {
	case waHistorySync.HistorySync_INITIAL_BOOTSTRAP:
		if h != nil {
			return 0.02 + 0.08*p
		}
	case waHistorySync.HistorySync_RECENT:
		return 0.1 + 0.4*p
	case waHistorySync.HistorySync_FULL:
		return 0.5 + 0.5*p
	}
	return 0
}

func (a *account) tellPast(h *waHistorySync.HistorySync, note *waE2E.HistorySyncNotification) {
	asked := h.GetSyncType() == waHistorySync.HistorySync_ON_DEMAND
	for _, c := range h.GetInlineContacts() {
		for _, id := range []string{c.GetPnJID(), c.GetLidJID()} {
			if jid, err := types.ParseJID(id); err == nil && jid.User != "" && c.GetFullName() != "" {
				_ = a.cli.Store.Contacts.PutContactName(a.life, jid, c.GetFirstName(), c.GetFullName())
			}
		}
	}
	if h.GetSyncType() == waHistorySync.HistorySync_PUSH_NAME || len(h.GetInlineContacts()) > 0 {
		poke(a.fresh)
	}
	var chats []news
	type talk struct {
		*waHistorySync.Conversation
		at, number, chat types.JID
	}
	var talks []talk
	for _, c := range h.GetConversations() {
		at, err := types.ParseJID(c.GetID())
		if err != nil || !shown(at) || c.GetIsParentGroup() {
			continue
		}
		number, _ := types.ParseJID(c.GetPnJID())
		t := talk{c, at.ToNonAD(), number, a.home(at, number)}
		talks = append(talks, t)
		a.mu.Lock()
		a.raw[t.chat] = t.at
		a.mu.Unlock()
		if asked {
			continue // only messages in here, the rest is empty
		}
		a.setTimer(t.chat, c.GetEphemeralExpiration(), c.GetEphemeralSettingTimestamp())
		n := news{"chat": t.chat.String(), "group": false, "time": int64(max(c.GetConversationTimestamp(), c.GetLastMsgTimestamp())) * 1000,
			"unread": c.GetUnreadCount(), "hidden": c.GetArchived(), "muted": c.GetMuteEndTime() > uint64(time.Now().Unix()), "pic": a.pic(t.chat)}
		if t.chat.Server == types.GroupServer {
			n["group"], n["name"] = true, first(c.GetName(), c.GetDisplayName(), a.chatName(t.chat))
		} else {
			n["firm"] = a.firm(t.chat, false)
			n["who"], n["name"] = t.chat.String(), a.name(t.chat, first(c.GetName(), c.GetDisplayName()))
			if t.chat == a.me() {
				n["name"] = "You"
			}
		}
		chats = append(chats, n)
	}
	a.sayList("chats", chats)
	for _, t := range talks {
		for _, m := range t.GetMessages() {
			a.tellOld(t.at, t.number, m.GetMessage())
		}
	}
	if !asked {
		return
	}
	found := answer{end: true}
	var where []types.JID
	for _, t := range talks {
		where = append(where, t.chat)
		found.end = len(t.GetMessages()) == 0 || t.EndOfHistoryTransferType != nil && (t.GetEndOfHistoryTransferType() == waHistorySync.Conversation_COMPLETE_AND_NO_MORE_MESSAGE_REMAIN_ON_PRIMARY ||
			t.GetEndOfHistoryTransferType() == waHistorySync.Conversation_COMPLETE_ON_DEMAND_SYNC_WITH_MORE_MSG_ON_PRIMARY_BUT_NO_ACCESS)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	c := a.asked[note.GetPeerDataRequestSessionID()]
	for _, chat := range where { // some phones do not say which question this answers
		if c == nil {
			c = a.asked[chat.String()]
		}
	}
	if c != nil {
		select {
		case c <- found:
		default:
		}
	}
}

func (a *account) tellOld(at, number types.JID, m *waWeb.WebMessageInfo) {
	v, err := a.cli.ParseWebMessage(at, m)
	if err != nil || v.Info.ID == "" {
		return
	}
	if v.Info.IsFromMe {
		v.Info.RecipientAlt = number
	} else if !v.Info.IsGroup {
		v.Info.SenderAlt = number
	}
	n, _ := a.envelope(&v.Info)
	if n == nil {
		return
	}
	n["old"] = true
	switch m.GetMessageStubType() {
	case waWeb.WebMessageInfo_REVOKE:
		n["text"], n["kind"] = "", "Deleted message"
	case waWeb.WebMessageInfo_CALL_MISSED_VOICE, waWeb.WebMessageInfo_CALL_MISSED_GROUP_VOICE:
		n["text"], n["kind"] = "", "Missed call"
	case waWeb.WebMessageInfo_CALL_MISSED_VIDEO, waWeb.WebMessageInfo_CALL_MISSED_GROUP_VIDEO:
		n["text"], n["kind"] = "", "Missed video call"
	default:
		if v.Message == nil || !a.fill(n, v) {
			return
		}
	}
	a.e.say(n)
	for _, r := range m.GetReactions() {
		who := a.me()
		if !r.GetKey().GetFromMe() {
			if who = at; at.Server == types.GroupServer {
				if who, err = types.ParseJID(r.GetKey().GetParticipant()); err != nil {
					continue
				}
			}
			who = a.home(who, types.EmptyJID)
		}
		if r.GetText() != "" {
			a.e.say(news{"on": "reaction", "old": true, "id": v.Info.ID, "chat": n["chat"], "who": who.String(), "from": a.name(who, ""), "mine": who == a.me(), "emoji": r.GetText()})
		}
	}
}

// older asks your phone for messages before a certain one. Only the phone has them, so it must be online.
func (a *account) older(o order) {
	n := news{"on": "history", "ref": o.Ref, "chat": o.Chat}
	chat, err := types.ParseJID(o.Chat)
	switch {
	case err != nil:
		n["error"], n["detail"] = "This chat is not known.", err.Error()
	case !a.cli.IsLoggedIn():
		n["error"] = plain(errOffline)
	case o.Before == nil || o.Before.ID == "":
		n["error"] = "WhatsApp can only go back from a message that is already here. Older ones come with the next new message, or when you link WhatsApp again."
	default:
		count := min(max(o.Count, 1), 50)
		err = errPhone
		for _, at := range slices.Compact(a.away(chat)) {
			var got answer
			if got, err = a.askPhone(at, chat, o.Before, count); err == nil {
				n["end"] = got.end
				break
			} else if !errors.Is(err, errPhone) {
				break
			}
		}
		if err != nil {
			n["error"], n["detail"] = plain(err), err.Error()
		}
	}
	a.e.say(n)
}

func (a *account) askPhone(at, chat types.JID, before *spot, count int) (answer, error) {
	id, c := a.cli.GenerateMessageID(), make(chan answer, 1)
	a.mu.Lock()
	a.asked[id], a.asked[chat.String()] = c, c
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		delete(a.asked, id)
		if a.asked[chat.String()] == c {
			delete(a.asked, chat.String())
		}
	}()
	ask := a.cli.BuildHistorySyncRequest(&types.MessageInfo{ID: before.ID, Timestamp: time.UnixMilli(before.Time), MessageSource: types.MessageSource{Chat: at, IsFromMe: before.Mine, IsGroup: at.Server == types.GroupServer}}, count)
	if _, err := a.cli.SendMessage(a.life, a.me(), ask, whatsmeow.SendRequestExtra{ID: id, Peer: true, Timeout: patient}); err != nil {
		return answer{}, err
	}
	select {
	case got := <-c:
		return got, nil
	case <-time.After(patient):
		return answer{}, errPhone
	case <-a.life.Done():
		return answer{}, errOffline
	}
}

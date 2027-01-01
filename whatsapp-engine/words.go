package main

import (
	"encoding/base64"
	"net/http"
	"strings"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const viewOnce = "This opens only once, on your phone."

// silent lists the parts of a message that are not worth a line in the chat.
var silent = map[protoreflect.Name]bool{
	"messageContextInfo": true, "senderKeyDistributionMessage": true, "fastRatchetKeySenderKeyDistributionMessage": true, "protocolMessage": true,
	"reactionMessage": true, "encReactionMessage": true, "pollUpdateMessage": true, "keepInChatMessage": true, "pinInChatMessage": true,
	"albumMessage": true, "messageHistoryBundle": true, "messageHistoryNotice": true, "encEventResponseMessage": true, "placeholderMessage": true,
	"secretEncryptedMessage": true, "stickerSyncRmrMessage": true, "groupStatusMessage": true, "groupStatusMessageV2": true, "groupRootKeyShare": true, "rootSecretDistributeMessage": true,
}

// words says what is in a message: the text, the word for something we have no picture of, or a file.
// A file still lacks its token: "key" holds the ticket for it.
func (a *account) words(m *waE2E.Message) (text, kind string, media news) {
	with := func(kind, more string) (string, string, news) {
		if more = a.mentions(strings.TrimSpace(more), extras(m)); more != "" {
			kind += ": " + more
		}
		return "", kind, nil
	}
	if part := m.GetAssociatedChildMessage().GetMessage(); part != nil { // one photo of an album
		m = part
	}
	if part := m.GetLottieStickerMessage().GetMessage(); part != nil {
		m = part
	}
	if part := m.GetDocumentWithCaptionMessage().GetMessage(); part != nil {
		m = part
	}
	things := func(caption string, thing news) (string, string, news) {
		return a.mentions(caption, extras(m)), "", thing
	}
	switch {
	case m.GetConversation() != "":
		return m.GetConversation(), "", nil
	case m.GetExtendedTextMessage().GetText() != "":
		return a.mentions(m.GetExtendedTextMessage().GetText(), extras(m)), "", nil
	case m.ImageMessage != nil:
		p := m.ImageMessage
		return things(p.GetCaption(), thing("photo", p, whatsmeow.MediaImage, p.GetMimetype(), p.GetFileLength(), p.GetJPEGThumbnail(), news{"w": p.GetWidth(), "h": p.GetHeight()}))
	case m.VideoMessage != nil, m.PtvMessage != nil: // the second one is a round video message
		p, what := m.VideoMessage, "video"
		if p == nil {
			p = m.PtvMessage
		} else if p.GetGifPlayback() {
			what = "gif"
		}
		return things(p.GetCaption(), thing(what, p, whatsmeow.MediaVideo, p.GetMimetype(), p.GetFileLength(), p.GetJPEGThumbnail(), news{"w": p.GetWidth(), "h": p.GetHeight(), "seconds": p.GetSeconds()}))
	case m.AudioMessage != nil:
		p, what := m.AudioMessage, "sound"
		if p.GetPTT() {
			what = "voice"
		}
		return things("", thing(what, p, whatsmeow.MediaAudio, p.GetMimetype(), p.GetFileLength(), nil, news{"seconds": p.GetSeconds(), "wave": p.GetWaveform()}))
	case m.StickerMessage != nil:
		p := m.StickerMessage
		if p.GetIsLottie() || p.GetMimetype() == "application/was" { // a drawing program, not a picture: nothing here can play it
			if p.GetPngThumbnail() == nil {
				return "", "Moving sticker. Look at your phone.", nil
			}
			return "", "", news{"type": "sticker", "thumb": thumb(p.GetPngThumbnail()), "w": p.GetWidth(), "h": p.GetHeight()}
		}
		return things("", thing("sticker", p, whatsmeow.MediaImage, first(p.GetMimetype(), "image/webp"), p.GetFileLength(), p.GetPngThumbnail(), news{"w": p.GetWidth(), "h": p.GetHeight()}))
	case m.DocumentMessage != nil:
		p := m.DocumentMessage
		return things(p.GetCaption(), thing("file", p, whatsmeow.MediaDocument, p.GetMimetype(), p.GetFileLength(), p.GetJPEGThumbnail(), news{"name": first(p.GetFileName(), p.GetTitle(), "File")}))
	case m.LocationMessage != nil:
		return with("Place", m.LocationMessage.GetName())
	case m.LiveLocationMessage != nil:
		return with("Live place", m.LiveLocationMessage.GetCaption())
	case m.ContactMessage != nil:
		return with("Contact", m.ContactMessage.GetDisplayName())
	case m.ContactsArrayMessage != nil:
		return with("Contacts", m.ContactsArrayMessage.GetDisplayName())
	case m.EventMessage != nil:
		return with("Event", m.EventMessage.GetName())
	case m.GroupInviteMessage != nil:
		return with("Group invite", m.GroupInviteMessage.GetGroupName())
	case m.CallLogMesssage != nil:
		kind = "Call"
		if m.CallLogMesssage.GetIsVideo() {
			kind = "Video call"
		}
		if m.CallLogMesssage.GetCallOutcome() == waE2E.CallLogMessage_MISSED {
			kind = "Missed " + strings.ToLower(kind)
		}
		return "", kind, nil
	}
	for _, poll := range []*waE2E.PollCreationMessage{m.PollCreationMessage, m.PollCreationMessageV2, m.PollCreationMessageV3, m.PollCreationMessageV5, m.PollCreationMessageV6} {
		if poll != nil {
			return with("Poll", poll.GetName())
		}
	}
	m.ProtoReflect().Range(func(part protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		if !silent[part.Name()] {
			kind = "SOLCRUX cannot show this yet. Look at your phone."
		}
		return true
	})
	return "", kind, nil
}

func thing(what string, p whatsmeow.DownloadableMessage, class whatsmeow.MediaType, mime string, size uint64, small []byte, more news) news {
	n := news{"type": what, "mime": mime, "size": size}
	for k, v := range more {
		if v != uint32(0) {
			n[k] = v
		}
	}
	if small != nil {
		if t := thumb(small); t != "" {
			n["thumb"] = t
		}
	}
	if p.GetDirectPath() != "" {
		n["key"] = &ticket{Class: class, Path: p.GetDirectPath(), Key: p.GetMediaKey(), Sum: p.GetFileSHA256(), Lock: p.GetFileEncSHA256(), Mime: mime}
	}
	return n
}

func thumb(b []byte) string {
	kind := http.DetectContentType(b)
	if len(b) > 30_000 || !strings.HasPrefix(kind, "image/") {
		return ""
	}
	return "data:" + kind + ";base64," + base64.StdEncoding.EncodeToString(b)
}

// short is a message in a few words, for the line above an answer.
func (a *account) short(m *waE2E.Message) string {
	text, kind, media := a.words((&events.Message{RawMessage: m}).UnwrapRaw().Message)
	if text == "" && kind == "" && media != nil {
		kind = map[string]string{"photo": "Photo", "video": "Video", "gif": "GIF", "sticker": "Sticker", "voice": "Voice message", "sound": "Sound"}[media["type"].(string)]
		if name, ok := media["name"].(string); ok {
			kind = name
		}
	}
	return first(text, kind)
}

// extras finds the side notes of a message (who is mentioned, when it disappears), whatever kind it is.
func extras(m *waE2E.Message) (found *waE2E.ContextInfo) {
	m.ProtoReflect().Range(func(part protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if part.Message() == nil || part.IsList() || part.IsMap() {
			return true
		}
		if at := part.Message().Fields().ByName("contextInfo"); at != nil && v.Message().Has(at) {
			found, _ = v.Message().Get(at).Message().Interface().(*waE2E.ContextInfo)
		}
		return found == nil
	})
	return found
}

// mentions turns "@4915112345" into "@Mali".
func (a *account) mentions(text string, c *waE2E.ContextInfo) string {
	for _, who := range c.GetMentionedJID() {
		if jid, err := types.ParseJID(who); err == nil && jid.User != "" {
			text = strings.ReplaceAll(text, "@"+jid.User, "@"+a.name(a.home(jid, types.EmptyJID), ""))
		}
	}
	return text
}

func first(all ...string) string {
	for _, s := range all {
		if s != "" {
			return s
		}
	}
	return ""
}

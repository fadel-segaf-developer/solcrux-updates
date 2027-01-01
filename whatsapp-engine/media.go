package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

var (
	errGone      = errors.New("the file is gone")
	errNoPicture = errors.New("no profile picture")
	errBadToken  = errors.New("this is not one of our tokens")
)

// ticket is all it takes to fetch a file later: where it lies, the key that opens it, and which message it came in,
// because the phone can be asked to put it up again. The app keeps it as a token.
type ticket struct {
	Class whatsmeow.MediaType `json:"c"`
	Path  string              `json:"p"`
	Key   []byte              `json:"k"`
	Sum   []byte              `json:"s"`
	Lock  []byte              `json:"l"` // the sum of the locked file
	Mime  string              `json:"m"`
	Chat  string              `json:"t"`
	From  string              `json:"f"`
	ID    string              `json:"i"`
	Mine  bool                `json:"y,omitempty"`
}

func (t *ticket) String() string { return "m:" + base64.RawURLEncoding.EncodeToString(pack(t)) }

func parseTicket(token string) (*ticket, error) {
	b, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(token, "m:"))
	t := new(ticket)
	if err != nil || json.Unmarshal(b, t) != nil || t.Path == "" {
		return nil, errBadToken
	}
	return t, nil
}

// missing: WhatsApp keeps files for some weeks, and then only the phone has them.
func missing(err error) bool {
	return errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith403) || errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith404) || errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith410)
}

func (a *account) fetch(o order) {
	select {
	case a.hands <- struct{}{}:
		defer func() { <-a.hands }()
	case <-a.life.Done():
	}
	ctx, cancel := context.WithTimeout(a.life, 3*time.Hour) // two gigabytes take their time
	defer cancel()
	var path, mime string
	err := errOffline
	if who, is := strings.CutPrefix(o.Token, "p:"); !a.cli.IsLoggedIn() {
	} else if is {
		path, mime, err = a.fetchPic(ctx, who)
	} else {
		path, mime, err = a.fetchFile(ctx, o.Token)
	}
	if err != nil {
		n := news{"on": "file", "ref": o.Ref, "error": plain(err), "detail": err.Error()}
		if errors.Is(err, errNoPicture) || errors.Is(err, errGone) || errors.Is(err, whatsmeow.ErrMediaNotAvailableOnPhone) {
			n["gone"] = true // no use trying again
		}
		a.e.say(n)
		return
	}
	a.e.say(news{"on": "file", "ref": o.Ref, "path": path, "mime": mime})
}

func (a *account) fetchPic(ctx context.Context, who string) (string, string, error) {
	who, _, _ = strings.Cut(who, "#")
	jid, err := types.ParseJID(who)
	if err != nil {
		return "", "", errBadToken
	}
	pic, err := a.cli.GetProfilePictureInfo(ctx, jid, nil)
	time.Sleep(100 * time.Millisecond) // a long list of friends asks for many at once
	if errors.Is(err, whatsmeow.ErrProfilePictureNotSet) || errors.Is(err, whatsmeow.ErrProfilePictureUnauthorized) || err == nil && pic == nil {
		return "", "", errNoPicture
	} else if err != nil {
		return "", "", err
	}
	b, err := a.cli.DownloadMediaWithOnlyPath(ctx, pic.DirectPath)
	if err != nil {
		return "", "", err
	}
	f, err := a.newFile()
	if err != nil {
		return "", "", err
	}
	_, err = f.Write(b)
	return f.Name(), "image/jpeg", errors.Join(err, f.Close())
}

func (a *account) newFile() (*os.File, error) {
	if err := os.MkdirAll(a.e.drop, 0o700); err != nil {
		return nil, err
	}
	return os.CreateTemp(a.e.drop, "whatsapp-*")
}

func (a *account) fetchFile(ctx context.Context, token string) (string, string, error) {
	t, err := parseTicket(token)
	if err != nil {
		return "", "", err
	}
	path, err := a.download(ctx, t)
	if missing(err) {
		if t.Path, err = a.upAgain(ctx, t); err == nil {
			path, err = a.download(ctx, t)
		}
	}
	return path, t.Mime, err
}

func (a *account) download(ctx context.Context, t *ticket) (string, error) {
	f, err := a.newFile()
	if err != nil {
		return "", err
	}
	err = a.cli.DownloadMediaWithPathToFile(ctx, t.Path, t.Lock, t.Sum, t.Key, t.Class, "", false, f)
	if err = errors.Join(err, f.Close()); err != nil {
		_ = os.Remove(f.Name())
		return "", err
	}
	return f.Name(), nil
}

// upAgain asks the phone to put a file back on WhatsApp's servers and gives its new place.
func (a *account) upAgain(ctx context.Context, t *ticket) (string, error) {
	chat, err := types.ParseJID(t.Chat)
	if err != nil {
		return "", err
	}
	from, _ := types.ParseJID(t.From)
	c := make(chan *events.MediaRetry, 1)
	a.mu.Lock()
	a.redo[t.ID] = c
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		delete(a.redo, t.ID)
		a.mu.Unlock()
	}()
	info := &types.MessageInfo{ID: t.ID, MessageSource: types.MessageSource{Chat: chat, Sender: from, IsFromMe: t.Mine, IsGroup: chat.Server == types.GroupServer}}
	if err = a.cli.SendMediaRetryReceipt(ctx, info, t.Key); err != nil {
		return "", err
	}
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-time.After(patient):
		return "", errPhone
	case v := <-c:
		got, err := whatsmeow.DecryptMediaRetryNotification(v, t.Key)
		if err != nil {
			return "", err
		}
		if got.GetResult() != waMmsRetry.MediaRetryNotification_SUCCESS || got.GetDirectPath() == "" {
			return "", errGone
		}
		return got.GetDirectPath(), nil
	}
}

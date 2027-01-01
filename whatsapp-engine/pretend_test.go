package main

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"go.mau.fi/libsignal/ecc"
	"go.mau.fi/libsignal/keys/identity"
	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/util/optional"
	"go.mau.fi/whatsmeow"
	wa "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/proto/waCert"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/proto/waWa6"
	"go.mau.fi/whatsmeow/socket"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"
	"golang.org/x/crypto/curve25519"
	"google.golang.org/protobuf/proto"
)

// A pretend WhatsApp: the same encryption as the real one, for one account ("me"),
// its phone, and a friend.

var root = keys.NewKeyPair()

type person struct {
	pn, lid types.JID
	cli     *whatsmeow.Client // used only to lock and open messages
}

type server struct {
	t      *testing.T
	http   *httptest.Server
	me     types.JID // this PC, as WhatsApp numbers it
	meLID  types.JID
	friend *person
	phone  *person

	mu       sync.Mutex
	line     *line
	bundle   *prekey.Bundle // the keys this PC handed in, so friends can write to it
	linked   bool
	refs     int
	greet    func(*line) bool // answers a login in place of "success"
	hold     bool             // do not hang up after linking
	refuse   bool             // say no to messages
	calls    int
	removed  bool
	got      chan *wa.Node // messages this PC sent
	notes    chan *wa.Node // receipts of the kind a test cares about
	files    map[string][]byte
	gone     []string                          // files this PC took away
	asked    func(id string, m *waE2E.Message) // the phone is asked something
	groups   []wa.Node
	noGroups int  // how often it refuses to list them
	slow     bool // do not answer messages
}

type line struct {
	ws      *websocket.Conn
	mu      sync.Mutex
	in, out cipher.AEAD
	nIn     uint32
	nOut    uint32
}

func newServer(t *testing.T) *server {
	s := &server{t: t, refs: 6, got: make(chan *wa.Node, 20), notes: make(chan *wa.Node, 20), files: map[string][]byte{}}
	s.me, s.meLID = jid("66000000001:5@s.whatsapp.net"), jid("900111:5@lid")
	s.phone = newPerson(t, "66000000001@s.whatsapp.net", "900111@lid")
	s.friend = newPerson(t, "66000000002@s.whatsapp.net", "900222@lid")
	s.groups = []wa.Node{family(s, "Family")}
	s.http = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(func() { s.drop(); s.http.Close() })
	return s
}

func jid(s string) types.JID {
	j, err := types.ParseJID(s)
	if err != nil {
		panic(err)
	}
	return j
}

func newPerson(t *testing.T, pn, lid string) *person {
	all, err := safe(t.TempDir()).open(context.Background())
	must(t, err)
	t.Cleanup(func() { _ = all.Close() })
	p := &person{pn: jid(pn), lid: jid(lid)}
	d := all.NewDevice()
	d.ID, d.LID, d.Account = &p.pn, p.lid, &waAdv.ADVSignedDeviceIdentity{Details: []byte{1}, AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)}
	must(t, d.Save(context.Background()))
	p.cli = whatsmeow.NewClient(d, nil)
	return p
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// lead makes a client call this server while it thinks it calls WhatsApp.
func (s *server) lead(c *whatsmeow.Client) {
	at := s.http.Listener.Addr().String()
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "tcp", at)
	}
	h := &http.Client{Transport: &http.Transport{DialContext: dial, DialTLSContext: dial}}
	c.SetWebsocketHTTPClient(h)
	c.SetPreLoginHTTPClient(h)
	c.SetMediaHTTPClient(h)
}

/* ---------- The handshake (Noise XX), from the server's side ---------- */

type noise struct {
	hash, salt []byte
	key        cipher.AEAD
	n          uint32
}

func gcm(key []byte) cipher.AEAD {
	b, _ := aes.NewCipher(key)
	g, _ := cipher.NewGCM(b)
	return g
}
func iv(n uint32) []byte { return binary.BigEndian.AppendUint32(make([]byte, 8), n) }
func (n *noise) auth(b []byte) {
	h := sha256.Sum256(append(append([]byte(nil), n.hash...), b...))
	n.hash = h[:]
}
func (n *noise) split(secret []byte) ([]byte, []byte) {
	b, _ := hkdf.Key(sha256.New, secret, n.salt, "", 64)
	return b[:32], b[32:]
}
func (n *noise) mix(priv, pub []byte) {
	secret, _ := curve25519.X25519(priv, pub)
	salt, key := n.split(secret)
	n.salt, n.key, n.n = salt, gcm(key), 0
}
func (n *noise) seal(b []byte) []byte {
	b = n.key.Seal(nil, iv(n.n), b, n.hash)
	n.n++
	n.auth(b)
	return b
}
func (n *noise) open(b []byte) []byte {
	open, err := n.key.Open(nil, iv(n.n), b, n.hash)
	if err != nil {
		panic(err)
	}
	n.n++
	n.auth(b)
	return open
}

func certificate(static *keys.KeyPair) []byte {
	middle := keys.NewKeyPair()
	make1 := func(by *keys.KeyPair, issuer, serial uint32, key []byte) *waCert.CertChain_NoiseCertificate {
		d, _ := proto.Marshal(&waCert.CertChain_NoiseCertificate_Details{Serial: &serial, IssuerSerial: &issuer, Key: key,
			NotBefore: proto.Uint64(uint64(time.Now().Add(-time.Hour).Unix())), NotAfter: proto.Uint64(uint64(time.Now().Add(time.Hour).Unix()))})
		sig := ecc.CalculateSignature(ecc.NewDjbECPrivateKey(*by.Priv), d)
		return &waCert.CertChain_NoiseCertificate{Details: d, Signature: sig[:]}
	}
	b, _ := proto.Marshal(&waCert.CertChain{Intermediate: make1(root, 0, 1, middle.Pub[:]), Leaf: make1(middle, 1, 2, static.Pub[:])})
	return b
}

func (s *server) serve(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Upgrade") == "" {
		s.shelf(w, r)
		return
	}
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	defer ws.CloseNow()
	ws.SetReadLimit(1 << 24)
	defer func() {
		if bad := recover(); bad != nil {
			s.t.Errorf("pretend WhatsApp: %v", bad)
		}
	}()
	ctx := context.Background()
	_, first, err := ws.Read(ctx)
	if err != nil {
		return
	}
	n := &noise{hash: []byte(socket.NoiseStartPattern)}
	n.salt, n.key = n.hash, gcm(n.hash)
	n.auth(first[:4])
	var hello, finish waWa6.HandshakeMessage
	check(proto.Unmarshal(first[7:], &hello))
	his := hello.GetClientHello().GetEphemeral()
	n.auth(his)
	eph, static := keys.NewKeyPair(), keys.NewKeyPair()
	n.auth(eph.Pub[:])
	n.mix(eph.Priv[:], his)
	lockedStatic := n.seal(static.Pub[:])
	n.mix(static.Priv[:], his)
	answer, _ := proto.Marshal(&waWa6.HandshakeMessage{ServerHello: &waWa6.HandshakeMessage_ServerHello{Ephemeral: eph.Pub[:], Static: lockedStatic, Payload: n.seal(certificate(static))}})
	check(ws.Write(ctx, websocket.MessageBinary, frame(answer)))
	_, second, err := ws.Read(ctx)
	if err != nil {
		return
	}
	check(proto.Unmarshal(second[3:], &finish))
	n.mix(eph.Priv[:], n.open(finish.GetClientFinish().GetStatic()))
	var who waWa6.ClientPayload
	check(proto.Unmarshal(n.open(finish.GetClientFinish().GetPayload()), &who))
	in, out := n.split(nil)
	l := &line{ws: ws, in: gcm(in), out: gcm(out)}

	s.mu.Lock()
	s.line = l
	s.calls++
	linked, greet, refs := s.linked, s.greet, s.refs
	s.mu.Unlock()
	switch {
	case who.GetDevicePairingData() != nil:
		var all []wa.Node
		for i := range refs {
			all = append(all, wa.Node{Tag: "ref", Content: []byte(fmt.Sprintf("2@ref%d", i))})
		}
		l.send(wa.Node{Tag: "iq", Attrs: wa.Attrs{"from": types.ServerJID, "type": "set", "id": "pair1"}, Content: []wa.Node{{Tag: "pair-device", Content: all}}})
	case greet != nil && greet(l):
	case !linked:
		l.send(wa.Node{Tag: "failure", Attrs: wa.Attrs{"reason": "401"}})
	default:
		l.send(wa.Node{Tag: "success", Attrs: wa.Attrs{"t": fmt.Sprint(time.Now().Unix()), "lid": s.meLID}})
	}
	for {
		_, b, err := ws.Read(ctx)
		if err != nil {
			return
		}
		open, err := l.in.Open(nil, iv(l.nIn), b[3:], nil)
		check(err)
		l.nIn++
		open, err = wa.Unpack(open)
		check(err)
		node, err := wa.Unmarshal(open)
		check(err)
		s.hear(l, node)
	}
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}
func frame(b []byte) []byte {
	return append([]byte{byte(len(b) >> 16), byte(len(b) >> 8), byte(len(b))}, b...)
}

func (l *line) send(n wa.Node) {
	b, err := wa.Marshal(n)
	check(err)
	l.mu.Lock()
	defer l.mu.Unlock()
	b = l.out.Seal(nil, iv(l.nOut), b, nil)
	l.nOut++
	_ = l.ws.Write(context.Background(), websocket.MessageBinary, frame(b))
}

var calledBack = make(chan string, 10) // what we answered to calls

func (s *server) drop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.line != nil {
		_ = s.line.ws.CloseNow()
	}
}

/* ---------- What the server does with what it hears ---------- */

func (s *server) hear(l *line, n *wa.Node) {
	if n.Tag == "call" {
		calledBack <- n.GetChildren()[0].Tag + " " + n.GetChildren()[0].AttrGetter().String("call-id")
		return
	}
	id := n.Attrs["id"]
	result := func(content ...wa.Node) {
		l.send(wa.Node{Tag: "iq", Attrs: wa.Attrs{"from": types.ServerJID, "type": "result", "id": id}, Content: content})
	}
	switch n.Tag {
	case "receipt":
		if kind := n.Attrs["type"]; kind == "read" || kind == "hist_sync" || kind == "server-error" {
			s.notes <- n
		}
	case "presence":
		if n.Attrs["type"] == "available" {
			s.t.Error("told WhatsApp you are here, so the phone stays silent")
		}
	case "message":
		s.mu.Lock()
		refuse, slow, asked := s.refuse, s.slow, s.asked
		s.mu.Unlock()
		if slow {
			s.got <- n
			return
		}
		if n.Attrs["category"] == "peer" {
			l.send(wa.Node{Tag: "ack", Attrs: wa.Attrs{"class": "message", "id": id, "from": n.Attrs["to"], "t": fmt.Sprint(time.Now().Unix())}})
			if m := s.unlock(s.phone, n.GetChildByTag("enc")); asked != nil && m.GetProtocolMessage().GetPeerDataOperationRequestMessage() != nil {
				asked(id.(string), m)
			}
			return
		}
		a := wa.Attrs{"class": "message", "id": id, "from": n.Attrs["to"], "t": fmt.Sprint(time.Now().Unix())}
		if refuse {
			a["error"] = "479"
		} else {
			s.got <- n
		}
		l.send(wa.Node{Tag: "ack", Attrs: a})
	case "iq":
		kid := wa.Node{}
		if kids := n.GetChildren(); len(kids) > 0 {
			kid = kids[0]
		}
		switch {
		case n.Attrs["type"] == "result":
			if kid.Tag == "pair-device-sign" {
				s.mu.Lock()
				s.linked = true
				hold := s.hold
				s.mu.Unlock()
				if !hold {
					l.send(wa.Node{Tag: "stream:error", Attrs: wa.Attrs{"code": "515"}})
				}
			}
		case kid.Tag == "count":
			result(wa.Node{Tag: "count", Attrs: wa.Attrs{"value": "0"}})
		case n.Attrs["xmlns"] == "encrypt" && n.Attrs["type"] == "set":
			s.keep(n)
			result()
		case n.Attrs["xmlns"] == "encrypt":
			var all []wa.Node
			for _, u := range kid.GetChildren() {
				if p := s.person(u.Attrs["jid"].(types.JID)); p != nil {
					all = append(all, p.keys(u.Attrs["jid"].(types.JID)))
				}
			}
			result(wa.Node{Tag: "list", Content: all})
		case n.Attrs["xmlns"] == "usync":
			var all []wa.Node
			list := kid.GetChildByTag("list")
			number := len(kid.GetChildByTag("query", "contact").Attrs) > 0 // is somebody with this number here?
			for _, u := range list.GetChildren() {
				j, _ := u.Attrs["jid"].(types.JID)
				if b, is := u.GetChildByTag("contact").Content.([]byte); is {
					number, _, _ := strings.Cut(string(b), "@")
					j = types.NewJID(strings.TrimPrefix(number, "+"), types.DefaultUserServer)
					if number == j.User {
						j.User = "" // the real one wants the plus
					}
				}
				if p := s.person(j); number && p != nil {
					all = append(all, wa.Node{Tag: "user", Attrs: wa.Attrs{"jid": p.lid, "pn_jid": p.pn}, Content: []wa.Node{{Tag: "contact", Attrs: wa.Attrs{"type": "in"}}}})
				} else if number {
					all = append(all, wa.Node{Tag: "user", Attrs: wa.Attrs{"jid": j}, Content: []wa.Node{{Tag: "contact", Attrs: wa.Attrs{"type": "out"}}}})
				} else if p != nil {
					all = append(all, wa.Node{Tag: "user", Attrs: wa.Attrs{"jid": j}, Content: []wa.Node{{Tag: "devices", Content: []wa.Node{{Tag: "device-list", Content: []wa.Node{{Tag: "device", Attrs: wa.Attrs{"id": "0"}}}}}}}})
				}
			}
			result(wa.Node{Tag: "usync", Content: []wa.Node{{Tag: "list", Content: all}}})
		case n.Attrs["xmlns"] == "w:g2" && kid.Tag == "participating":
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.noGroups > 0 {
				s.noGroups--
				l.send(wa.Node{Tag: "iq", Attrs: wa.Attrs{"from": types.ServerJID, "type": "error", "id": id}, Content: []wa.Node{{Tag: "error", Attrs: wa.Attrs{"code": "429", "text": "rate-overlimit"}}}})
				return
			}
			result(wa.Node{Tag: "groups", Content: s.groups})
		case n.Attrs["xmlns"] == "w:g2":
			s.mu.Lock()
			defer s.mu.Unlock()
			result(s.groups[0])
		case n.Attrs["xmlns"] == "blocklist":
			result(wa.Node{Tag: "list", Attrs: wa.Attrs{"dhash": "1", "addressing_mode": "lid"}, Content: []wa.Node{{Tag: "item", Attrs: wa.Attrs{"jid": jid("900333@lid"), "pn_jid": jid("66000000003@s.whatsapp.net"), "active": "true"}}}})
		case n.Attrs["xmlns"] == "w:m":
			result(wa.Node{Tag: "media_conn", Attrs: wa.Attrs{"auth": "a", "ttl": "300", "auth_ttl": "300", "max_buckets": "12"}, Content: []wa.Node{{Tag: "host", Attrs: wa.Attrs{"hostname": "mmg.whatsapp.net"}}}})
		case n.Attrs["xmlns"] == "w:profile:picture":
			if who, _ := n.Attrs["target"].(types.JID); s.person(who) == nil {
				l.send(wa.Node{Tag: "iq", Attrs: wa.Attrs{"from": types.ServerJID, "type": "error", "id": id}, Content: []wa.Node{{Tag: "error", Attrs: wa.Attrs{"code": "404", "text": "item-not-found"}}}})
				return
			}
			result(wa.Node{Tag: "picture", Attrs: wa.Attrs{"id": "77", "type": "image", "url": "https://pps.whatsapp.net/face?x=1", "direct_path": "/face?x=1"}})
		case kid.Tag == "remove-companion-device":
			s.mu.Lock()
			s.removed, s.linked = true, false
			s.mu.Unlock()
			result()
		default:
			result()
		}
	}
}

func (s *server) person(j types.JID) *person {
	for _, p := range []*person{s.friend, s.phone} {
		if j.User == p.lid.User || j.User == p.pn.User {
			return p
		}
	}
	return nil
}

func keyNode(tag string, k *keys.PreKey) wa.Node {
	n := []wa.Node{{Tag: "id", Content: binary.BigEndian.AppendUint32(nil, k.KeyID)[1:]}, {Tag: "value", Content: k.Pub[:]}}
	if k.Signature != nil {
		n = append(n, wa.Node{Tag: "signature", Content: k.Signature[:]})
	}
	return wa.Node{Tag: tag, Content: n}
}

func (p *person) keys(as types.JID) wa.Node {
	d := p.cli.Store
	one, err := d.PreKeys.GenOnePreKey(context.Background())
	check(err)
	return wa.Node{Tag: "user", Attrs: wa.Attrs{"jid": as}, Content: []wa.Node{{Tag: "registration", Content: binary.BigEndian.AppendUint32(nil, d.RegistrationID)},
		{Tag: "identity", Content: d.IdentityKey.Pub[:]}, keyNode("key", one), keyNode("skey", d.SignedPreKey)}}
}

func (s *server) keep(n *wa.Node) {
	part := func(n wa.Node, tag string) []byte { b, _ := n.GetChildByTag(tag).Content.([]byte); return b }
	list, signed := n.GetChildByTag("list"), n.GetChildByTag("skey")
	one := list.GetChildren()[0]
	num := func(b []byte) uint32 { return binary.BigEndian.Uint32(append([]byte{0}, b...)) }
	pub := func(b []byte) ecc.ECPublicKeyable { return ecc.NewDjbECPublicKey([32]byte(b)) }
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bundle = prekey.NewBundle(binary.BigEndian.Uint32(part(*n, "registration")), uint32(s.me.Device), optional.NewOptionalUint32(num(part(one, "id"))), num(part(signed, "id")),
		pub(part(one, "value")), pub(part(signed, "value")), [64]byte(part(signed, "signature")), identity.NewKey(pub(part(*n, "identity"))))
}

/* ---------- What people do ---------- */

// scan is the phone reading the QR code and agreeing.
func (s *server) scan(text string) {
	_, code, _ := strings.Cut(text, "#")
	part := strings.Split(code, ",")
	id, err := base64.StdEncoding.DecodeString(part[2])
	check(err)
	secret, err := base64.StdEncoding.DecodeString(part[3])
	check(err)
	details, _ := proto.Marshal(&waAdv.ADVDeviceIdentity{RawID: proto.Uint32(1), Timestamp: proto.Uint64(1), KeyIndex: proto.Uint32(1)})
	account := s.phone.cli.Store.IdentityKey
	sig := ecc.CalculateSignature(ecc.NewDjbECPrivateKey(*account.Priv), append(append(append([]byte(nil), whatsmeow.AdvAccountSignaturePrefix...), details...), id...))
	signed, _ := proto.Marshal(&waAdv.ADVSignedDeviceIdentity{Details: details, AccountSignatureKey: account.Pub[:], AccountSignature: sig[:]})
	h := hmac.New(sha256.New, secret)
	h.Write(signed)
	box, _ := proto.Marshal(&waAdv.ADVSignedDeviceIdentityHMAC{Details: signed, HMAC: h.Sum(nil)})
	s.now().send(wa.Node{Tag: "iq", Attrs: wa.Attrs{"from": types.ServerJID, "type": "set", "id": "pair2", "t": fmt.Sprint(time.Now().Unix())}, Content: []wa.Node{{Tag: "pair-success", Content: []wa.Node{
		{Tag: "device-identity", Content: box}, {Tag: "device", Attrs: wa.Attrs{"jid": s.me, "lid": s.meLID}}, {Tag: "platform", Attrs: wa.Attrs{"name": "android"}}}}}})
}

func (s *server) now() *line {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.line
}

// write locks a message for this PC and delivers it.
func (s *server) write(p *person, id string, m *waE2E.Message, more wa.Attrs) {
	s.t.Helper()
	s.mu.Lock()
	bundle := s.bundle
	s.mu.Unlock()
	if known, _ := p.cli.Store.ContainsSession(context.Background(), s.meLID.SignalAddress()); known {
		bundle = nil
	}
	b, _ := proto.Marshal(m)
	enc, _, err := p.cli.DangerousInternals().EncryptMessageForDevice(context.Background(), b, s.meLID, bundle, nil, nil)
	must(s.t, err)
	a := wa.Attrs{"id": id, "from": p.lid, "sender_pn": p.pn, "type": "text", "t": fmt.Sprint(time.Now().Unix()), "notify": "Mali"}
	for k, v := range more {
		a[k] = v
	}
	s.now().send(wa.Node{Tag: "message", Attrs: a, Content: []wa.Node{*enc}})
}

// read opens the copy of a sent message that was locked for p.
func (s *server) read(p *person, n *wa.Node) *waE2E.Message {
	s.t.Helper()
	all := n.GetChildByTag("participants")
	for _, to := range all.GetChildren() {
		if to.Attrs["jid"].(types.JID).User != p.lid.User {
			continue
		}
		enc := to.GetChildByTag("enc")
		return s.unlock(p, enc)
	}
	s.t.Fatalf("no copy for %s", p.pn)
	return nil
}

func (s *server) unlock(p *person, enc wa.Node) *waE2E.Message {
	b, _, err := p.cli.DangerousInternals().DecryptDM(context.Background(), &enc, s.meLID, enc.Attrs["type"] == "pkmsg", time.Now())
	m := new(waE2E.Message)
	if err == nil {
		err = proto.Unmarshal(b, m)
	}
	if err != nil {
		s.t.Errorf("cannot open a sent message: %v", err)
	}
	return m
}

func family(s *server, name string, more ...wa.Node) wa.Node {
	return wa.Node{Tag: "group", Attrs: wa.Attrs{"id": "120363000000000001", "subject": name, "creation": "1700000000", "creator": s.friend.lid, "s_t": "1700000000", "s_o": s.friend.lid, "addressing_mode": "lid"}, Content: append([]wa.Node{
		{Tag: "participant", Attrs: wa.Attrs{"jid": s.friend.lid, "phone_number": s.friend.pn, "type": "admin"}}, {Tag: "participant", Attrs: wa.Attrs{"jid": s.meLID.ToNonAD(), "phone_number": s.me.ToNonAD()}}}, more...)}
}

/* ---------- Files ---------- */

// shelf keeps files, like WhatsApp's media servers.
func (s *server) shelf(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch r.Method {
	case http.MethodPost:
		b, _ := io.ReadAll(r.Body)
		path := fmt.Sprintf("/up%d", len(s.files))
		s.files[path] = b
		fmt.Fprintf(w, `{"url":"https://mmg.whatsapp.net%s?x=1","direct_path":"%s?x=1"}`, path, path)
	case http.MethodDelete:
		s.gone = append(s.gone, r.URL.Path)
	default:
		b, ok := s.files[r.URL.Path]
		if !ok {
			w.WriteHeader(http.StatusGone)
			return
		}
		_, _ = w.Write(b)
	}
}

// put locks a file the way phones do and lays it on the shelf, if there is a name for it.
func (s *server) put(name string, class whatsmeow.MediaType, b []byte) *ticket {
	key := []byte(strings.Repeat("k", 32))
	all, _ := hkdf.Key(sha256.New, key, nil, string(class), 112)
	fill := 16 - len(b)%16
	box := append(append([]byte(nil), b...), bytes.Repeat([]byte{byte(fill)}, fill)...)
	c, _ := aes.NewCipher(all[16:48])
	cipher.NewCBCEncrypter(c, all[:16]).CryptBlocks(box, box)
	h := hmac.New(sha256.New, all[48:80])
	h.Write(all[:16])
	h.Write(box)
	box = append(box, h.Sum(nil)[:10]...)
	sum, lock := sha256.Sum256(b), sha256.Sum256(box)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.files["/"+name] = box
	return &ticket{Class: class, Path: "/" + name + "?x=1", Key: key, Sum: sum[:], Lock: lock[:]}
}

// past is the phone handing over old chats.
func (s *server) past(id, name, answers string, h *waHistorySync.HistorySync) {
	s.t.Helper()
	b, err := proto.Marshal(h)
	must(s.t, err)
	var small bytes.Buffer
	z := zlib.NewWriter(&small)
	_, _ = z.Write(b)
	must(s.t, z.Close())
	f := s.put(name, whatsmeow.MediaHistory, small.Bytes())
	n := &waE2E.HistorySyncNotification{SyncType: waE2E.HistorySyncType(h.GetSyncType()).Enum(), DirectPath: &f.Path, MediaKey: f.Key, FileSHA256: f.Sum, FileEncSHA256: f.Lock, FileLength: proto.Uint64(uint64(small.Len()))}
	if answers != "" {
		n.PeerDataRequestSessionID = &answers
	}
	s.write(s.phone, id, &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_HISTORY_SYNC_NOTIFICATION.Enum(), HistorySyncNotification: n}}, wa.Attrs{"sender_pn": nil, "category": "peer", "notify": nil})
}

// upAgain is the phone's answer when a file has to go up again.
func (s *server) upAgain(ask *wa.Node, key []byte, answer *waMmsRetry.MediaRetryNotification) {
	id := ask.Attrs["id"].(string)
	b, _ := proto.Marshal(answer)
	lock, _ := hkdf.Key(sha256.New, key, nil, "WhatsApp Media Retry Notification", 32)
	nonce := make([]byte, 12)
	s.now().send(wa.Node{Tag: "notification", Attrs: wa.Attrs{"from": s.me.ToNonAD(), "type": "mediaretry", "id": id, "t": fmt.Sprint(time.Now().Unix())}, Content: []wa.Node{
		{Tag: "encrypt", Content: []wa.Node{{Tag: "enc_p", Content: gcm(lock).Seal(nil, nonce, b, []byte(id))}, {Tag: "enc_iv", Content: nonce}}}, {Tag: "rmr", Attrs: wa.Attrs{"jid": s.friend.lid, "from_me": "false"}}}})
}

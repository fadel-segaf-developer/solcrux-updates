// SOLCRUX's engine for Messenger and Instagram. It has no window: the app starts it, sends it
// orders as JSON lines and gets news back as JSON lines. It stops when the app goes away.
//
// The hard part, speaking with Meta's servers, is done by mautrix-meta (AGPL-3.0). So this
// program is AGPL-3.0 too, and a program of its own beside SOLCRUX.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"io"
	"log"
	"os"
	"sync"

	"github.com/rs/zerolog"
)

type order struct {
	Do     string            `json:"do"`    // login, cancel, again, unlink, send, edit, delete, react, read, check, history, fetch
	Login  map[string]string `json:"login"` // login: what the login page left in its own window. Never in news, never in a log
	Chat   string            `json:"chat"`
	Text   string            `json:"text"`
	Emoji  string            `json:"emoji"` // react: empty takes it back
	Was    string            `json:"was"`   // react: the one from before
	Token  string            `json:"token"` // fetch
	Wake   bool              `json:"wake"`  // check: the PC slept, so the line may be dead
	Ref    string            `json:"ref"`   // the app's own name for this order, given back in the answer
	Before *spot             `json:"before"`
	Reply  *spot             `json:"reply"` // send: the message it answers
	spot                     // edit, delete, react, read: this one
}

// spot is one message in a chat.
type spot struct {
	ID   string `json:"id"`
	Time int64  `json:"time"`
	Who  string `json:"who"`
	Mine bool   `json:"mine"`
}

type news map[string]any

func main() {
	net := flag.String("net", "", "messenger or instagram")
	dir := flag.String("data", "", "the folder where the locked session lives")
	drop := flag.String("drop", "", "the folder for files on their way to or from the app")
	flag.Parse()
	if *dir == "" || nets[*net].name == "" {
		log.Fatal("start me with -net messenger|instagram -data <folder>")
	}
	log.SetOutput(io.Discard) // a library may log details that belong to the account
	zerolog.SetGlobalLevel(zerolog.Disabled)

	var mu sync.Mutex
	out := json.NewEncoder(os.Stdout)
	e := newEngine(*net, safe(*dir), func(n news) {
		mu.Lock()
		defer mu.Unlock()
		_ = out.Encode(n)
	})
	e.drop = *drop
	e.start()
	defer e.stop()

	in := bufio.NewScanner(os.Stdin)
	in.Buffer(nil, 1<<20)
	for in.Scan() {
		var o order
		if json.Unmarshal(in.Bytes(), &o) == nil {
			e.obey(o)
		}
	}
}

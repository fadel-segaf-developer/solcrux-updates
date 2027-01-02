// SOLCRUX's WhatsApp engine. It has no window: the app starts it, sends it orders as
// JSON lines and gets news back as JSON lines. It stops when the app goes away.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"io"
	"log"
	"os"
	"sync"
)

type order struct {
	Do     string `json:"do"` // link, cancel, again, unlink, send, react, edit, delete, history, fetch, read, check, hangup, find
	Chat   string `json:"chat"`
	Text   string `json:"text"` // find: a phone number, digits only
	Ref    string `json:"ref"`  // the app's own name for this order, given back in the answer
	File   *file  `json:"file"`
	Token  string `json:"token"`
	Call   string `json:"call"` // hangup
	Wake   bool   `json:"wake"` // check: the PC slept, so the line may be dead
	Count  int    `json:"count"`
	Before *spot  `json:"before"`
	Reply  *quote `json:"reply"` // send: the message it answers
	Emoji  string `json:"emoji"` // react: empty takes it back
	spot          // read: up to here; react, edit, delete: this one
}

// spot is one message in a chat.
type spot struct {
	ID   string `json:"id"`
	Time int64  `json:"time"`
	Who  string `json:"who"`
	Mine bool   `json:"mine"`
}

// quote is the message an answer belongs to, with its words, because WhatsApp shows them again.
type quote struct {
	spot
	Text string `json:"text"`
}

// file is a file to send. It lies in the drop folder.
type file struct {
	Path    string `json:"path"`
	Mime    string `json:"mime"`
	Name    string `json:"name"`
	W       uint32 `json:"w"`
	H       uint32 `json:"h"`
	Voice   bool   `json:"voice"` // a voice note: Ogg with Opus
	Seconds uint32 `json:"seconds"`
	Wave    []byte `json:"wave"` // 64 bars, 0 to 100
	Gif     bool   `json:"gif"`  // a video that plays by itself, without sound
}

type news map[string]any

func main() {
	dir := flag.String("data", "", "the folder where the locked session lives")
	drop := flag.String("drop", "", "the folder for files on their way to or from the app")
	flag.Parse()
	if *dir == "" || *drop == "" {
		log.Fatal("start me with -data <folder> -drop <folder>")
	}
	log.SetOutput(io.Discard) // a library may log details that belong to the account

	var mu sync.Mutex
	out := json.NewEncoder(os.Stdout)
	e := newEngine(safe(*dir), *drop, func(n news) {
		mu.Lock()
		defer mu.Unlock()
		_ = out.Encode(n)
	})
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

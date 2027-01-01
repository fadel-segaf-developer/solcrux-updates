package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"time"
	"unsafe"

	"github.com/ncruces/go-sqlite3"
	"github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/vfs/xts"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"golang.org/x/sys/windows"
)

// safe is the folder with everything needed to stay linked. Whoever has it can read and
// send as you, so it only touches the disk encrypted: session.db with a random key, and
// that key (session.key) locked by Windows (DPAPI). Both are useless on another PC or
// under another Windows user.
type safe string

func (s safe) db() string  { return filepath.Join(string(s), "session.db") }
func (s safe) key() string { return filepath.Join(string(s), "session.key") }

func (s safe) empty() bool {
	_, err := os.Stat(s.key())
	return errors.Is(err, fs.ErrNotExist)
}

// box is the open session, with one table of our own beside the library's.
type box struct {
	*sqlstore.Container
	db *sql.DB
}

func (b *box) put(kind, id string, body []byte) error {
	_, err := b.db.Exec("INSERT OR REPLACE INTO solcrux (kind, id, body) VALUES (?, ?, ?)", kind, id, body)
	return err
}

func (b *box) drop(kind, id string) error {
	_, err := b.db.Exec("DELETE FROM solcrux WHERE kind=? AND id=?", kind, id)
	return err
}

func (b *box) each(kind string, do func(id string, body []byte)) error {
	rows, err := b.db.Query("SELECT id, body FROM solcrux WHERE kind=? ORDER BY rowid", kind)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var body []byte
		if err = rows.Scan(&id, &body); err != nil {
			return err
		}
		do(id, body)
	}
	return rows.Err()
}

func (s safe) open(ctx context.Context) (*box, error) {
	key, err := s.loadKey()
	if err != nil {
		return nil, err
	}
	file, err := filepath.Abs(s.db())
	if err != nil {
		return nil, err
	}
	path := url.URL{Path: filepath.ToSlash(file)} // a folder may have a space or a # in its name
	db, err := driver.Open("file:"+path.EscapedPath()+"?vfs=xts&_txlock=immediate", func(c *sqlite3.Conn) error {
		return c.Exec("PRAGMA hexkey='" + hex.EncodeToString(key) + "'; PRAGMA busy_timeout=10000; PRAGMA temp_store=memory; PRAGMA foreign_keys=on; PRAGMA secure_delete=on")
	})
	if err != nil {
		return nil, err
	}
	all := sqlstore.NewWithDB(db, "sqlite3", nil)
	if err = all.Upgrade(ctx); err == nil {
		_, err = db.Exec("CREATE TABLE IF NOT EXISTS solcrux (kind TEXT, id TEXT, body BLOB, PRIMARY KEY (kind, id))")
	}
	if err != nil {
		_ = all.Close()
		return nil, err
	}
	return &box{all, db}, nil
}

func (s safe) loadKey() ([]byte, error) {
	locked, err := os.ReadFile(s.key())
	if err == nil {
		return dpapi(locked, func(in, out *windows.DataBlob) error {
			return windows.CryptUnprotectData(in, nil, nil, 0, nil, windows.CRYPTPROTECT_UI_FORBIDDEN, out)
		})
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	key := make([]byte, 64) // AES-256 in XTS mode takes two keys of 32
	_, _ = rand.Read(key)
	locked, err = dpapi(key, func(in, out *windows.DataBlob) error {
		return windows.CryptProtectData(in, nil, nil, 0, nil, windows.CRYPTPROTECT_UI_FORBIDDEN, out)
	})
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(string(s), 0o700); err != nil {
		return nil, err
	}
	return key, os.WriteFile(s.key(), locked, 0o600)
}

// forget deletes the session, the key first: without it the rest is noise.
func (s safe) forget() error {
	for _, file := range []string{s.key(), s.db(), s.db() + "-journal"} {
		for try := 0; ; try++ { // Windows can hold a file for a moment after it is closed
			err := os.Remove(file)
			if err == nil || errors.Is(err, fs.ErrNotExist) {
				break
			}
			if try == 20 {
				return err
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	return nil
}

func dpapi(data []byte, do func(in, out *windows.DataBlob) error) ([]byte, error) {
	if len(data) == 0 {
		return nil, errors.New("the key file is empty")
	}
	in := windows.DataBlob{Size: uint32(len(data)), Data: &data[0]}
	var out windows.DataBlob
	if err := do(&in, &out); err != nil {
		return nil, err
	}
	defer windows.LocalFree(windows.Handle(unsafe.Pointer(out.Data)))
	return append([]byte(nil), unsafe.Slice(out.Data, out.Size)...), nil
}

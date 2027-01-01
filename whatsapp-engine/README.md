# SOLCRUX WhatsApp engine

This is the source of `whatsapp-engine.exe`, a separate program inside SOLCRUX. It is under the GNU General Public License, version 3 (see LICENSE), because it uses libsignal. The history of this folder has the source of every release.

Build it with Go: `go build -trimpath -ldflags "-s -w" -o whatsapp-engine.exe .`

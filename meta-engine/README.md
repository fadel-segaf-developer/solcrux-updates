# SOLCRUX Messenger and Instagram engine

This is the source of `meta-engine.exe`, a separate program inside SOLCRUX. It is under the GNU Affero General Public License, version 3 (see LICENSE), because it uses mautrix-meta. The history of this folder has the source of every release.

Build it with Go: `go build -trimpath -ldflags "-s -w" -o meta-engine.exe .`

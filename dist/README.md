# Service configuration

Start with [local.json.example](local.json.example) and [server.json.example](server.json.example).
Replace `PASSWORD` with the same private key on both ends, choose the intended
bind and target addresses, and restrict access to the configuration files.
Startup rejects the example value, the historical built-in key and blank
keys. JSON overrides the command line and environment, so remove the example
key field if you supply `KCPTUN_KEY`. The optional Linux `--tcp` transport
needs CAP_NET_RAW, CAP_NET_ADMIN and `iptables` (IPv4) or `ip6tables` (IPv6)
on PATH. The default UDP transport needs none of these.

These examples use smux v2 and leave QPP off on both ends. When using an
existing peer, match its cipher, FEC, compression, smux version and QPP settings.
To enable QPP on both ends, supply at least 211 bytes of key material and
the same `qpp-count`. The examples request the default per-direction UDP
buffers of 8 MiB on the client and 4 MiB on the server. Each new UDP socket
adapts to local kernel limits. On Linux, receive and send limits are applied
independently. No system settings are changed.

Both templates omit `sndwnd` and `ratelimit`. The server defaults to a
fixed window of 1024 packets and no rate limit. The client uses automatic
UDP sending and leaves rotation off (`autoexpire=0`). Existing configurations
are preserved on upgrade. To enable automatic control on the client, omit
the corresponding option in both JSON and command-line flags. Explicit
`ratelimit=0` disables pacing.
For deliberate rotation, `scavengettl` sets the grace period before idle
cleanup. A session with an open stream can outlive that grace period.

| Installation | Client configuration | Server configuration |
| --- | --- | --- |
| Debian or standalone Linux units | `/etc/kcptun-client.json` | `/etc/kcptun-server.json` |
| RPM | `/etc/kcptun/client.json` | `/etc/kcptun/server.json` |

The Debian package installs examples in `/usr/share/doc/kcptun/examples/`.
Create only the needed configuration files with mode `0600` before starting
the units. RPM installs configuration files with mode `0600` and preserves
local changes on upgrade. Edit the placeholders before starting any service.
Both packages use `/usr/bin/kcptun-client` and `/usr/bin/kcptun-server`.

Use Go 1.26 or newer with the checked-in vendor directory when building from
this checkout. Run `./build-release.sh` for portable archives or
`./build-release-cgo.sh` for native binaries in `build/cgo/GOOS-GOARCH/`.
The latter requires a C compiler and the target system's C library.
On Debian 13 (trixie), install `golang-go` from trixie-backports.

On FreeBSD, the legacy `kcptun` service name supports one role at a time.
To run both roles, install the rc scripts as `kcptun_client` and
`kcptun_server` in `/usr/local/etc/rc.d/` and enable each separately.
Adjust the binary and configuration paths in each script. The client
account needs permission to read its configuration. The versioned ports
patches in this directory are historical snapshots.

# Transport and vendored system bindings

kcptun builds offline with the versions in `go.mod` and the sources in
`vendor/`. The copies are maintained for this application. They are not a
drop-in SDK for unrelated programs.

## Local transport packages

The following locally modified packages live in the main module. Their
original licenses and tests travel with the sources.

| Directory | Upstream base | Local behavior |
| --- | --- | --- |
| `internal/kcp` | xtaci/kcp-go/v5 v5.6.66 | UDP buffers, DSCP, pacing, close handling and independent SM4 directions |
| `internal/smux` | xtaci/smux v1.5.55 | Session errors, half-close, queued writes and open deadlines |
| `internal/tcpraw` | xtaci/tcpraw v1.2.32 | Cancellable dialing, socket cleanup and local prerequisites |
| `internal/iptables` | coreos/go-iptables v0.8.0 | Context-aware commands and lock cleanup |

Use `go test -race -mod=vendor ./...` for the offline build and
`go test -mod=readonly ./...` to verify module mode. Neither may substitute
unpatched upstream transports. Import upstream changes deliberately and
rerun both suites after each refresh.

## golang.org/x/sys v0.51.0

The Go vet diagnostics came from converting native return registers back to
Go pointers. kcptun and its dependencies only need a subset of these bindings.
The Unix mapping functions now use the standard library's paired
`syscall.Mmap` and `syscall.Munmap` registry. Windows command line,
environment and legacy name lookups use typed results from `syscall`.

The private copy omits unused pointer-based mapping, remapping and System V
shared-memory attach/detach helpers on the release targets. It also omits
unused Windows wrappers for native certificate results, SID fields, PE
resources, the process environment block and thread attribute allocation.
The generated Windows wrappers and their input declarations must agree.
Code that needs those APIs should use upstream x/sys in its own module.

## golang.org/x/crypto v0.61.0

The Loong64 Salsa20 Go declaration names the fourth parameter `counter`,
matching the assembly operand at offset 24. The parameter still points to
the same 16 bytes containing the nonce and block counter.

## Compatibility checks

The SM4 length block retains its historical byte counts using explicit
64-bit big-endian fields. The 386 CPU feature stub writes the single byte
required by its Go boolean return type.

When refreshing dependencies, review
the syscall subset against the actual consumers. Run
`go vet -mod=vendor ./... ./vendor/...` for the release targets and the
Linux and Windows tests in `.github/workflows/ci.yml`. A fresh
`go mod vendor` would replace the local changes and tests.

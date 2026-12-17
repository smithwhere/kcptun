# <img src="assets/logo.png" alt="kcptun" height="54px" /> 

> **Project status / 项目状态**
>
> The upstream [xtaci/kcptun](https://github.com/xtaci/kcptun) project is archived.
> This independently maintained fork publishes its own [releases][14] and [CI results][4].
> 本仓库由 smithwhere 独立维护。上游已归档，本仓库的构建、测试和发布记录见上方链接。
> This repository is for research and reference purposes only.

[![Powered][17]][18] [![MIT licensed][11]][12] [![Build Status][3]][4] [![Release][13]][14]

[3]: https://github.com/smithwhere/kcptun/actions/workflows/ci.yml/badge.svg?branch=master
[4]: https://github.com/smithwhere/kcptun/actions/workflows/ci.yml
[11]: https://img.shields.io/github/license/smithwhere/kcptun
[12]: LICENSE.md
[13]: https://img.shields.io/github/v/release/smithwhere/kcptun?color=orange
[14]: https://github.com/smithwhere/kcptun/releases/latest
[15]: https://img.shields.io/github/downloads/smithwhere/kcptun/total.svg?maxAge=1800&color=orange
[16]: https://github.com/smithwhere/kcptun/releases
[17]: https://img.shields.io/badge/KCP-Powered-blue.svg
[18]: https://github.com/skywind3000/kcp

<img src="assets/kcptun.png" alt="kcptun" height="300px"/>

## Disclaimer
> **⚠️ [中文免责声明 / Chinese Disclaimer](disclaimer_zh.md)**

1. Technical Purpose: This software is a general-purpose network transport accelerator based on the KCP protocol. It is designed solely for academic research, network performance testing, and legal optimization of data transmission in high-latency environments.

2. Upstream official channel: The upstream developer maintains only one official website: github.com/xtaci/kcptun. Any other websites, mirrors, or repackaged versions are NOT endorsed by the developer.

3. User Responsibility: Users are strictly required to comply with all local laws and regulations. You must NOT use this tool to establish illegal network channels, circumvent national regulatory systems, or engage in any activities that violate the laws of the People's Republic of China or your own jurisdiction.

4. No Liability: The developer provides this software "as is" without any express or implied warranties. Under no circumstances shall the developer be liable for any legal consequences arising from improper use of this tool or the use of unofficial versions.

5. Acceptance: By using this software, you agree to these terms. If you do not agree, delete all related code and binaries immediately.

## Table of Contents

- [Requirements](#requirements)
- [QuickStart](#quickstart)
- [Prebuilt binaries / 预编译二进制](#prebuilt-binaries--预编译二进制)
- [Building from source](#building-from-source)
- [Performance](#performance)
- [Basic Tuning Guide](#basic-tuning-guide)
   - [To Improve Throughput](#to-improve-throughput)
   - [To Improve Latency](#to-improve-latency)
   - [Head-of-Line Blocking (HOLB)](#head-of-line-blocking-holb)
   - [Slow Devices](#slow-devices)
- [Expert Tuning Guide](#expert-tuning-guide)
   - [Overview](#overview)
   - [Multiport Dialer](#multiport-dialer)
   - [Rate Limit and Pacing](#rate-limit-and-pacing)
   - [Forward Error Correction](#forward-error-correction)
   - [DSCP](#dscp)
   - [Cryptoanalysis](#cryptoanalysis)
   - [Quantum Resistance](#quantum-resistance)
   - [Memory Control](#memory-control)
   - [Compression](#compression)
   - [SNMP](#snmp)
- [FAQ](#faq)
- [References](#references)


## Requirements

| Target | Supported | Recommended |
| --- | --- | --- |
| System | darwin freebsd linux windows | freebsd linux |
| Memory | >32 MB | > 64 MB |
| CPU | ANY | amd64 with AES-NI & AVX2 |

*NOTE: If you are using KVM, ensure that the guest OS supports AES instructions*
<img src="https://github.com/xtaci/kcptun/assets/2346725/9358e8e5-2a4a-4be9-9859-62f1aaa553b0" alt="cpuinfo" height="400px"/>

## QuickStart

Increase the number of open files on your server, as:

`ulimit -n 65535`, or write it in `~/.bashrc`.

Optional [sysctl.conf](dist/linux/sysctl_linux) tuning for high-throughput Linux hosts:

```
net.core.rmem_max=26214400 // BDP - Bandwidth Delay Product
net.core.rmem_default=26214400
net.core.wmem_max=26214400
net.core.wmem_default=26214400
net.core.netdev_max_backlog=2048 // Proportional to -rcvwnd
```
See the [FreeBSD sysctl settings](dist/freebsd/sysctl_freebsd).

`-sockbuf` sets the target in bytes for **each direction of each UDP socket**.
The client defaults to 8 MiB (8388608) and the server to 4 MiB (4194304).
The CLI flag and the JSON field `sockbuf` accept values from 1 to 2147483647.
A smaller target can save memory when using many sockets (`-conn` or port ranges).

kcptun checks the limits when opening each socket and leaves system settings
unchanged. On Linux it takes the smaller of the target and `net.core.rmem_max`
for receive, and the smaller of the target and `net.core.wmem_max` for send.
If a limit is unreadable, the kernel still enforces it. The log shows the
target, the raw `SO_RCVBUF` and `SO_SNDBUF` values, and the effective sizes
(`effective_rcv` and `effective_snd`) after accounting for Linux's doubling.
For example, with an 8 MiB target and limits of 4 MiB and 1 MiB, kcptun
requests 4 MiB for receive and 1 MiB for send without a warning.

macOS and FreeBSD use the shared `kern.ipc.maxsockbuf` ceiling when available.
If the OS reports insufficient space (`ENOBUFS`), kcptun halves the affected
UDP request down to 64 KiB. Smaller targets are tried as supplied. If all
attempts fail for lack of space, kcptun keeps the existing buffer and logs a
warning. Other setup errors close the affected connection or abort listener
startup.

For [automatic UDP sending](#rate-limit-and-pacing) on the client, omit
both `sndwnd` and `ratelimit` in JSON and on the command line. The server
uses a fixed send window of 1024 packets and no rate limit by default.
Either option can be set independently on either endpoint.

**UDP 发送设置** 客户端省略 `sndwnd` 和 `ratelimit` 时会自动调节发送窗口和速率。
服务端默认使用固定的 1024 包发送窗口，不限速。两端均可单独指定其中一项。
显式设置 `ratelimit=0` 会关闭限速。

Set the same private key on both endpoints before using these examples.
Generate it once (for example with `openssl rand -hex 32`) and transfer it
securely. Set `KCPTUN_KEY` in each process environment or put `key` in a
mode-0600 JSON file. JSON takes precedence over flags and the environment.
An empty key, the old built-in default and the sample `PASSWORD` are rejected.
When upgrading a pair that relied on the default, configure both peers first.

**升级提示** 两端都必须显式配置同一私有密钥。空值、旧版内置密钥和示例占位值会导致启动失败。
JSON 配置优先于命令行和环境变量。未知字段、算法和模式会报错，请检查 `qpp-count` 的拼写。

You can keep `"conn": 10` in an existing server JSON file. Only the client
uses `conn` to set the number of parallel sessions. The server accepts the
field for compatibility and does not use it to limit incoming sessions.

旧版服务端 JSON 配置可以保留 `"conn": 10`。并行会话数由客户端的 `conn` 控制，服务端不会用该值限制接入的会话数。

The following commands request 16 MiB buffers. Restrict the listener to the
intended interfaces. This example accepts local client connections only.

```
KCP Client: ./client_darwin_amd64 -r "KCP_SERVER_IP:4000" -l "127.0.0.1:8388" -mode fast3 -nocomp -autoexpire 900 -sockbuf 16777216 -dscp 46
KCP Server: ./server_linux_amd64 -t "TARGET_IP:8388" -l ":4000" -mode fast3 -nocomp -sockbuf 16777216 -dscp 46
```
The above commands will establish a port forwarding channel for port 8388/tcp as follows:

> Application -> **KCP Client(8388/tcp) -> KCP Server(4000/udp)** -> Target Server(8388/tcp) 

which relays the original connection:

> Application -> Target Server(8388/tcp) 

**Example configuration files** [client](dist/local.json.example) and [server](dist/server.json.example).
Replace the placeholder key on both sides and review the addresses before starting the services.
See the [distribution notes](dist/README.md) for service paths and QPP settings.

The client template enables automatic UDP sending and leaves session
rotation off. The server template keeps the fixed server defaults.
With `autoexpire` enabled, expired sessions stop accepting new local work.
After another `scavengettl` seconds, the client checks every five seconds and
closes the session once its last stream closes. A long-lived stream can
keep a retired session and its buffers alive beyond this grace period.

客户端示例默认自动调节 UDP 发送，关闭会话轮换。服务端示例沿用固定窗口，默认不限速。已有配置不会自动更新。
启用轮换后，旧会话在宽限期结束且所有流关闭后才会被回收。

## Prebuilt binaries / 预编译二进制

- Download / 下载: https://github.com/smithwhere/kcptun/releases
- Tag a version like `v20260830` to trigger automatic cross-platform builds and release assets.
- 创建如 `v20260830` 的标签后，GitHub Actions 会自动构建跨平台压缩包并上传到对应 Release。

## Building from source

```
$ git clone https://github.com/smithwhere/kcptun.git
$ cd kcptun
$ ./build-release.sh
$ cd build
```

## Performance

<img src="assets/fast.png" alt="fast.com" height="256px" />  

![bandwidth](assets/bw.png)

![flame](assets/flame.png)

> Practical bandwidth graph with parameters:  -mode fast3 -ds 10 -ps 3



## Basic Tuning Guide

### To Improve Throughput

> **Q: I have a high-speed network link. How can I maximize bandwidth?**

> **A:** Increase `-rcvwnd` on the KCP Client and `-sndwnd` on the KCP Server **simultaneously and gradually**. The minimum of these values determines the maximum transfer rate of the link using the formula `wnd * mtu / rtt`. Then test your connection by downloading content to verify it meets your requirements. (The MTU can be adjusted using the `-mtu` parameter.)

### To Improve Latency

> **Q: I'm using kcptun for gaming and want to minimize latency.**

> **A:** Latency spikes often indicate packet loss. You can reduce lag by adjusting the `-mode` parameter.

> For example: `-mode fast3`

> Retransmission aggressiveness/responsiveness for embedded modes:

> *fast3 > fast2 > fast > normal > default*

### Head-of-Line Blocking (HOLB)


When all streams are multiplexed over a single physical channel, Head-of-Line Blocking (HOLB) can occur. You can mitigate this by tuning the following parameters:

- `-smuxbuf`: Sets the total buffer size for the multiplexer (default: 4MB). Increasing this value (e.g., `-smuxbuf 8388608` for 8MB) can reduce the chance of HOLB, but will increase memory usage.

For versions >= v20190924, it is recommended to use smux v2:

- `-smuxver 2`: Enables smux v2 (must be set identically on both client and server).
- `-streambuf`: Limits the maximum buffer size per stream, in bytes (e.g., `-streambuf 2097152` for 2MB per stream).

**Recommended usage:**
1. If you experience HOLB, first try increasing `-smuxbuf` to 8MB or higher.
2. For finer memory control, enable smux v2 and use `-streambuf` to limit per-stream memory usage.
3. The `-smuxver` parameter **must** be identical on both client and server, otherwise the connection will fail.
4. Limiting `-streambuf` on the receiver side applies back-pressure to the sender, preventing buffer overflow along the link.

Example:
```
./client_linux_amd64 -r "server_ip:4000" -l ":8388" -smuxver 2 -smuxbuf 8388608 -streambuf 2097152
```
This command sets the total smux buffer to 8MB and limits each stream to 2MB.

### Slow Devices

kcptun uses **Reed-Solomon Codes** for packet recovery, which requires substantial computational resources. Low-end ARM devices may experience performance issues with kcptun. For optimal performance, a multi-core x86 server CPU such as AMD Opteron is recommended. If you must use ARM routers, it's advisable to disable `FEC` and use `salsa20` for encryption.

**How to optimize for slow devices:**

- **Disable FEC:** Set both `--datashard 0 --parityshard 0` on client and server to turn off Forward Error Correction.
- **Enable salsa20 encryption:** Use `--crypt salsa20` on both client and server for a lightweight cipher.

Example:
```
./client_linux_amd64 ... --datashard 0 --parityshard 0 --crypt salsa20
./server_linux_amd64 ... --datashard 0 --parityshard 0 --crypt salsa20
```
These settings can significantly reduce CPU usage and improve performance on ARM routers and other low-end hardware.

## Expert Tuning Guide

### Overview

<p align="left"><img src="assets/layeredparams.png" alt="params" height="450px"/></p>

```bash 
$ ./client_freebsd_amd64 -h
NAME:
   kcptun - client(with SMUX)

USAGE:
   kcptun [options]

VERSION:
   SELFBUILD

DESCRIPTION:
   Flags only. Use --quiet or --quiet=false for boolean options.

COMMANDS:
   help, h  Shows a list of commands or help for one command

GLOBAL OPTIONS:
   --localaddr value, -l value      local TCP listen address or Unix socket path (default: ":12948")
   --remoteaddr value, -r value     kcp server address, e.g. "host:29900" for a single port or "host:minport-maxport" for a port range (default: "vps:29900")
   --key value                      required private pre-shared key for both endpoints [$KCPTUN_KEY]
   --crypt value                    aes, aes-128, aes-128-gcm, aes-192, salsa20, blowfish, twofish, cast5, 3des, tea, xtea, xor, sm4, none, null (default: "aes")
   --mode value                     profiles: fast3, fast2, fast, normal, manual (default: "fast")
   --QPP                            enable Quantum Permutation Pads(QPP)
   --QPPCount value                 the prime number of pads to use for QPP: The more pads you use, the more secure the encryption. Each pad requires 256 bytes. (default: 61)
   --conn value                     set num of UDP connections to server (default: 1)
   --autoexpire value               set auto expiration time(in seconds) for a single UDP connection, 0 to disable (default: 0)
   --scavengettl value              grace period before reaping idle expired sessions (seconds) (default: 600)
   --mtu value                      set maximum transmission unit for UDP packets (default: 1350)
   --ratelimit value                outgoing bytes/s per KCP session (omitted: adaptive UDP pacing, explicit 0: unlimited) (default: 0)
   --sndwnd value                   send window in packets (omitted: adaptive UDP window) (default: 128)
   --rcvwnd value                   set receive window size(num of packets) (default: 512)
   --datashard value, --ds value    set reed-solomon erasure coding - datashard (default: 10)
   --parityshard value, --ps value  set reed-solomon erasure coding - parityshard (default: 3)
   --dscp value                     set DSCP(6bit) (default: 0)
   --nocomp                         disable compression
   --sockbuf value                  UDP buffer target in bytes per direction, adjusted to kernel limits (default: 8388608)
   --smuxver value                  specify smux version, available 1,2 (default: 1)
   --smuxbuf value                  the overall de-mux buffer in bytes (default: 4194304)
   --framesize value                smux max frame size (default: 8192)
   --streambuf value                per stream receive buffer in bytes, smux v2+ (default: 2097152)
   --keepalive value                seconds between heartbeats (default: 10)
   --closewait value                seconds to delay forwarding EOF (0 forwards immediately) (default: 0)
   --snmplog value                  collect snmp to file, aware of timeformat in golang, like: ./snmp-20060102.log
   --snmpperiod value               snmp collect period, in seconds (default: 60)
   --log value                      specify a log file to output, default goes to stderr
   --quiet                          to suppress the 'stream open/close' messages
   --tcp                            raw TCP on Linux (requires iptables or ip6tables and network capabilities)
   -c value                         config from json file, which will override the command from shell
   --pprof                          start profiling server on 127.0.0.1:6060
   --help, -h                       show help
   --version, -v                    print the version

$ ./server_freebsd_amd64 -h
NAME:
   kcptun - server(with SMUX)

USAGE:
   kcptun [options]

VERSION:
   SELFBUILD

DESCRIPTION:
   Flags only. Use --quiet or --quiet=false for boolean options.

COMMANDS:
   help, h  Shows a list of commands or help for one command

GLOBAL OPTIONS:
   --listen value, -l value         kcp server listen address, eg: "IP:29900" for a single port, "IP:minport-maxport" for port range (default: ":29900")
   --target value, -t value         target server address, or path/to/unix_socket (default: "127.0.0.1:12948")
   --key value                      required private pre-shared key for both endpoints [$KCPTUN_KEY]
   --crypt value                    aes, aes-128, aes-128-gcm, aes-192, salsa20, blowfish, twofish, cast5, 3des, tea, xtea, xor, sm4, none, null (default: "aes")
   --QPP                            enable Quantum Permutation Pads(QPP)
   --QPPCount value                 the prime number of pads to use for QPP: The more pads you use, the more secure the encryption. Each pad requires 256 bytes. (default: 61)
   --mode value                     profiles: fast3, fast2, fast, normal, manual (default: "fast")
   --mtu value                      set maximum transmission unit for UDP packets (default: 1350)
   --ratelimit value                fixed outgoing rate in bytes/s per KCP session (0 disables the limit) (default: 0)
   --sndwnd value                   fixed send window in packets (0 keeps the KCP default) (default: 1024)
   --rcvwnd value                   set receive window size(num of packets) (default: 1024)
   --datashard value, --ds value    set reed-solomon erasure coding - datashard (default: 10)
   --parityshard value, --ps value  set reed-solomon erasure coding - parityshard (default: 3)
   --dscp value                     set DSCP(6bit) (default: 0)
   --nocomp                         disable compression
   --sockbuf value                  UDP buffer target in bytes per direction, adjusted to kernel limits (default: 4194304)
   --smuxver value                  specify smux version, available 1,2 (default: 1)
   --smuxbuf value                  the overall de-mux buffer in bytes (default: 4194304)
   --framesize value                smux max frame size (default: 8192)
   --streambuf value                per stream receive buffer in bytes, smux v2+ (default: 2097152)
   --keepalive value                seconds between heartbeats (default: 10)
   --closewait value                seconds to delay forwarding EOF (0 forwards immediately) (default: 0)
   --snmplog value                  collect snmp to file, aware of timeformat in golang, like: ./snmp-20060102.log
   --snmpperiod value               snmp collect period, in seconds (default: 60)
   --pprof                          start profiling server on 127.0.0.1:6060
   --log value                      specify a log file to output, default goes to stderr
   --quiet                          to suppress the 'stream open/close' messages
   --tcp                            raw TCP on Linux (requires iptables or ip6tables and network capabilities)
   -c value                         config from json file, which will override the command from shell
   --help, -h                       show help
   --version, -v                    print the version
```

### Multiport Dialer

kcptun allows connectivity across a defined port range to improve transmission efficiency and network robustness.

**How it works:**
- Address format: `IP:min-max` (e.g., `1.2.3.4:3000-4000`).
- On each new connection, the client randomly picks one port in the given range and connects to it.
- The server must listen on the same port range so it can accept connections on any port within that range.

Under the hood, addresses are parsed and validated as `[host, minPort, maxPort]` (see [std/multiport.go](std/multiport.go)), and the client selects a random port in `[minPort, maxPort]` for each session (see [client/dial.go](client/dial.go)).

**Usage:**
1. **Server** — listen on a range:
   ```bash
   ./server_linux_amd64 -l ":3000-4000" ...
   ```
   Note: open the UDP ports 3000–4000 in your firewall.

2. **Client** — dial to a range:
   ```bash
   ./client_linux_amd64 -r "SERVER_IP:3000-4000" ...
   ```

Each new kcptun UDP/KCP session uses one randomly selected port from the range; sessions do not hop ports mid-connection.

**Notes:**
- Valid ranges are `1–65535` with `min <= max`.
- Single-port usage still works: `IP:29900` (no hyphen).
- With `--tcp` the remote port is chosen before connecting.

The optional raw TCP transport requires Linux, CAP_NET_RAW, CAP_NET_ADMIN
and the appropriate command on PATH (`iptables` for IPv4, `ip6tables` for
IPv6). For a wildcard listener or a dual-stack host, provide both commands.
The program checks local prerequisites before listening. A local listener
does not establish that the remote peer is reachable. Ordinary UDP operation
does not require these commands or capabilities.

Use `host:port` or `[IPv6]:port` for a TCP target or local listener. Use
`./name` to disambiguate a Unix socket whose filename looks like an address.
Startup rejects unknown or duplicate JSON fields, including case variants.
Omitting `sndwnd` or `ratelimit` enables automatic control of that setting
on UDP clients and keeps the fixed default on servers. Neither accepts
JSON `null`. Explicit zero values retain their documented meaning.
Use `--quiet` or `--quiet=false`. Standalone arguments such as the second
word of `--quiet false` stop startup so later options cannot be ignored.

In `manual` mode, KCP clamps a nonnegative `interval` to 10–5000 ms.
A negative interval keeps the 100 ms KCP default. The startup log shows
any interval adjustment and the effective tuning values. Negative `nodelay`,
`resend` and `nc` keep their initial value of zero.

The existing wire format uses the
historical PBKDF2 parameters. Go's strict FIPS-only policy rejects them.
Startup returns a configuration error without changing the key derivation.

### Rate Limit and Pacing

#### Server settings

The server uses the same fixed settings for UDP and tcpraw sessions.
`sndwnd` defaults to 1024 packets. Setting it to zero keeps the KCP
default. `ratelimit` defaults to zero (unlimited). A positive value sets
a fixed rate in bytes per second for each session. Setting one option
leaves the other unchanged. JSON values take precedence over CLI flags.
`sockbuf` still controls socket buffers and does not change either setting.

#### Automatic UDP sending on the client

The UDP client automatically adjusts its send window and pacing when
`sndwnd` and `ratelimit` are omitted. Each session starts from the smaller
of the two local socket buffers. On Linux, macOS, FreeBSD and Windows the
values are read back from the socket. If readback fails, kcptun uses the
buffer setup results.

| Setting | Omitted on the client | Explicit CLI or JSON value |
| --- | --- | --- |
| `sndwnd` | Start with one packet per three MTUs of buffer space, bounded by 4 and 128 packets | Keep the configured send window. Zero keeps the KCP default. |
| `ratelimit` | Pace small sockets at 128 times the buffer size per second, with a 1 MiB/s floor. Healthy sockets of at least 1 MiB start unlimited. | Use a fixed rate in bytes/s per session. Zero disables pacing. |

Each explicit option disables only its own adjustment. JSON takes precedence
over the CLI. For example, with a 128 KiB buffer and 1350-byte MTU, omitting
both options starts at 32 packets and 16 MiB/s. Passing `--sndwnd 64` fixes
the window at 64 while retaining automatic pacing. The UDP startup log
shows the actual budget, initial settings and which controls are automatic.

On a busy, higher-latency path, a small local socket can drain many times
before the first acknowledgment returns. When both controls are automatic
and pacing is active on a small socket, the send window can grow beyond its
initial value. The sender estimates one round trip of data from its pacing
rate and the shortest recent ACK delay (up to 1 s), allowing for FEC parity.
Ordinary growth requires ACK progress covering at least half the current
window and leaves the burst size unchanged. With a minimum RTT above 8 ms,
a full window of clean ACKs can advance this estimate early. At 128 KiB
to below 1 MiB of socket budget, the automatic client can grow from 128
to 256 packets, subject to the paced flight estimate and peer credit.
A client with FEC and a budget of 64 KiB to below 128 KiB can probe
beyond 128 packets under the additional conditions below.

A busy client can probe one more step, from 128 to 256 packets for the
smaller tier or from 256 to 512 packets for the larger tier. This requires
a full window of ACK progress at the original rate without retries or local
send queue drops, at least half a window still in flight, interleaved FEC
from the peer and a smoothed RTT within 25% of the sample minimum. With
the same evidence, a paced sender below its normal limit can skip one
startup step and grow up to fourfold within that limit. Each sample checks
peer credit and one paced RTT. At a 1350-byte MTU, 10+3 FEC and 40 ms
minimum RTT, the paced limits are 191 packets at 64 KiB and 382 at
128 KiB. The pacing rate and burst stay unchanged.

At the initial paced window, a busy FEC sender can take that startup
step after a clean half-window of ACKs (at least 16 segments) if three
quarters of the window are still outstanding. One retry is also allowed
if the ACKs cover at least one group of data shards. This keeps a late
ACK for the last small write from stalling a new transfer. Peer credit,
a minimum RTT above 8 ms and the same stable RTT and pacing limits apply.
Local queue drops and recent backoff still prevent the early probe.

With 64 KiB to below 128 KiB and both controls automatic, an FEC session
can also use recent ACKs from short writes. Once the peer has acknowledged
at least 16 segments and one initial window, a write filling that window
can admit up to eight initial windows. One paced RTT at the original rate,
peer credit and the role limit bound the result. This requires delayed
FEC ACKs, a minimum RTT above 8 ms, a smoothed RTT within 25% of that
minimum, and no new retries, local queue drops or recent backoff.
The write itself changes neither the pacing rate nor burst size.

At 128 KiB to below 1 MiB, a busy client can skip the intermediate
256-packet step and grow up to threefold. This requires the same clean
interleaved traffic, at least three quarters of the window still in
flight, a minimum RTT above two update intervals and a smoothed RTT
within 12.5% of that minimum. The paced flight estimate and peer credit
still apply.

When both controls are automatic and the socket budget is at least 64 KiB,
kcptun also checks whether the initial window fits in one batch of ACKs.
If it does, it flushes ACKs after half that window so a peer with similar
buffers need not wait for a timer. With FEC, delayed ACKs and a smoothed
RTT above 8 ms, the receiver can flush after eight ACKs if it has at
least that half-window in flight in the other direction. A full window
of ACK progress can also advance the paced window estimate before waking
the writer. Incidental writes and send-window advances on these busy
connections can batch up to three in-order ACKs. A timer tick, an explicit
ACK flush or completion of a repair releases them. Immediate ACKs still
take precedence.

With both controls automatic, a buffer of at least 64 KiB and less than
1 MiB gets a pacing bucket large enough for the smaller of the initial
window and 16 datagrams. This reduces timer waits on small sockets.
The initial rate and window calculations stay the same.

On short paths, sockets with a budget of at least 64 KiB and less than
1 MiB can probe a faster rate on the existing KCP update clock. A clean
sample must cover two full windows and have a minimum RTT of 8 ms or less.
Each successful probe can double the rate up to four times its starting
value. A probe raises neither the burst size nor the rate used to estimate
the flight window. With the same ACK and RTT evidence, an uncapped socket
using both automatic controls can try up to twice its initial window,
within the role's default window. Manual rates remain fixed.

On the 64 to below 128 KiB FEC tier, a full clean window of ACKs with
at least three quarters of the window still outstanding can also try
twice the starting rate for one feedback interval, capped at 16 MiB/s.
The same stable RTT and peer credit checks apply. The packet charges,
shared peak and burst size stay unchanged. An idle or held sample ends
the probe, as does an explicit rate or send window.

With both controls automatic and at least 1 MiB of socket budget, a busy
path with a minimum RTT above 8 ms can grow past the initial client limit.
Probes normally require a full window of ACKs and double the window.
Without FEC the first probe can run after one eighth of the window
(at least 16 ACKs) with half the window still outstanding, a clean
sample and a smoothed RTT within 25% of its minimum. Above 8 ms of
smoothed RTT the receiver flushes at eight ACKs, on the first gap and
every four ACKs while a gap remains. This costs extra ACK datagrams
but bounds how many selective ACKs one dropped datagram can erase.
With FEC and delayed ACKs, the sender can probe on ACK arrival. It can
triple the window when the minimum RTT exceeds eight update intervals and
at least half the window is still in flight, or exceeds two intervals
with at least three quarters still in flight. Both cases require clean
delivery at the original rate and a smoothed RTT within 12.5% of the
minimum. On the first step beyond the normal client window, a sender
meeting the three-quarter occupancy condition can try four times that
window if the available ceiling is at least six times the window.
Peer credit, half the socket budget including average FEC
overhead, and 1,024 packets still cap the result.
The feedback rules below decide when to probe, hold or reduce the limits.

For a 64 KiB to below 1 MiB budget, fully automatic sessions in a
multi-session client share one peak-rate token bucket across the pool.
The first eligible session supplies the burst and peak rate. Each session
retains its own loss feedback and pacing.
Only one sender at a time reserves future credit from this shared bucket.
This limits bursts when several timers wake late, at the cost of some
additional wait under contention. Closing a session cancels its wait.

On busy paths with a smoothed RTT above 8 ms and both controls automatic,
the sender can alternate two adjacent FEC groups while preserving KCP
data order. This requires two groups in flight, a combined group size of
at most 64 datagrams, a KCP interval of at most 100 ms and delayed ACKs.
The sender initially prefers pairs. One ACK-driven retry can be the start
of a burst, so it waits for a second retry before using arrival cadence
to decide. It then checks whether queued and recently processed datagrams
can fill two groups within the 3 ms repair grace. A continuous burst can
carry one group of credit into the next interval. With spaced writes,
ordinary single groups release parity sooner. After a clean feedback
period with at least two groups of ACK progress, the sender tries pairs
again. A new retry or local queue drop cancels this probe. Idle periods
do not start a probe.

At a socket budget of at least 1 MiB, two distinct incoming single-segment
gaps within eight feedback periods also enable the cadence check. This
can release parity earlier for spaced duplex writes. A third distinct
gap favors single groups even during dense writes, so a transfer can end
with at most one incomplete group after any active pair completes.
The signal expires after eight periods without another such gap.
A new leading gap at least
as wide as the parity count (at least three segments) clears the signal
and favors pairs for four feedback periods. Different loss patterns in
the two directions can make this hint less reliable.

Two consecutive ACK-driven retries restore the preference for pairs
while the run continues in the current feedback period. A run covering
the parity count (at least two segments) extends that preference for
16 feedback periods. Timeout batches do not trigger this switch. A pair
in progress always finishes, even if the cadence changes.

With 10 data and 3 parity shards per group, a run of five losses inside
a fully interleaved pair costs each group at most three shards. No extra
parity is sent. If a write ends one data shard short of a pair while
interleaving is still preferred, send the first repair shard immediately.
The remaining repair shards can wait up to 5 ms for the last data shard
so the sender can alternate parity across the two groups. A timer releases
them even if writes stop. An out-of-band write or close also drains them.
This can add up to 5 ms before a second repair shard becomes available.

The receiver can hold selective ACKs for a repairable gap until the next
timer flush. On a longer path, a single missing segment in an ordinary
FEC group and repairable gaps in interleaved traffic normally allow 3 ms
from the first gap. An interleaved gap wider than one group's parity
budget but within two groups' budget can use up to one KCP interval,
bounded by a quarter of the smoothed RTT and 10 ms. Later packets do
not restart this wait. With at least 1 MiB of socket budget and eight
groups in flight, an intervening write or ACK flush can release the gap
as soon as the deadline passes. A busy sender can coalesce up to three
in-order ACKs on incidental flushes when repeated isolated gaps favor
single groups or when the path is clean and at its original rate.
Before the first cumulative ACK and RTT sample, an automatic FEC sender
with at least 1 MiB of socket budget and two groups in flight can already
return a cumulative ACK every eight in-order segments. This spreads the
ACKs for the first window across more datagrams.
Repair releases the cumulative ACK immediately. Incomplete groups and
longer bursts may still need retransmissions.

With at least 1 MiB of socket budget, two to fewer than eight FEC groups
in flight and repeated isolated gaps favoring single groups, a duplex
flow can flush after two in-order ACKs. ACK packets also fill outgoing
FEC slots, so parity can arrive sooner on a path with spaced writes.
This uses more packets and may increase bandwidth use. A single missing
segment in non-interleaved traffic can wait for repair up to the same
bounded interval as a wide interleaved gap. Both changes require delayed
ACKs, a smoothed RTT above 8 ms, peer credit, the original automatic rate
and no local queue drop in the sample.

If FEC closes a gap after at least 3 ms on such a flow, the receiver can
send individual in-order ACKs for up to one data group (at most 16).
The next feedback sample clears this allowance. This can use more
datagrams. If the group in which a gap appeared is already missing more
shards than parity can cover, the receiver can release selective ACKs
after the initial 3 ms instead of waiting for the extended deadline.
Reordering can cause a premature retry. The receiver keeps the group
available for late repair.

On these spaced duplex flows, a short write (less than half an MSS)
can advance the next parity boundary. After three data groups' worth
of application bytes, the sender can fill up to nine vacant slots with
standard KCP window advertisements. Each carries the current cumulative
ACK and consumes ordinary pacing credit. No application data is repeated.
This requires at least twice as many data shards as parity shards, no
queued data and room for the whole batch. A final partial group may use
one more batch if the newest data remains unacknowledged after an idle
tick. This trades some extra datagrams for a shorter wait for parity.

For up to two feedback periods after a short write advances parity,
in-order ACKs can batch in fours. Two adjacent losses can share the
single-group repair wait if the decoder has enough parity. During this
time, a moderate flight needs a dense batch to start an interleaved
pair. A wide incoming gap or repeated bursts of retries end this policy.

KCP timestamps data before UDP pacing. With both controls automatic, a
finite pacing rate and a smoothed RTT above 8 ms, the first timeout for a
multi-segment flight accounts for serialization in both directions. The
estimate uses the current flight, MTU and average parity overhead. The
allowance above one RTT plus an ACK interval is capped at the smaller of
one RTT and 50 ms. A longer existing timeout still wins. This can delay
recovery of a genuine loss when no later ACK arrives. Fast retries and
subsequent timeout backoff keep their original timing.

Even without a rate cap, a busy FEC flight can wait for both parity and
a delayed ACK. With both controls automatic, a smoothed RTT above 8 ms,
an interval of at most 100 ms and at least two groups of data in flight,
the first timeout allows up to one extra interval above the smoothed RTT
plus one interval. The extra allowance is bounded by a quarter RTT and
10 ms. A large socket retains this allowance during automatic rate
backoff. A paced socket with a budget of 64 KiB to below 1 MiB also
uses it when the peer is interleaving FEC. The sender uses the larger
of the repair and serialization allowances and preserves a longer
existing timeout.

On sockets with at least 1 MiB of budget, delayed FEC ACKs and
positive peer credit, two to fewer than eight groups in flight allow
one extra smoothed RTT (up to 48 ms) in place of the ACK interval if
longer. From two groups onward, the sender also rechecks the current
RTO when a first transmission expires. Any extension based on that
sample ends within twice the original base RTO and at most 100 ms
beyond it. Both deadlines use the original send time. These waits can
delay recovery when the path has actually lost data and no later
packet triggers an ACK-driven retry.

If several retransmission timers expire together, a fully automatic
sender can normally retry two segments immediately. With FEC, a smoothed RTT
above 8 ms and at least four groups of data in flight (two groups on
sockets with at least 1 MiB of budget), it allows up to
one smoothed RTT (at most 48 ms) for ACKs before releasing more timeout
retries in batches. For at least eight groups and a wait above 12 ms,
only one probe is sent immediately. With at least 1 MiB of socket budget
the sender then retries one more expired segment after that wait and
allows a second wait of the same length before draining the batch
(at most 96 ms in total). If fewer than two groups remain,
the wait falls to at most 12 ms. The remaining retries are spread across
up to 32 scheduling slots. A cumulative ACK covering the original flight
retires its budget even when new data has filled the window. These limits
can delay recovery of additional genuine losses. ACK-driven retries and
new data bypass this wait.

Without FEC, a fully automatic sender with at least 1 MiB of socket
budget and a smoothed RTT above 8 ms gives two probes half a smoothed
RTT (up to 24 ms) for 32 or more segments in flight. At 64 or more
segments, at the original rate and without recent backoff, it sends
one probe immediately and a second after one smoothed
RTT (up to 32 ms). One isolated timeout with 1 to 15 ACKs that held
both limits can keep this schedule for the next transfer. A local queue
drop, repeated loss or rate recovery keeps the shorter schedule.

After the two probes (up to 64 ms), the first retry batches are spaced
16 ms apart. New cumulative ACK progress can defer the next batch by
one slot. Duplicate or selective ACKs cannot extend the wait. This
slower phase lasts at most eight smoothed RTTs, capped at 192 ms from
the end of the probe period. Then the usual drain resumes, even if ACKs
keep trickling in. Fewer than four remaining segments shorten the wait.
This limits duplicate traffic when the return path stalls. Additional
real losses without feedback can take longer to recover. ACK-driven
retries bypass the timer budget.
On these sockets or on
paced FEC sockets with 64 KiB to below 1 MiB, a busy first transmission
with at least 16 segments in flight can get up to 16 ms more than its
base RTO for a delayed ACK batch. Fast retries and repeated timeouts
bypass that allowance. Only the first ACK of an outstanding transmission
can supply a new RTT sample.

The sender checks for KCP retransmissions and local send queue drops every
two smoothed round trips, bounded to 100 ms through 1 s. If the only
retries are fast or early retransmissions, at most one per 32 newly
acknowledged segments, the sender holds both limits and skips probing.
A timeout or higher retry ratio normally halves the automatic window and
pacing rate once per interval. Local send queue drops always trigger this
reduction. An unlimited session uses a finite reference rate of 128
times the buffer size per second,
capped at 1 GiB/s, before the first reduction.

During startup a fully automatic FEC session with at least 1 MiB of
socket budget can hold both limits on opening timeouts. This applies
only to the first four segments with no more data queued, no in-order
receive progress, no cumulative ACK progress or RTT sample, and no
ACK-driven retry.
The peer window must be open. Each segment still backs off on timeout
and all retries are counted. This avoids repeatedly halving both limits
before the bulk transfer starts. Local send queue drops still take
precedence.

For a buffer budget of 64 KiB to below 1 MiB, a fully automatic FEC
session at its initial pacing rate can hold both limits on a single
ACK-driven retry after at least 16 ACKs and one group of data shards.
A full window at the usual sparse ratio can still probe. This requires
peer credit, a minimum RTT above 8 ms and a smoothed RTT no more than
25% above that minimum. With the same RTT and credit conditions, at
least half the window still outstanding and ACKs covering at least
16 segments and one data group, a window at or below its starting size
can also tolerate occasional timeouts. One retry after half a window
can permit growth at the starting rate. Above the starting window and
within the normal role limit, a busy sender can hold on a single timeout
after a full window of ACKs covering at least 64 segments. Repeated
losses still reduce the limits.

Without FEC, a fully automatic sender with at least 1 MiB of budget
and the same stable RTT and credit can hold a busy window with at most
one retry per eight ACKs and one timeout per 16 ACKs. Growth still
requires a full window with no timeout and at most one retry per 32 ACKs.
Both this sender and the smaller paced sockets can hold after one
isolated timeout with 1–15 ACKs and a clean preceding interval.
Local queue drops always take precedence.

With FEC, both controls automatic and a buffer budget of at least 1 MiB,
the sender can allow for a repair that races a retransmission timer.
This requires peer credit, ACK progress covering at least two groups of
data shards, a minimum RTT above 8 ms and a smoothed RTT no more than
25% above that minimum. All counts are per session and feedback interval.

| Delivery and retry evidence | Response |
| --- | --- |
| A full window acknowledged, at most one retry per 32 acknowledged segments and one timeout per 64 | Allow the usual bounded window probe and pacing recovery |
| Otherwise, at most one retry per 8 acknowledged segments and one timeout per 16 | Hold both limits without probing |
| More retries, a local queue drop or a retry with no ACK progress | Reduce both limits |

After a reduction, a clean interval with a full window of ACKs can double
the window and rate toward their targets. Lighter traffic recovers in
smaller steps. Idle sessions wait for ACKs. A healthy large socket returns
to unlimited pacing. These signals cannot determine exactly where a packet
was lost. Socket-wide receive drop counts are excluded from this calculation.

Smaller bursts can cost throughput, especially on high-delay links. Pacing
cannot guarantee lossless UDP delivery. The receive window, KCP wire format,
peer configuration and tcpraw behavior are unchanged.

Automatic client pacing normally charges the actual bytes of each outgoing
datagram, including FEC parity and duplicate packets.
Below 3,000 bytes of socket budget, a packet reserves a full 1,500-byte
slot. With FEC and both controls automatic, short packets also consume
receive queue space. From 64 KiB to below 128 KiB, each datagram costs
at least the configured MTU plus one eighth, capped at 1,500 bytes.
From 128 KiB to below 256 KiB, the minimum is half the MTU. This applies
to both the session and shared pacers. At 64 KiB to below 128 KiB,
after a batch costing at least half a bucket the session keeps at most
half a bucket of unused credit. At 128 KiB to below 256 KiB, the batch
cost plus the remaining credit is capped at one and a half buckets.
This limits catch-up bursts after a late wakeup without
discarding other sessions' shared credit. Byte counters still report actual
traffic. Large groups are sent in order in batches of up to 64 datagrams
(at most 96,000 bytes). A datagram always stays intact.

#### Fixed rates and shutdown on both endpoints

Explicit rates charge the actual bytes of each outgoing datagram, including
FEC parity and duplicate packets.

Closing a session cancels a pending rate-limit wait. The sender discards the
waiting batch and later queued packets without bypassing the limit. Packets
with available credit can still be flushed on close. A client that owns its
socket allows up to 100 ms for this final flush before closing the socket.
Closing one accepted session leaves the listener and other sessions active.

For a nonzero manual rate, an expiring retransmission timer also considers
the estimated time to send outstanding data and receive acknowledgments
from a similarly paced peer. This estimate includes framing and average
parity overhead. It is capped at 60 seconds from the last transmission.
It can delay timeout recovery for a real loss under a low rate cap.
With FEC, at least one group in flight and a smoothed RTT above 8 ms,
the first expiry can also use the current RTO and one group's estimated
send time. The allowance is limited to a quarter of the smoothed RTT
and 50 ms. This recheck adds at most 100 ms to the original base RTO.
The larger serialization estimate above still applies.

Before the first ACK, a compact manually paced burst of at least 16
segments can probe its final two segments at their original timeouts.
This requires no FEC or KCP congestion control, a peer window covering
the flight, an empty output queue and enough burst credit. Both tail
segments must carry at least half an MSS and their paced round trip
must exceed the base RTO. When only the ACKs are late, this can send
two extra datagrams. Both still pass through the normal rate limiter.

When cumulative ACKs retire half of a previously extended flight, the
sender rechecks the remaining bytes separately from later writes. On
the first transmission without FEC it allows one more outbound drain
and an ACK interval. For the last one or two segments it can instead
allow for reordering using the greater of two ACK ticks, the minimum
RTO and the observed RTT variation. This requires an open peer window,
an empty output queue and enough tokens for the tail, its retry and
pending refills. If an ACK exposes a pair before its first timeout
and the whole reordering allowance still fits, later writes leave
that timeout unchanged. The original base RTO and the rate limiter
still apply. With parity or on a retry it allows the longer of
a paced round trip and the segment's RTO. When later writes are queued,
an FEC sender also allows one smoothed RTT for repair. These checks only
shorten an extended deadline. Duplicate ACKs and later writes cannot
postpone a shortened deadline.
ACK-driven retries remain available. Setting the rate to zero clears
any extended deadlines.

Explicit rates range from `0` to `4294967295` bytes/s. For example,
`--ratelimit 1048576` specifies 1 MiB/s. Out-of-range positive values are
rejected. With `--pprof`, profiling is available only at `127.0.0.1:6060`.

#### Socket handling and integration tests

On Linux, a busy shared or overflowing listener can read ahead while the
previous batch is processed in order. This uses the existing receive buffers
and one additional worker per affected, owned UDP listener. Linux UDP
batch reads start with 64 descriptors from the existing pool. On owned
sockets a full 64- or 128-packet read triggers one nonblocking read of
the same size before decryption. A full read doubles the next batch up
to 256. A read using at most a quarter of the descriptors halves the
batch down to 64. This cannot recover packets lost before the first read.

If the first server update runs before the application sets the session
interval, the scheduler rechecks the default 100 ms delay once at 10 ms.
This lets a shorter interval take effect for the first ACK cycle.
Subsequent updates use the configured interval as usual.

To build and exercise both endpoints on loopback, run
`go test -mod=vendor -count=1 -tags=integration ./tests`. The CI jobs run the
native binaries on Linux, both Intel and Apple Silicon macOS, and an amd64
FreeBSD VM. The BSD tests also compare the buffer budget against the kernel's
socket options. Pull requests use the `macos-15` Apple Silicon pool.
Pushes to master and manual runs default to `macos-26`. A manual run
of **Source and Runtime Checks** can select either image on the same
revision. Both must report `darwin/arm64` and pass the same tests.
A queued or cancelled job provides no test result.

### Forward Error Correction

kcptun uses [Reed-Solomon Codes](https://en.wikipedia.org/wiki/Reed%E2%80%93Solomon_error_correction) to recover lost packets, which significantly improves data throughput on lossy networks.

You can configure the FEC parameters using the following flags:
- `--datashard, -ds`: Number of data shards (default: 10).
- `--parityshard, -ps`: Number of parity shards (default: 3).

**How it works:**

For every `datashard` packets sent, `parityshard` redundant packets are generated and sent. This allows the receiver to recover the original data even if up to `parityshard` packets are lost within the group of `datashard + parityshard` packets.

**Overhead:**

The bandwidth overhead can be calculated as: `parityshard / datashard`.
For the default setting (10 data, 3 parity), the overhead is 30%.

Shard counts must be nonnegative. When FEC is enabled, data and parity shard counts must total at most 256. Invalid settings are rejected at startup.

JSON configuration must be valid UTF-8. A UTF-16 surrogate escape needs
its matching partner. A parse failure reports the byte offset for an
unpaired surrogate without disclosing the value. Startup reports parse
errors on stderr and copies them to an explicit CLI `--log` file.

`--mtu` is limited to 1500 bytes and must leave at least 50 bytes after encryption and FEC overhead. With the default AES encryption and FEC, the minimum is 78 bytes. Invalid MTU settings are rejected instead of silently using the default.

**Configuration Guide:**

1. **AutoTune**: The receiver automatically detects and adapts to the sender's FEC parameters (DataShard/ParityShard), so you can adjust them on one side without restarting the other.
2. **Tuning**:
   - Increase `-parityshard` to improve reliability on highly lossy networks, at the cost of higher bandwidth usage.
   - Decrease `-parityshard` to reduce bandwidth overhead if the network quality is good.
3. **Disable FEC**: Set `--parityshard 0` to disable Forward Error Correction. This saves CPU and bandwidth but reduces reliability on unstable networks.

**Long-Distance Communication:**

In long-distance communication (e.g., cross-continent), the Round-Trip Time (RTT) is high. If a packet is lost, waiting for retransmission (RTO) incurs a significant latency penalty. FEC allows the receiver to reconstruct lost packets immediately without waiting for retransmission, making it highly effective for reducing latency in high-RTT environments.

![FEC](assets/FEC.png)

### DSCP

Differentiated Services (DiffServ) is a computer networking architecture that specifies a simple, scalable, and coarse-grained mechanism for classifying and managing network traffic and providing Quality of Service (QoS) on modern IP networks. DiffServ can, for example, be used to provide low-latency service to critical network traffic such as voice or streaming media while providing simple best-effort service to non-critical traffic such as web browsing or file transfers.

DiffServ uses a 6-bit differentiated services code point (DSCP) in the 8-bit differentiated services field (DS field) in the IP header for packet classification purposes. The DS field and ECN field replace the outdated IPv4 TOS field.

Set each side with `-dscp value` (0–63). Both IPv4 and IPv6 use the upper six bits and leave the lower two bits for ECN. Here are some [commonly used DSCP values](https://en.wikipedia.org/wiki/Differentiated_services#Commonly_used_DSCP_values).

### Cryptoanalysis

kcptun includes built-in packet encryption powered by various block encryption algorithms operating in [Cipher Feedback Mode](https://en.wikipedia.org/wiki/Block_cipher_mode_of_operation#Cipher_Feedback_(CFB)) or [AEAD](https://en.wikipedia.org/wiki/Authenticated_encryption). For each packet to be sent, the encryption process begins by encrypting a [nonce](https://en.wikipedia.org/wiki/Cryptographic_nonce) from the [system entropy](https://en.wikipedia.org/wiki//dev/random), ensuring that encrypting identical plaintexts never produces identical ciphertexts.

Packet contents are fully encrypted, including headers (FEC, KCP), checksums, and data. Note that regardless of which encryption method you use in your upper layer, if you disable kcptun encryption by specifying `-crypt none`, the transmission will be insecure because the header remains ***PLAINTEXT***, making it susceptible to tampering attacks such as manipulation of the *sliding window size*, *round-trip time*, *FEC properties*, and *checksums*. ```aes-128``` is recommended for minimal encryption since modern CPUs include [AES-NI](https://en.wikipedia.org/wiki/AES_instruction_set) instructions and perform even better than `salsa20` (see the table below).

**AEAD Support:**
Starting from v20251212, kcptun supports `aes-128-gcm`, which is an Authenticated Encryption with Associated Data (AEAD) algorithm. It provides both confidentiality and data integrity, effectively preventing ciphertext tampering.

Other possible attacks against kcptun include: 

- [Traffic analysis](https://en.wikipedia.org/wiki/Traffic_analysis) - data flow patterns may be identifiable during data exchange. This has been addressed by adapting [smux](https://github.com/xtaci/smux) to mix data streams. A perfect solution has not yet emerged; theoretically, shuffling/mixing messages across a larger-scale network may further address this issue. 

- [Replay attack](https://en.wikipedia.org/wiki/Replay_attack) - since asymmetric encryption has not been integrated into kcptun, replaying packets is theoretically possible. Therefore, upper layers should implement an asymmetric cryptosystem or a derived MAC to guarantee authenticity and prevent replay attacks (ensuring each message is processed exactly once). This can be addressed by signing requests with private keys or employing an HMAC-based mechanism following initial authentication.

Important:
1. `-crypt` and `-key` must be identical on both the KCP Client and KCP Server.
2. `-crypt xor` is insecure and vulnerable to [known-plaintext attacks](https://en.wikipedia.org/wiki/Known-plaintext_attack). Do not use this unless you fully understand the implications. (*Cryptanalysis note: any type of [counter mode](https://en.wikipedia.org/wiki/Block_cipher_mode_of_operation#Counter_(CTR)) is insecure for packet encryption due to shortened counter periods that lead to IV/nonce collisions.*)

Benchmarks for crypto algorithms supported by kcptun:

```
BenchmarkSM4-4                 	   50000	     32087 ns/op	  93.49 MB/s	       0 B/op	       0 allocs/op
BenchmarkAES128-4              	  500000	      3274 ns/op	 916.15 MB/s	       0 B/op	       0 allocs/op
BenchmarkAES192-4              	  500000	      3587 ns/op	 836.34 MB/s	       0 B/op	       0 allocs/op
BenchmarkAES256-4              	  300000	      3828 ns/op	 783.60 MB/s	       0 B/op	       0 allocs/op
BenchmarkTEA-4                 	  100000	     15359 ns/op	 195.32 MB/s	       0 B/op	       0 allocs/op
BenchmarkXOR-4                 	20000000	        90.2 ns/op	33249.02 MB/s	       0 B/op	       0 allocs/op
BenchmarkBlowfish-4            	   50000	     26885 ns/op	 111.58 MB/s	       0 B/op	       0 allocs/op
BenchmarkNone-4                	30000000	        45.8 ns/op	65557.11 MB/s	       0 B/op	       0 allocs/op
BenchmarkCast5-4               	   50000	     34370 ns/op	  87.29 MB/s	       0 B/op	       0 allocs/op
Benchmark3DES-4                	   10000	    117893 ns/op	  25.45 MB/s	       0 B/op	       0 allocs/op
BenchmarkTwofish-4             	   50000	     33477 ns/op	  89.61 MB/s	       0 B/op	       0 allocs/op
BenchmarkXTEA-4                	   30000	     45825 ns/op	  65.47 MB/s	       0 B/op	       0 allocs/op
BenchmarkSalsa20-4             	  500000	      3282 ns/op	 913.90 MB/s	       0 B/op	       0 allocs/op
```

Benchmark result from openssl

```
$ openssl speed -evp aes-128-cfb
Doing aes-128-cfb for 3s on 16 size blocks: 157794127 aes-128-cfb's in 2.98s
Doing aes-128-cfb for 3s on 64 size blocks: 39614018 aes-128-cfb's in 2.98s
Doing aes-128-cfb for 3s on 256 size blocks: 9971090 aes-128-cfb's in 2.99s
Doing aes-128-cfb for 3s on 1024 size blocks: 2510877 aes-128-cfb's in 2.99s
Doing aes-128-cfb for 3s on 8192 size blocks: 310865 aes-128-cfb's in 2.98s
OpenSSL 1.0.2p  14 Aug 2018
built on: reproducible build, date unspecified
options:bn(64,64) rc4(ptr,int) des(idx,cisc,16,int) aes(partial) idea(int) blowfish(idx)
compiler: clang -I. -I.. -I../include  -fPIC -fno-common -DOPENSSL_PIC -DOPENSSL_THREADS -D_REENTRANT -DDSO_DLFCN -DHAVE_DLFCN_H -arch x86_64 -O3 -DL_ENDIAN -Wall -DOPENSSL_IA32_SSE2 -DOPENSSL_BN_ASM_MONT -DOPENSSL_BN_ASM_MONT5 -DOPENSSL_BN_ASM_GF2m -DSHA1_ASM -DSHA256_ASM -DSHA512_ASM -DMD5_ASM -DAES_ASM -DVPAES_ASM -DBSAES_ASM -DWHIRLPOOL_ASM -DGHASH_ASM -DECP_NISTZ256_ASM
The 'numbers' are in 1000s of bytes per second processed.
type             16 bytes     64 bytes    256 bytes   1024 bytes   8192 bytes
aes-128-cfb     847216.79k   850770.86k   853712.05k   859912.39k   854565.80k
```

The encryption performance in kcptun is as fast as in openssl library(if not faster).

### Quantum Resistance
Quantum Resistance, also known as quantum-secure, post-quantum, or quantum-safe cryptography, refers to cryptographic algorithms that can withstand potential code-breaking attempts by quantum computers.
Starting with version v20240701, kcptun adopts [QPP](https://github.com/xtaci/qpp) based on [Kuang's Quantum Permutation Pad](https://epjquantumtechnology.springeropen.com/articles/10.1140/epjqt/s40507-022-00145-y) for quantum-resistant communication.

![da824f7919f70dd1dfa3be9d2302e4e0](https://github.com/xtaci/kcptun/assets/2346725/7894f5e3-6134-4582-a9fe-e78494d2e417)

To enable QPP in kcptun, set the following parameters:
```
   --QPP                Enable Quantum Permutation Pads (QPP)
   --QPPCount value     The prime number of pads to use for QPP. More pads provide greater encryption security. Each pad requires 256 bytes. (default: 61)
```
You can also specify
```json
     "qpp":true,
     "qpp-count":61,
```
in your client and server-side JSON configuration files. These two parameters must be identical on both sides.

1. To achieve **effective quantum resistance**, specify at least **211** bytes in the `-key` parameter and ensure `-QPPCount` is at least **7**.
2. Choose a prime `-QPPCount`. Composite counts, including odd values such as 9, produce a warning. Examples include
```101, 103, 107, 109, 113, 127, 131, 137, 139, 149, 151, 157, 163, 167, 173, 179, 181, 191, 193, 197, 199... ```

### Memory Control

Routers and mobile devices are susceptible to memory constraints. Setting the GOGC environment variable (e.g., GOGC=20) will cause the garbage collector to recycle memory more aggressively.
Reference: https://blog.golang.org/go15gc

Primary memory allocation is performed using a global buffer pool *xmit.Buf* in kcp-go. When bytes need to be allocated, they are obtained from this pool, and a *fixed-capacity* 1500-byte buffer (mtuLimit) is returned. The *rx queue*, *tx queue*, and *fec queue* all receive bytes from this pool and return them after use to prevent *unnecessary zeroing* of bytes. 
The pool mechanism maintains a *high watermark* for slice objects. These *in-flight* objects from the pool survive periodic garbage collection, while the pool retains the ability to return memory to the runtime when idle. The parameters `-sndwnd`, `-rcvwnd`, `-ds`, and `-ps` affect this *high watermark*; larger values result in greater memory consumption.

The `-smuxbuf` parameter also affects maximum memory consumption and maintains a delicate balance between *concurrency* and *resource usage*. You can increase this value (default 4MB) to boost concurrency if you have many clients to serve and a powerful server. Conversely, you can decrease this value to serve only 1-2 clients if you're running the program on an embedded SoC system with limited memory. (Note that the `-smuxbuf` value is not directly proportional to concurrency; testing is required.)

### Compression

kcptun has builtin snappy algorithms for compressing streams:

> Snappy is a compression/decompression library. It does not aim for maximum
> compression, or compatibility with any other compression library; instead,
> it aims for very high speeds and reasonable compression. For instance,
> compared to the fastest mode of zlib, Snappy is an order of magnitude faster
> for most inputs, but the resulting compressed files are anywhere from 20% to
> 100% bigger.

> Reference: http://google.github.io/snappy/

Compression can save bandwidth for **PLAINTEXT** data and is particularly useful for specific scenarios such as cross-datacenter replication. Compressing redologs in database management systems or Kafka-like message queues before transferring data streams across continents can significantly improve speed.

Compression is enabled by default. You can disable it by setting ```-nocomp``` on **BOTH** the KCP Client and KCP Server (the setting **MUST** be **IDENTICAL** on both sides).

### SNMP

```go
type Snmp struct {
    BytesSent        uint64 // bytes sent from upper level
    BytesReceived    uint64 // bytes received to upper level
    MaxConn          uint64 // max number of connections ever reached
    ActiveOpens      uint64 // accumulated active open connections
    PassiveOpens     uint64 // accumulated passive open connections
    CurrEstab        uint64 // current number of established connections
    InErrs           uint64 // UDP read errors reported from net.PacketConn
    InCsumErrors     uint64 // checksum errors from CRC32
    KCPInErrors      uint64 // packet input errors reported from KCP
    InPkts           uint64 // incoming packets count
    OutPkts          uint64 // outgoing packets count
    InSegs           uint64 // incoming KCP segments
    OutSegs          uint64 // outgoing KCP segments
    InBytes          uint64 // Accepted datagram bytes, including encryption overhead
    OutBytes         uint64 // UDP bytes sent
    RetransSegs      uint64 // accumulated retransmitted segments
    FastRetransSegs  uint64 // accumulated fast retransmitted segments
    EarlyRetransSegs uint64 // accumulated early retransmitted segments
    LostSegs         uint64 // number of segs inferred as lost
    RepeatSegs       uint64 // number of segs duplicated
    FECRecovered     uint64 // correct packets recovered from FEC
    FECErrs          uint64 // incorrect packets recovered from FEC
    FECParityShards  uint64 // FEC segments received
    UDPRecvDrops     uint64 // local UDP socket receive drops reported by Linux
    PostQueueDrops     uint64 // full local KCP post-processing queue
    AcceptQueueDrops   uint64 // full listener backlog
    ClientSlotDrops    uint64 // full client slot setup queue
    ClientPendingDrops uint64 // full global client setup queue
}
```

Sending a `SIGUSR1` signal to the KCP Client or KCP Server will dump SNMP information to the console, similar to `/proc/net/snmp`. You can use this information for fine-grained tuning.

Use `-snmplog ./snmp-20060102.csv -snmpperiod 60` for periodic snapshots.
If an existing CSV has an older header, new records go to the same filename
with `.v2` appended, or `.v3` if the previous sidecar also has an older
header. Compare successive samples from the same process.

- `UDPRecvDrops` aggregates Linux `SO_RXQ_OVFL` deltas across local UDP sockets.
  A later received packet carries the count. Drops just before a socket closes
  may be missing. Unsupported platforms, kernels and raw TCP provide no samples.
- `PostQueueDrops` counts packets discarded when the local KCP send
  post-processing queue fills, including best-effort out-of-band packets.
  KCP can retransmit lost data.
- `AcceptQueueDrops` counts first packets rejected by a full UDP listener
  backlog. `ClientSlotDrops` and `ClientPendingDrops` count local connections
  rejected during setup by the per-slot and global limits, respectively.
  These events are separate from packet loss on the path.
- `FECShardMin` is the oldest retained group ID in the most recently updated
  decoder, including sequence wrap. `RingBuffer*` shows the last session to
  flush each gauge. These gauges describe individual sessions.



## FAQ

### Q: Which parameters must be identical on both client and server?
A: The following parameters **MUST** be exactly the same on both client and server, otherwise the connection will fail:

- `--key` and `--crypt`
- `--QPP` and `--QPPCount`
- `--nocomp`
- `--smuxver`

### Q: How can I manually fine-tune KCP protocol parameters?
A: You can use `-mode manual` along with `-nodelay`, `-interval`, `-resend`, and `-nc` for advanced tuning. For example:

```
-mode manual -nodelay 1 -interval 20 -resend 2 -nc 1
```

Manual mode allows you to customize low-level KCP behavior. **Make sure you fully understand each parameter before changing them**, as improper settings may degrade performance or stability. See the [KCP protocol configuration documentation](https://github.com/skywind3000/kcp/blob/master/README.en.md#protocol-configuration) for details.

### Q: Are there example configuration files?
A: Yes, official example configuration files are provided for quick setup:

- [Client example](dist/local.json.example)
- [Server example](dist/server.json.example)

### Q: What is the difference between `crypt=none` and `crypt=null`?
A: Both options disable encryption, but they differ in protocol behavior:

- `crypt=none`: No encryption is applied, but a protocol header is still present. The packet format remains compatible with encrypted modes, but the content is plaintext. This helps with protocol compatibility.
- `crypt=null`: No encryption and no protocol header—data is transmitted in raw form without any cryptographic framing. This offers the highest performance but is the least secure and most easily identified.

In summary: `none` keeps the protocol header (plaintext payload), while `null` sends completely raw data (no header, no encryption).

### References

1. https://github.com/skywind3000/kcp -- KCP - A Fast and Reliable ARQ Protocol.
1. https://github.com/xtaci/kcp-go/ -- A Production-Grade Reliable-UDP Library for golang
1. https://github.com/klauspost/reedsolomon -- Reed-Solomon Erasure Coding in Go.
1. https://en.wikipedia.org/wiki/Differentiated_services -- DSCP.
1. http://google.github.io/snappy/ -- A fast compressor/decompressor.
1. https://www.backblaze.com/blog/reed-solomon/ -- Reed-Solomon Explained.
1. http://www.qualcomm.cn/products/raptorq -- RaptorQ Forward Error Correction Scheme for Object Delivery.
1. https://en.wikipedia.org/wiki/PBKDF2 -- Key stretching.
1. http://blog.appcanary.com/2016/encrypt-or-compress.html -- Should you encrypt or compress first?
1. https://github.com/hashicorp/yamux -- Connection multiplexing library.
1. https://tools.ietf.org/html/rfc6937 -- Proportional Rate Reduction for TCP.
1. https://tools.ietf.org/html/rfc5827 -- Early Retransmit for TCP and Stream Control Transmission Protocol (SCTP).
1. http://http2.github.io/ -- What is HTTP/2?
1. http://www.lartc.org/ -- Linux Advanced Routing & Traffic Control
1. https://en.wikipedia.org/wiki/Noisy-channel_coding_theorem -- Noisy channel coding theorem
1. https://zhuanlan.zhihu.com/p/53849089 -- kcptun开发小记

### Donation
Click [here](https://github.com/xtaci/xtaci/issues/2) to donate.


***（注意：kcptun没有任何社交网站的账号，请小心骗子。）***


### EOF forwarding and half-close

Both endpoints default to `--closewait 0`. An explicit positive value delays EOF
forwarding by that many seconds; it does not set an idle timeout. Old server
binaries defaulted to 30 seconds. Upgrade the VPS server and remove any explicit
`"closewait": 30` (or set it to `0`) to avoid retaining a dead TCP connection.
Upgrade both endpoints to include the smux and QPP half-close fixes.

The maintained smux fork in `internal/smux` keeps unread data until the caller
invokes `Close`, even when both directions have sent FIN. Both vendor and
module builds use the same transport code. Review [vendor notes](docs/vendor-notes.md)
before refreshing the remaining platform bindings.

Run the end-to-end regression suite with native binaries:

```sh
go build -mod=vendor -o /tmp/kcptun-client ./client
go build -mod=vendor -o /tmp/kcptun-server ./server
python3 tests/test_close_notification.py --client /tmp/kcptun-client --server /tmp/kcptun-server
```

### Publishing binaries

The release workflow builds all 15 supported targets, runs the Go race tests and
loopback tunnel regressions on linux/amd64, and publishes archives with SHA-256
checksums only after every build succeeds. Add `docs/releases/vYYYYMMDD.md`, then
push the matching `vYYYYMMDD` tag or `release/vYYYYMMDD` branch at the tested
commit. A release branch lets maintainers publish through GitHub integrations
which support branch updates. Existing tags and uploaded assets are not replaced.
Keep the Debian changelog and RPM Version aligned with the release notes.
Run `./dist/linux/check-version.sh vYYYYMMDD` before tagging. After the
archives are published, the same workflow calls the image build at the
same commit and tags it with the release version and `latest`. Manually
dispatching the binary workflow only builds artifacts. Manually dispatching
the image workflow publishes a commit-specific tag.

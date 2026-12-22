// The MIT License (MIT)
//
// # Copyright (c) 2016 xtaci
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package main

import (
	"crypto/sha1"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"sync"
	"time"

	"golang.org/x/crypto/pbkdf2"

	"github.com/fatih/color"
	"github.com/smithwhere/kcptun/std"
	"github.com/urfave/cli"
	kcp "github.com/xtaci/kcp-go/v5"
	"github.com/xtaci/qpp"
	"github.com/xtaci/smux"
	"github.com/xtaci/tcpraw"
)

const (
	// SALT is used as the PBKDF2 salt while deriving the shared session key.
	SALT = "kcp-go"
	// maxSmuxVer guards against negotiating unsupported smux protocol versions.
	maxSmuxVer = 2
)

func smuxVersionFlag() cli.IntFlag {
	return cli.IntFlag{
		Name:  "smuxver",
		Value: 1,
		Usage: "specify smux version, available 1,2",
	}
}

// VERSION is populated via build flags when packaging official binaries.
var VERSION = "SELFBUILD"

func main() {
	if VERSION == "SELFBUILD" {
		// Enable timestamps + file:line to simplify debugging self-built binaries.
		log.SetFlags(log.LstdFlags | log.Lshortfile)
	}

	myApp := cli.NewApp()
	myApp.Name = "kcptun"
	myApp.Usage = "server(with SMUX)"
	myApp.Version = VERSION
	myApp.Flags = []cli.Flag{
		cli.StringFlag{
			Name:  "listen,l",
			Value: ":29900",
			Usage: `kcp server listen address, eg: "IP:29900" for a single port, "IP:minport-maxport" for port range`,
		},
		cli.StringFlag{
			Name:  "target, t",
			Value: "127.0.0.1:12948",
			Usage: "target server address, or path/to/unix_socket",
		},
		cli.StringFlag{
			Name:   "key",
			Value:  "it's a secrect",
			Usage:  "pre-shared secret between client and server",
			EnvVar: "KCPTUN_KEY",
		},
		cli.StringFlag{
			Name:  "crypt",
			Value: "aes",
			Usage: "aes, aes-128, aes-128-gcm, aes-192, salsa20, blowfish, twofish, cast5, 3des, tea, xtea, xor, sm4, none, null",
		},
		cli.BoolFlag{
			Name:  "QPP",
			Usage: "enable Quantum Permutation Pads(QPP)",
		},
		cli.IntFlag{
			Name:  "QPPCount",
			Value: 61,
			Usage: "the prime number of pads to use for QPP: The more pads you use, the more secure the encryption. Each pad requires 256 bytes.",
		},

		cli.StringFlag{
			Name:  "mode",
			Value: "fast",
			Usage: "profiles: fast3, fast2, fast, normal, manual",
		},
		cli.IntFlag{
			Name:  "mtu",
			Value: 1350,
			Usage: "set maximum transmission unit for UDP packets",
		},
		cli.Int64Flag{
			Name:  "ratelimit",
			Value: 0,
			Usage: "set maximum outgoing speed (in bytes per second) for a single KCP connection, 0 to disable. Also known as packet pacing.",
		},
		cli.IntFlag{
			Name:  "sndwnd",
			Value: 1024,
			Usage: "set send window size(num of packets)",
		},
		cli.IntFlag{
			Name:  "rcvwnd",
			Value: 1024,
			Usage: "set receive window size(num of packets)",
		},
		cli.IntFlag{
			Name:  "datashard,ds",
			Value: 10,
			Usage: "set reed-solomon erasure coding - datashard",
		},
		cli.IntFlag{
			Name:  "parityshard,ps",
			Value: 3,
			Usage: "set reed-solomon erasure coding - parityshard",
		},
		cli.IntFlag{
			Name:  "dscp",
			Value: 0,
			Usage: "set DSCP(6bit)",
		},
		cli.BoolFlag{
			Name:  "nocomp",
			Usage: "disable compression",
		},
		cli.BoolFlag{
			Name:   "acknodelay",
			Usage:  "flush ack immediately when a packet is received",
			Hidden: true,
		},
		cli.IntFlag{
			Name:   "nodelay",
			Value:  0,
			Hidden: true,
		},
		cli.IntFlag{
			Name:   "interval",
			Value:  50,
			Hidden: true,
		},
		cli.IntFlag{
			Name:   "resend",
			Value:  0,
			Hidden: true,
		},
		cli.IntFlag{
			Name:   "nc",
			Value:  0,
			Hidden: true,
		},
		cli.IntFlag{
			Name:  "sockbuf",
			Value: 4194304, // default socket buffer size in bytes
			Usage: "per-socket buffer in bytes",
		},
		smuxVersionFlag(),
		cli.BoolFlag{
			Name:  "v1window",
			Usage: "negotiate per-stream flow control with compatible smux v1 peers",
		},
		cli.IntFlag{
			Name:  "reorderwait",
			Usage: "grace period for reordered ACKs in ms (0-20, 0 disables)",
		},
		cli.IntFlag{
			Name:  "smuxbuf",
			Value: 4194304,
			Usage: "the overall de-mux buffer in bytes",
		},
		cli.IntFlag{
			Name:  "framesize",
			Value: 8192,
			Usage: "smux max frame size",
		},
		cli.IntFlag{
			Name:  "streambuf",
			Value: 2097152,
			Usage: "per stream receive buffer in bytes, smux v2+",
		},
		cli.IntFlag{
			Name:  "keepalive",
			Value: 10, // NAT keepalive interval in seconds
			Usage: "seconds between heartbeats",
		},
		cli.IntFlag{
			Name:  "closewait",
			Value: 0,
			Usage: "seconds to delay forwarding EOF (0 forwards immediately)",
		},
		cli.StringFlag{
			Name:  "snmplog",
			Value: "",
			Usage: "collect snmp to file, aware of timeformat in golang, like: ./snmp-20060102.log",
		},
		cli.IntFlag{
			Name:  "snmpperiod",
			Value: 60,
			Usage: "snmp collect period, in seconds",
		},
		cli.BoolFlag{
			Name:  "pprof",
			Usage: "start profiling server on 127.0.0.1:6060",
		},
		cli.StringFlag{
			Name:  "log",
			Value: "",
			Usage: "specify a log file to output, default goes to stderr",
		},
		cli.BoolFlag{
			Name:  "quiet",
			Usage: "to suppress the 'stream open/close' messages",
		},
		cli.BoolFlag{
			Name:  "tcp",
			Usage: "to emulate a TCP connection(linux)",
		},
		cli.StringFlag{
			Name:  "c",
			Value: "", // when set, the referenced JSON file must exist on disk
			Usage: "config from json file, which will override the command from shell",
		},
	}
	myApp.Action = func(c *cli.Context) (runErr error) {
		config := Config{}
		config.Listen = c.String("listen")
		config.Target = c.String("target")
		config.Key = c.String("key")
		config.Crypt = c.String("crypt")
		config.Mode = c.String("mode")
		config.MTU = c.Int("mtu")
		config.RateLimit = c.Int64("ratelimit")
		config.SndWnd = c.Int("sndwnd")
		config.RcvWnd = c.Int("rcvwnd")
		config.DataShard = c.Int("datashard")
		config.ParityShard = c.Int("parityshard")
		config.DSCP = c.Int("dscp")
		config.NoComp = c.Bool("nocomp")
		config.AckNodelay = c.Bool("acknodelay")
		config.NoDelay = c.Int("nodelay")
		config.Interval = c.Int("interval")
		config.Resend = c.Int("resend")
		config.NoCongestion = c.Int("nc")
		config.SockBuf = c.Int("sockbuf")
		config.SmuxBuf = c.Int("smuxbuf")
		config.FrameSize = c.Int("framesize")
		config.StreamBuf = c.Int("streambuf")
		config.SmuxVer = c.Int("smuxver")
		config.V1Window = c.Bool("v1window")
		config.ReorderWait = c.Int("reorderwait")
		config.KeepAlive = c.Int("keepalive")
		config.Log = c.String("log")
		config.SnmpLog = c.String("snmplog")
		config.SnmpPeriod = c.Int("snmpperiod")
		config.Pprof = c.Bool("pprof")
		config.Quiet = c.Bool("quiet")
		config.TCP = c.Bool("tcp")
		config.QPP = c.Bool("QPP")
		config.QPPCount = c.Int("QPPCount")
		config.CloseWait = c.Int("closewait")

		if c.String("c") != "" {
			// Currently only JSON configuration files are supported.
			err := parseJSONConfig(&config, c.String("c"))
			checkError(err)
		}
		if config.Log != "" {
			finish, err := std.OpenLog(config.Log)
			if err != nil {
				return err
			}
			defer finish(&runErr)
		}
		_, streamErr := std.StreamNetwork(config.Target)
		if streamErr != nil {
			return fmt.Errorf("target: %w", streamErr)
		}
		checkError(std.ValidateCloseWait(config.CloseWait))
		checkError(std.ValidateSockBuf(config.SockBuf))
		checkError(std.ValidateWindows(config.SndWnd, config.RcvWnd))
		checkError(std.ValidateDSCP(config.DSCP))
		checkError(std.ValidateFECParams(config.DataShard, config.ParityShard))
		_, err := std.BuildSmuxConfig(config.SmuxVer, config.SmuxBuf, config.StreamBuf, config.FrameSize, config.KeepAlive)
		checkError(err)
		mp, err := std.ParseMultiPort(config.Listen)
		if err != nil {
			return fmt.Errorf("listen: %w", err)
		}
		warnListenerSocketBudget(mp, config.SockBuf)
		if config.QPP {
			_, err := std.ValidateQPPParams(config.QPPCount, config.Key)
			checkError(err)
		}

		checkError(std.ValidateRateLimit(config.RateLimit))
		checkError(std.ValidateSnmpPeriod(config.SnmpLog, config.SnmpPeriod))

		// Apply mode presets using the shared configuration helper.
		checkError(config.ResolveTransport())

		// Derive the shared session key from the pre-shared secret.
		log.Println("initiating key derivation")
		pass := pbkdf2.Key([]byte(config.Key), []byte(SALT), 4096, 32, sha1.New)
		log.Println("key derivation done")
		block, effectiveCrypt := std.SelectBlockCrypt(config.Crypt, pass)
		config.Crypt = effectiveCrypt
		checkError(std.ValidateMTU(config.MTU, block, config.DataShard, config.ParityShard))

		log.Println("version:", VERSION)
		log.Println("smux version:", config.SmuxVer)
		log.Println("target:", config.Target)
		log.Println("encryption:", config.Crypt)
		log.Println("QPP:", config.QPP)
		log.Println("QPP Count:", config.QPPCount)
		log.Println("nodelay parameters:", config.NoDelay, config.Interval, config.Resend, config.NoCongestion)
		log.Println("sndwnd:", config.SndWnd, "rcvwnd:", config.RcvWnd)
		log.Println("compression:", !config.NoComp)
		log.Println("mtu:", config.MTU)
		log.Println("ratelimit:", config.RateLimit)
		log.Println("datashard:", config.DataShard, "parityshard:", config.ParityShard)
		log.Println("acknodelay:", config.AckNodelay)
		log.Println("dscp:", config.DSCP)
		log.Println("sockbuf requested:", config.SockBuf)
		log.Println("smuxbuf:", config.SmuxBuf)
		log.Println("framesize:", config.FrameSize)
		log.Println("streambuf:", config.StreamBuf)
		log.Println("v1window offer:", config.V1Window, "reorderwait ms:", config.ReorderWait)
		log.Println("keepalive:", config.KeepAlive)
		log.Println("snmplog:", config.SnmpLog)
		log.Println("snmpperiod:", config.SnmpPeriod)
		log.Println("pprof:", config.Pprof)
		log.Println("quiet:", config.Quiet)
		log.Println("tcp:", config.TCP)

		if config.QPP {
			suggestions, err := std.ValidateQPPParams(config.QPPCount, config.Key)
			if err != nil {
				log.Fatal(err)
			}
			for _, msg := range suggestions {
				color.Red(msg)
			}
		}
		// Guard against negotiating unsupported smux protocol versions.
		if config.SmuxVer > maxSmuxVer {
			log.Fatal("unsupported smux version:", config.SmuxVer)
		}

		// Start the SNMP logger if the feature is enabled.
		go std.SnmpLogger(config.SnmpLog, config.SnmpPeriod)

		// Start the pprof server if the feature is enabled.
		if config.Pprof {
			go func() {
				if err := http.ListenAndServe("127.0.0.1:6060", nil); err != nil {
					log.Println("pprof server:", err)
				}
			}()
		}

		// Instantiate a shared QPP pad if the feature is enabled.
		var _Q_ *qpp.QuantumPermutationPad
		if config.QPP {
			_Q_ = qpp.NewQPP([]byte(config.Key), uint16(config.QPPCount))
		}

		// Spawn an accept loop per listener and track each goroutine via WaitGroup.
		var wg sync.WaitGroup
		// Reserve the listener slice up front. A port range can contain many
		// sockets, and repeated growth here only adds startup allocations.
		portCount := int(mp.MaxPort - mp.MinPort + 1)
		listenerCapacity := portCount
		if config.TCP {
			listenerCapacity *= 2
		}
		listeners := make([]io.Closer, 0, listenerCapacity)
		defer func() {
			if err := closeListeners(listeners); err != nil {
				log.Printf("listener cleanup: %v", err)
			}
			wg.Wait()
		}()
		listenerErrors := make(chan error, 1)
		startListener := func(lis *kcp.Listener) {
			wg.Add(1)
			go func() {
				err := serveListener(lis, _Q_, &config, &wg)
				select {
				case listenerErrors <- err:
				default:
				}
			}()
		}

		// Create listeners for every port inside the configured range.
		for port := mp.MinPort; port <= mp.MaxPort; port++ {
			listenAddr := fmt.Sprintf("%v:%v", mp.Host, port)
			if config.TCP { // optionally expose a tcpraw listener alongside UDP
				if conn, err := tcpraw.Listen("tcp", listenAddr); err == nil {
					listeners = append(listeners, conn)
					log.Printf("Listening on: %v/tcp", listenAddr)
					lis, err := kcp.ServeConn(block, config.DataShard, config.ParityShard, conn)
					if err != nil {
						return fmt.Errorf("tcp KCP listener %s: %w", listenAddr, err)
					}
					listeners = append(listeners, lis)
					if err := std.ConfigureSocketBuffers(lis, config.SockBuf); err != nil {
						log.Println("tcpraw buffers:", err)
					}
					startListener(lis)
				} else {
					return fmt.Errorf("tcp listener %s: %w", listenAddr, err)
				}
			}

			// Always stand up the UDP listener; this is the default transport.
			lis, err := kcp.ListenWithOptions(listenAddr, block, config.DataShard, config.ParityShard)
			if err != nil {
				return fmt.Errorf("udp listener %s: %w", listenAddr, err)
			}
			listeners = append(listeners, lis)
			if err := std.ConfigureSocketBuffers(lis, config.SockBuf); err != nil {
				return fmt.Errorf("configure UDP buffers on %s: %w", listenAddr, err)
			}
			log.Printf("Listening on: %v/udp", listenAddr)
			startListener(lis)
		}

		log.Println("listening on:", config.Listen)
		return <-listenerErrors
	}
	checkError(myApp.Run(os.Args))
}

// serveListener drains incoming KCP conversations from lis and dispatches each
// one to handleMux while keeping wg accounting balanced.
func serveListener(lis *kcp.Listener, _Q_ *qpp.QuantumPermutationPad, config *Config, wg *sync.WaitGroup) error {
	defer wg.Done()
	if config.DSCP != 0 {
		if err := lis.SetDSCP(config.DSCP); err != nil {
			log.Println("SetDSCP:", err)
		}
	}

	// Drain incoming KCP conversations, configure each one, and hand it off to
	// handleMux in a new goroutine so the listener keeps accepting.
	for {
		conn, err := lis.AcceptKCP()
		if err != nil {
			// Closing the other listeners during shutdown also wakes AcceptKCP.
			if !errors.Is(err, io.ErrClosedPipe) && !errors.Is(err, net.ErrClosed) {
				log.Printf("AcceptKCP on %v: %v", lis.Addr(), err)
			}
			// KCP stops its monitor and latches socket read errors. Retrying
			// AcceptKCP cannot recover this listener, even for a temporary error.
			return fmt.Errorf("listener %v: %w", lis.Addr(), err)
		}
		log.Println("remote address:", conn.RemoteAddr())
		conn.SetStreamMode(true)
		conn.SetWriteDelay(false)
		conn.SetNoDelay(config.NoDelay, config.Interval, config.Resend, config.NoCongestion)
		if !conn.SetMtu(config.MTU) {
			log.Printf("invalid MTU: %d", config.MTU)
			conn.Close()
			continue
		}
		conn.SetWindowSize(config.SndWnd, config.RcvWnd)
		conn.SetACKNoDelay(config.AckNodelay)
		conn.SetRateLimit(uint32(config.RateLimit))
		conn.SetReorderWait(uint16(config.ReorderWait))

		if config.NoComp {
			go handleMux(_Q_, conn, config)
		} else {
			go handleMux(_Q_, std.NewCompStream(conn), config)
		}
	}
}

// handleMux drives a single KCP session: it accepts smux streams and forwards
// each stream to the configured TCP or UNIX target.
func handleMux(_Q_ *qpp.QuantumPermutationPad, conn net.Conn, config *Config) {
	// Determine whether the upstream target is TCP or a UNIX socket path.
	network, err := std.StreamNetwork(config.Target)
	if err != nil {
		log.Println("target:", err)
		conn.Close()
		return
	}
	log.Println("smux version:", config.SmuxVer, "on connection:", conn.LocalAddr(), "->", conn.RemoteAddr())

	smuxConfig, err := std.BuildSmuxConfig(
		config.SmuxVer,
		config.SmuxBuf,
		config.StreamBuf,
		config.FrameSize,
		config.KeepAlive,
	)
	if err != nil {
		log.Println(err)
		conn.Close()
		return
	}

	smuxConfig.OfferV1Window = config.V1Window
	// Create the smux server session.
	mux, err := smux.Server(conn, smuxConfig)
	if err != nil {
		log.Println(err)
		conn.Close()
		return
	}
	defer mux.Close()

	// Accept and handle smux streams until the session terminates.
	for {
		stream, err := mux.AcceptStream()
		if err != nil {
			log.Println(err)
			return
		}

		go func(p1 *smux.Stream) {
			p2, err := net.DialTimeout(network, config.Target, 10*time.Second)

			if err != nil {
				log.Println(err)
				p1.Close()
				return
			}
			handleClient(_Q_, []byte(config.Key), p1, p2, config.Quiet, config.CloseWait)
		}(stream)
	}
}

// handleClient relays traffic between an smux stream and the upstream target
// while optionally wrapping the smux side with QPP for obfuscation.
func handleClient(_Q_ *qpp.QuantumPermutationPad, seed []byte, p1 *smux.Stream, p2 net.Conn, quiet bool, closeWait int) {
	logln := func(v ...any) {
		if !quiet {
			log.Println(v...)
		}
	}

	defer p1.Close()
	defer p2.Close()

	streamID := fmt.Sprintf("%v(%d)", p1.RemoteAddr(), p1.ID())
	logln("stream opened", "in:", streamID, "out:", p2.RemoteAddr())
	defer logln("stream closed", "in:", streamID, "out:", p2.RemoteAddr())

	var s1, s2 io.ReadWriteCloser = p1, p2
	// Optionally wrap the smux side with QPP obfuscation.
	if _Q_ != nil {
		// Replace the smux side with a QPP-wrapped port.
		s1 = std.NewQPPPort(p1, _Q_, seed)
	}

	// Begin piping data bidirectionally between the upstream and downstream ends.
	err1, err2 := std.Pipe(s1, s2, closeWait)

	// Report non-EOF errors so operators can diagnose failing streams.
	if err1 != nil && !errors.Is(err1, io.EOF) && !(quiet && errors.Is(err1, io.ErrClosedPipe)) {
		log.Println("pipe:", err1, "in:", streamID, "out:", p2.RemoteAddr())
	}
	if err2 != nil && !errors.Is(err2, io.EOF) && !(quiet && errors.Is(err2, io.ErrClosedPipe)) {
		log.Println("pipe:", err2, "in:", streamID, "out:", p2.RemoteAddr())
	}
}

// checkError logs the supplied fatal error and terminates the process.
func checkError(err error) {
	if err != nil {
		log.Printf("%+v\n", err)
		os.Exit(-1)
	}
}

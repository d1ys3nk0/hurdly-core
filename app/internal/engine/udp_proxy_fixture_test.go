package engine_test

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// udpProxyFixture is a loopback-only SOCKS5 upstream with one permitted origin.
// The TCP origin serves health requests; UDP echoes packets at the same address.
type udpProxyFixture struct {
	SOCKSAddress   string
	EchoAddress    string
	Associations   atomic.Int64
	Relayed        atomic.Int64
	controlTimeout atomic.Int64
	rejectTCP      atomic.Bool
	rejectUDP      atomic.Bool
	stunReplies    atomic.Bool
	mu             sync.Mutex
	stopped        bool
	listener       net.Listener
	active         map[net.Conn]struct{}
}

func startUDPProxyFixture(t *testing.T) *udpProxyFixture {
	t.Helper()
	origin, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = origin.Close() })
	echo, err := net.ListenPacket("udp4", origin.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = echo.Close() })
	proxy, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = proxy.Close() })
	f := &udpProxyFixture{SOCKSAddress: proxy.Addr().String(), EchoAddress: origin.Addr().String(), listener: proxy, active: make(map[net.Conn]struct{})}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })}
	go func() { _ = server.Serve(origin) }()
	t.Cleanup(func() { _ = server.Close() })
	go func() {
		b := make([]byte, 65535)
		for {
			n, addr, err := echo.ReadFrom(b)
			if err != nil {
				return
			}
			if f.stunReplies.Load() && n == 20 && binary.BigEndian.Uint32(b[4:8]) == 0x2112a442 {
				binary.BigEndian.PutUint16(b, 0x0101)
				binary.BigEndian.PutUint16(b[2:], 12)
				n += copy(b[n:], []byte{0, 0x20, 0, 8, 0, 1, 0x2c, 0xbb, 0x5e, 0x12, 0xa4, 0x43})
			}
			_, _ = echo.WriteTo(b[:n], addr)
		}
	}()
	go func() {
		for {
			c, err := proxy.Accept()
			if err != nil {
				return
			}
			go f.serveTracked(c)
		}
	}()
	return f
}

func (f *udpProxyFixture) stop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stopped {
		return
	}
	f.stopped = true
	_ = f.listener.Close()
	for c := range f.active {
		_ = c.Close()
	}
}

func (f *udpProxyFixture) serveTracked(c net.Conn) {
	f.mu.Lock()
	if f.stopped {
		f.mu.Unlock()
		_ = c.Close()
		return
	}
	f.active[c] = struct{}{}
	f.mu.Unlock()
	defer func() { f.mu.Lock(); delete(f.active, c); f.mu.Unlock() }()
	f.serve(c)
}

func (f *udpProxyFixture) serve(c net.Conn) {
	defer c.Close()
	// Close idle connections so failed tests cannot retain goroutines indefinitely.
	timeout := time.Duration(f.controlTimeout.Load())
	if timeout == 0 {
		timeout = 30 * time.Second
	}
	_ = c.SetDeadline(time.Now().Add(timeout))
	var greeting [2]byte
	if _, err := io.ReadFull(c, greeting[:]); err != nil || greeting[0] != 5 {
		return
	}
	methods := make([]byte, int(greeting[1]))
	if _, err := io.ReadFull(c, methods); err != nil {
		return
	}
	noAuth := false
	for _, m := range methods {
		if m == 0 {
			noAuth = true
		}
	}
	if !noAuth {
		_, _ = c.Write([]byte{5, 0xff})
		return
	}
	if _, err := c.Write([]byte{5, 0}); err != nil {
		return
	}
	var request [4]byte
	if _, err := io.ReadFull(c, request[:]); err != nil || request[0] != 5 || request[2] != 0 {
		return
	}
	address, err := readFixtureSOCKSAddress(c, request[3])
	if err != nil {
		return
	}
	switch request[1] {
	case 1:
		if f.rejectTCP.Load() || address != f.EchoAddress {
			return
		}
		upstream, err := net.DialTimeout("tcp4", f.EchoAddress, time.Second)
		if err != nil {
			return
		}
		defer upstream.Close()
		if _, err = c.Write([]byte{5, 0, 0, 1, 127, 0, 0, 1, 0, 0}); err != nil {
			return
		}
		go func() { _, _ = io.Copy(upstream, c); _ = upstream.Close() }()
		_, _ = io.Copy(c, upstream)
	case 3:
		if f.rejectUDP.Load() {
			return
		}
		relay, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			return
		}
		defer relay.Close()
		port := relay.LocalAddr().(*net.UDPAddr).Port
		if _, err = c.Write([]byte{5, 0, 0, 1, 127, 0, 0, 1, byte(port >> 8), byte(port)}); err != nil {
			return
		}
		f.Associations.Add(1)
		go f.relay(relay)
		_, _ = io.Copy(io.Discard, c)
	}
}

func readFixtureSOCKSAddress(r io.Reader, atyp byte) (string, error) {
	var host string
	switch atyp {
	case 1:
		var ip [4]byte
		if _, err := io.ReadFull(r, ip[:]); err != nil {
			return "", err
		}
		host = net.IP(ip[:]).String()
	case 4:
		var ip [16]byte
		if _, err := io.ReadFull(r, ip[:]); err != nil {
			return "", err
		}
		host = net.IP(ip[:]).String()
	case 3:
		var size [1]byte
		if _, err := io.ReadFull(r, size[:]); err != nil {
			return "", err
		}
		name := make([]byte, int(size[0]))
		if _, err := io.ReadFull(r, name); err != nil {
			return "", err
		}
		host = string(name)
	default:
		return "", io.ErrUnexpectedEOF
	}
	var port [2]byte
	if _, err := io.ReadFull(r, port[:]); err != nil {
		return "", err
	}
	return net.JoinHostPort(host, fmtFixturePort(binary.BigEndian.Uint16(port[:]))), nil
}

func fmtFixturePort(port uint16) string { return strconv.Itoa(int(port)) }

func (f *udpProxyFixture) relay(relay net.PacketConn) {
	b := make([]byte, 65535)
	for {
		n, client, err := relay.ReadFrom(b)
		if err != nil {
			return
		}
		if n < 10 || b[0] != 0 || b[1] != 0 || b[2] != 0 || b[3] != 1 {
			continue
		}
		target := net.JoinHostPort(net.IP(b[4:8]).String(), fmtFixturePort(binary.BigEndian.Uint16(b[8:10])))
		if target != f.EchoAddress {
			continue
		}
		upstream, err := net.DialTimeout("udp4", target, time.Second)
		if err != nil {
			continue
		}
		_ = upstream.SetDeadline(time.Now().Add(time.Second))
		_, err = upstream.Write(b[10:n])
		if err == nil {
			var response [65535]byte
			copy(response[:10], b[:10])
			var received int
			received, err = upstream.Read(response[10:])
			if err == nil {
				f.Relayed.Add(1)
				_, _ = relay.WriteTo(response[:10+received], client)
			}
		}
		_ = upstream.Close()
	}
}

func TestUDPProxyFixture(t *testing.T) {
	f := startUDPProxyFixture(t)
	health, err := net.DialTimeout("tcp4", f.SOCKSAddress, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer health.Close()
	_ = health.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err = health.Write([]byte{5, 1, 0}); err != nil {
		t.Fatal(err)
	}
	var method [2]byte
	if _, err = io.ReadFull(health, method[:]); err != nil || method != [2]byte{5, 0} {
		t.Fatalf("health greeting: %v %v", method, err)
	}
	healthTarget, err := net.ResolveTCPAddr("tcp4", f.EchoAddress)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = health.Write([]byte{5, 1, 0, 1, 127, 0, 0, 1, byte(healthTarget.Port >> 8), byte(healthTarget.Port)}); err != nil {
		t.Fatal(err)
	}
	var connected [10]byte
	if _, err = io.ReadFull(health, connected[:]); err != nil || connected[1] != 0 {
		t.Fatalf("connect: %v %v", connected, err)
	}
	if _, err = io.WriteString(health, "GET / HTTP/1.0\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(health), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("health: %s %q %v", response.Status, body, err)
	}
	c, err := net.DialTimeout("tcp4", f.SOCKSAddress, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err = c.Write([]byte{5, 1, 0}); err != nil {
		t.Fatal(err)
	}
	var auth [2]byte
	if _, err = io.ReadFull(c, auth[:]); err != nil || auth != [2]byte{5, 0} {
		t.Fatalf("greeting: %v %v", auth, err)
	}
	if _, err = c.Write([]byte{5, 3, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	var reply [10]byte
	if _, err = io.ReadFull(c, reply[:]); err != nil || reply[1] != 0 {
		t.Fatalf("associate: %v %v", reply, err)
	}
	relay := &net.UDPAddr{IP: net.IP(reply[4:8]), Port: int(binary.BigEndian.Uint16(reply[8:]))}
	u, err := net.DialUDP("udp4", nil, relay)
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	_ = u.SetDeadline(time.Now().Add(time.Second))
	target, err := net.ResolveUDPAddr("udp4", f.EchoAddress)
	if err != nil {
		t.Fatal(err)
	}
	packet := []byte{0, 0, 0, 1, 127, 0, 0, 1, byte(target.Port >> 8), byte(target.Port), 'o', 'k'}
	if _, err = u.Write(packet); err != nil {
		t.Fatal(err)
	}
	var got [32]byte
	n, err := u.Read(got[:])
	if err != nil || n < 10 || string(got[10:n]) != "ok" {
		t.Fatalf("echo: %q %v", got[:n], err)
	}
	if f.Associations.Load() != 1 || f.Relayed.Load() != 1 {
		t.Fatalf("counters: %d %d", f.Associations.Load(), f.Relayed.Load())
	}
}

// startAdditionalUDPProxy shares an existing controlled origin with a second exit.
func startAdditionalUDPProxy(t *testing.T, origin string) *udpProxyFixture {
	t.Helper()
	proxy, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = proxy.Close() })
	f := &udpProxyFixture{SOCKSAddress: proxy.Addr().String(), EchoAddress: origin, listener: proxy, active: make(map[net.Conn]struct{})}
	go func() {
		for {
			c, e := proxy.Accept()
			if e != nil {
				return
			}
			go f.serveTracked(c)
		}
	}()
	return f
}

func TestUDPProxyFixtureStopClosesAssociation(t *testing.T) {
	f := startUDPProxyFixture(t)
	f.controlTimeout.Store(int64(90 * time.Second))
	c, err := net.DialTimeout("tcp4", f.SOCKSAddress, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(time.Second))
	if _, err = c.Write([]byte{5, 1, 0}); err != nil {
		t.Fatal(err)
	}
	var greeting [2]byte
	if _, err = io.ReadFull(c, greeting[:]); err != nil || greeting != [2]byte{5, 0} {
		t.Fatalf("greeting: %v %v", greeting, err)
	}
	if _, err = c.Write([]byte{5, 3, 0, 1, 0, 0, 0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	var response [10]byte
	if _, err = io.ReadFull(c, response[:]); err != nil || response[1] != 0 {
		t.Fatalf("associate: %v %v", response, err)
	}
	f.stop()
	f.stop()
	if _, err = c.Read(response[:]); err == nil {
		t.Fatal("control survived stop")
	}
}

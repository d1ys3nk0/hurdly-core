package engine_test

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// udpProxyFixture is a loopback-only SOCKS5 upstream with one permitted origin.
// The TCP origin serves health requests; UDP echoes packets at the same address.
type udpProxyFixture struct {
	SOCKSAddress string
	EchoAddress  string
	Associations atomic.Int64
	Relayed      atomic.Int64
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
	f := &udpProxyFixture{SOCKSAddress: proxy.Addr().String(), EchoAddress: origin.Addr().String()}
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
			_, _ = echo.WriteTo(b[:n], addr)
		}
	}()
	go func() {
		for {
			c, err := proxy.Accept()
			if err != nil {
				return
			}
			go f.serve(c)
		}
	}()
	return f
}

func (f *udpProxyFixture) serve(c net.Conn) {
	defer c.Close()
	// Close idle connections so failed tests cannot retain goroutines indefinitely.
	_ = c.SetDeadline(time.Now().Add(30 * time.Second))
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
		if address != f.EchoAddress {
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
	f := &udpProxyFixture{SOCKSAddress: proxy.Addr().String(), EchoAddress: origin}
	go func() {
		for {
			c, e := proxy.Accept()
			if e != nil {
				return
			}
			go f.serve(c)
		}
	}()
	return f
}

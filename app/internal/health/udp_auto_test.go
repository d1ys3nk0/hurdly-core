package health

import (
	"context"
	"encoding/binary"
	"net"
	"testing"
	"time"

	"golang.org/x/net/dns/dnsmessage"
)

func TestAutoSTUNQualificationMatchesTransaction(t *testing.T) {
	sock, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sock.Close()
	go func() {
		b := make([]byte, 512)
		for {
			n, addr, e := sock.ReadFrom(b)
			if e != nil {
				return
			}
			if n != 20 {
				continue
			}
			reply := stunSuccess(b[:n])
			_, _ = sock.WriteTo(reply, addr)
		}
	}()
	p := Profile{Name: "fixture", Rounds: 3, Successes: 2, UDP: &UDPProbe{Mode: "auto", Strategies: []string{"stun"}, Providers: []UDPProvider{{ID: "local", Method: "stun", Address: sock.LocalAddr().String()}}, Timeout: time.Second, Rounds: 3, Successes: 2}}
	d, err := new(Monitor).EvaluateUDP(context.Background(), NewDirectReference(), p)
	if err != nil || !d.UDPAvailable || len(d.UDPResults) != 3 {
		t.Fatalf("decision=%+v err=%v", d, err)
	}

	t.Run("switch from unreachable provider", func(t *testing.T) {
		offline, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer offline.Close()
		p.UDP.Providers = append([]UDPProvider{{ID: "offline", Method: "stun", Address: offline.LocalAddr().String()}}, p.UDP.Providers...)
		p.UDP.Timeout = 50 * time.Millisecond
		d, err := new(Monitor).EvaluateUDP(context.Background(), NewDirectReference(), p)
		if err != nil || !d.UDPAvailable || len(d.UDPResults) != 4 || d.UDPResults[0].Provider != "offline" || d.UDPResults[0].OK {
			t.Fatalf("failed to switch providers: decision=%+v err=%v", d, err)
		}
		for _, m := range d.UDPResults[1:] {
			if m.Provider != "local" || !m.OK {
				t.Fatalf("unexpected probe after switching providers: %+v", m)
			}
		}
	})
}

func TestSTUNRejectsMismatchedAndMalformedResponses(t *testing.T) {
	for _, test := range []struct {
		name   string
		modify func([]byte) []byte
	}{
		{"transaction", func(b []byte) []byte { b[8] ^= 1; return b }},
		{"type", func(b []byte) []byte { b[1] = 0x11; return b }},
		{"length", func(b []byte) []byte { b[3] = 4; return b }},
		{"missing mapped address", func(b []byte) []byte { b[3] = 0; return b[:20] }},
	} {
		t.Run(test.name, func(t *testing.T) {
			sock, err := net.ListenPacket("udp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer sock.Close()
			go func() {
				b := make([]byte, 512)
				for {
					n, addr, err := sock.ReadFrom(b)
					if err != nil {
						return
					}
					response := stunSuccess(b[:n])
					_, _ = sock.WriteTo(test.modify(response), addr)
				}
			}()
			p := Profile{Name: "fixture", UDP: &UDPProbe{Mode: "auto", Strategies: []string{"stun"}, Providers: []UDPProvider{{ID: "test", Method: "stun", Address: sock.LocalAddr().String()}}, Timeout: time.Second}}
			d, err := new(Monitor).EvaluateUDP(context.Background(), NewDirectReference(), p)
			if err != nil || d.UDPAvailable {
				t.Fatalf("decision=%+v err=%v", d, err)
			}
		})
	}
}

func TestUDPHostnameCannotUseDirectReference(t *testing.T) {
	p := Profile{Name: "fixture", UDP: &UDPProbe{Mode: "auto", Strategies: []string{"stun"}, Providers: []UDPProvider{{ID: "test", Method: "stun", Address: "example.com:3478"}}, Timeout: time.Second}}
	d, err := new(Monitor).EvaluateUDP(context.Background(), NewDirectReference(), p)
	if err != nil || d.UDPAvailable || len(d.UDPResults) != 3 || d.UDPResults[0].OK {
		t.Fatalf("decision=%+v err=%v", d, err)
	}
}

func TestDNSOnlyQualifiesMatchingResponses(t *testing.T) {
	sock, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sock.Close()
	go func() {
		b := make([]byte, 512)
		for {
			n, addr, err := sock.ReadFrom(b)
			if err != nil {
				return
			}
			var message dnsmessage.Message
			if message.Unpack(b[:n]) != nil {
				continue
			}
			message.Header.Response = true
			response, err := message.Pack()
			if err == nil {
				_, _ = sock.WriteTo(response, addr)
			}
		}
	}()
	p := Profile{Name: "fixture", UDP: &UDPProbe{Mode: "auto", Strategies: []string{"dns"}, Providers: []UDPProvider{{ID: "test", Method: "dns", Address: sock.LocalAddr().String()}}, Timeout: time.Second}}
	d, err := new(Monitor).EvaluateUDP(context.Background(), NewDirectReference(), p)
	if err != nil || !d.UDPAvailable || len(d.UDPResults) != 3 {
		t.Fatalf("decision=%+v err=%v", d, err)
	}
}

func stunSuccess(request []byte) []byte {
	reply := append(append([]byte(nil), request...), 0, 0x20, 0, 8, 0, 1, 0x2c, 0xbb, 0x5e, 0x12, 0xa4, 0x43)
	binary.BigEndian.PutUint16(reply, 0x0101)
	binary.BigEndian.PutUint16(reply[2:], 12)
	return reply
}

package health

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"golang.org/x/net/dns/dnsmessage"
)

// UDPProvider identifies an endpoint used for one automatic probe strategy.
type UDPProvider struct {
	ID      string
	Method  string
	Address string
}

// DefaultUDPProviders returns the built-in providers for the selected strategies.
func DefaultUDPProviders(strategies []string) []UDPProvider {
	if len(strategies) == 0 {
		strategies = []string{"stun", "dns"}
	}
	var providers []UDPProvider
	for _, method := range strategies {
		switch method {
		case "stun":
			providers = append(providers, UDPProvider{ID: "cloudflare-stun", Method: "stun", Address: "stun.cloudflare.com:3478"})
		case "dns":
			providers = append(providers,
				UDPProvider{ID: "cloudflare-dns", Method: "dns", Address: "1.1.1.1:53"},
				UDPProvider{ID: "google-dns", Method: "dns", Address: "8.8.8.8:53"},
			)
		}
	}
	return providers
}

// UDPMeasurement contains one actual network request, including unsuccessful requests.
type UDPMeasurement struct {
	Provider string
	Method   string
	Measurement
}

func (p *UDPProbe) QualificationMethod() string {
	if p.Mode != "auto" {
		return "echo"
	}
	if len(p.Strategies) == 1 && p.Strategies[0] == "dns" {
		return "dns"
	}
	return "stun"
}

func (p *UDPProbe) EffectiveInterval() time.Duration {
	if p.Interval == 0 {
		return 300 * time.Second
	}
	return p.Interval
}

func (p *UDPProbe) rounds() (int, int) {
	rounds, successes := p.Rounds, p.Successes
	if rounds == 0 {
		rounds = 3
	}
	if successes == 0 {
		successes = 2
	}
	return rounds, successes
}

func validateUDPProbe(p *UDPProbe) error {
	if p.Timeout <= 0 || p.Timeout > 10*time.Minute {
		return errors.New("invalid UDP probe timeout")
	}
	if p.Mode == "" || p.Mode == "echo" {
		host, port, err := net.SplitHostPort(p.Address)
		number, portErr := strconv.Atoi(port)
		if err != nil || host == "" || portErr != nil || number < 1 || number > 65535 || len(p.Request) == 0 || len(p.Request) > 1024 || len(p.Expected) == 0 || len(p.Expected) > 1024 {
			return errors.New("invalid UDP probe")
		}
		return nil
	}
	if p.Mode != "auto" || p.Interval < 0 || p.Interval > 24*time.Hour {
		return errors.New("invalid UDP auto probe")
	}
	rounds, successes := p.rounds()
	if rounds < 1 || rounds > 100 || successes < 1 || successes > rounds {
		return errors.New("invalid UDP auto threshold")
	}
	methods := map[string]bool{}
	if len(p.Strategies) == 0 {
		methods["dns"], methods["stun"] = true, true
	}
	for _, method := range p.Strategies {
		if (method != "dns" && method != "stun") || methods[method] {
			return errors.New("invalid UDP strategy")
		}
		methods[method] = true
	}
	if len(p.Providers) == 0 || len(p.Providers) > 16 {
		return errors.New("invalid UDP providers")
	}
	ids := map[string]bool{}
	available := map[string]bool{}
	for _, provider := range p.Providers {
		host, port, err := net.SplitHostPort(provider.Address)
		n, portErr := strconv.Atoi(port)
		if provider.ID == "" || ids[provider.ID] || !methods[provider.Method] || err != nil || (provider.Method == "dns" && net.ParseIP(host) == nil) || host == "" || portErr != nil || n < 1 || n > 65535 {
			return errors.New("invalid UDP provider")
		}
		ids[provider.ID], available[provider.Method] = true, true
	}
	for method := range methods {
		if !available[method] {
			return fmt.Errorf("missing UDP %s provider", method)
		}
	}
	return nil
}

// EvaluateUDP measures only the candidate route; it never uses policy fallback.
func (m *Monitor) EvaluateUDP(ctx context.Context, route *Route, p Profile) (Decision, error) {
	if route == nil || route.outbound == nil || p.UDP == nil {
		return Decision{}, errors.New("invalid UDP profile or route")
	}
	probe := p.UDP
	if err := validateUDPProbe(probe); err != nil {
		return Decision{}, err
	}
	d := Decision{}
	if probe.Mode != "auto" {
		if p.Rounds < 1 || p.Successes < 1 || p.Successes > p.Rounds {
			return d, errors.New("invalid UDP threshold")
		}
		successes := 0
		for i := 0; i < p.Rounds; i++ {
			start := time.Now()
			err := route.UDP(ctx, probe.Address, []byte(probe.Request), []byte(probe.Expected), probe.Timeout)
			d.UDPResults = append(d.UDPResults, UDPMeasurement{Method: "echo", Measurement: Measurement{OK: err == nil, Duration: time.Since(start), At: start, Err: err}})
			if err == nil {
				successes++
			}
			if ctx.Err() != nil {
				return Decision{}, ctx.Err()
			}
		}
		d.UDPAvailable = successes >= p.Successes
		return d, nil
	}
	rounds, threshold := probe.rounds()
	qualifier := probe.QualificationMethod()
	methods := []string{qualifier}
	if len(probe.Strategies) != 1 {
		methods = append(methods, "dns")
	}
	for _, method := range methods {
		var providers []UDPProvider
		for _, provider := range probe.Providers {
			if provider.Method == method {
				providers = append(providers, provider)
			}
		}
		successes := 0
		failed := make(map[string]bool)
		for round := 0; round < rounds; round++ {
			// Reuse responsive alternates on subsequent rounds. An endpoint can
			// be retried when every preferred endpoint fails in a later round.
			ordered := make([]UDPProvider, 0, len(providers))
			for _, retry := range []bool{false, true} {
				for offset := range providers {
					provider := providers[(round+offset)%len(providers)]
					if failed[provider.ID] == retry {
						ordered = append(ordered, provider)
					}
				}
			}
			for _, provider := range ordered {
				if ctx.Err() != nil {
					return d, ctx.Err()
				}
				start := time.Now()
				err := route.autoUDP(ctx, provider, probe.Timeout)
				d.UDPResults = append(d.UDPResults, UDPMeasurement{Provider: provider.ID, Method: method, Measurement: Measurement{OK: err == nil, Duration: time.Since(start), At: start, Err: err}})
				failed[provider.ID] = err != nil
				if err == nil {
					successes++
					if method == qualifier && successes >= threshold {
						d.UDPAvailable = true
					}
					break
				}
				if ctx.Err() != nil {
					return d, ctx.Err()
				}
			}
		}
	}
	return d, nil
}

func (r *Route) autoUDP(ctx context.Context, provider UDPProvider, timeout time.Duration) error {
	var request []byte
	var check func([]byte) error
	if provider.Method == "stun" {
		request = make([]byte, 20)
		binary.BigEndian.PutUint16(request, 1)
		binary.BigEndian.PutUint32(request[4:], 0x2112a442)
		if _, err := rand.Read(request[8:]); err != nil {
			return err
		}
		check = func(reply []byte) error {
			if len(reply) < 20 || binary.BigEndian.Uint16(reply) != 0x0101 || binary.BigEndian.Uint32(reply[4:]) != 0x2112a442 || string(reply[8:20]) != string(request[8:20]) || int(binary.BigEndian.Uint16(reply[2:])) != len(reply)-20 || (len(reply)-20)%4 != 0 {
				return errors.New("invalid STUN response")
			}
			mapped := false
			for pos := 20; pos < len(reply); {
				if pos+4 > len(reply) {
					return errors.New("invalid STUN attribute")
				}
				typ := binary.BigEndian.Uint16(reply[pos:])
				size := int(binary.BigEndian.Uint16(reply[pos+2:]))
				start := pos + 4
				pos = start + ((size + 3) &^ 3)
				if pos > len(reply) {
					return errors.New("invalid STUN attribute")
				}
				if typ == 0x0020 {
					if size < 2 || !(size == 8 && reply[start+1] == 1 || size == 20 && reply[start+1] == 2) {
						return errors.New("invalid STUN mapped address")
					}
					mapped = true
				}
			}
			if !mapped {
				return errors.New("missing STUN mapped address")
			}
			return nil
		}
	} else {
		var id [2]byte
		if _, err := rand.Read(id[:]); err != nil {
			return err
		}
		question := dnsmessage.Question{Name: dnsmessage.MustNewName("example.com."), Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET}
		message := dnsmessage.Message{Header: dnsmessage.Header{ID: binary.BigEndian.Uint16(id[:]), RecursionDesired: true}, Questions: []dnsmessage.Question{question}}
		var err error
		request, err = message.Pack()
		if err != nil {
			return err
		}
		check = func(reply []byte) error {
			var message dnsmessage.Message
			if err := message.Unpack(reply); err != nil {
				return err
			}
			if !message.Header.Response || message.Header.ID != binary.BigEndian.Uint16(id[:]) || message.Header.OpCode != 0 || message.Header.Truncated || message.Header.RCode != dnsmessage.RCodeSuccess || len(message.Questions) != 1 || message.Questions[0] != question {
				return errors.New("invalid DNS response")
			}
			return nil
		}
	}
	host, _, _ := net.SplitHostPort(provider.Address)
	if net.ParseIP(host) == nil {
		switch r.outbound.Type() {
		case "socks", "vless", "hysteria2":
		default:
			return errors.New("candidate cannot resolve UDP target remotely")
		}
	}
	return r.exchangeUDP(ctx, provider.Address, request, timeout, check)
}

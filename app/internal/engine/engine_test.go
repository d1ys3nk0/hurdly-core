package engine

import (
	"context"
	"testing"
)

func TestInvalidConfiguration(t *testing.T) {
	if instance, err := Start(context.Background(), []byte(`{"inbounds":[{"type":"not-a-protocol"}]}`)); err == nil {
		instance.Close()
		t.Fatal("invalid inbound accepted")
	}
}

func TestRequiredFeatures(t *testing.T) {
	tests := []struct{ name, config string }{
		{"tun", `{"inbounds":[{"type":"tun","address":["172.19.0.1/30"]}]}`},
		{"http", `{"inbounds":[{"type":"http","listen":"127.0.0.1","listen_port":0}]}`},
		{"socks", `{"inbounds":[{"type":"socks","listen":"127.0.0.1","listen_port":0}]}`},
		{"hysteria2", `{"outbounds":[{"type":"hysteria2","server":"127.0.0.1","server_port":443,"tls":{"enabled":true,"server_name":"localhost"}}]}`},
		{"vless-reality", `{"outbounds":[{"type":"vless","server":"127.0.0.1","server_port":443,"uuid":"00000000-0000-0000-0000-000000000001","tls":{"enabled":true,"server_name":"localhost","utls":{"enabled":true,"fingerprint":"chrome"},"reality":{"enabled":true,"public_key":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}}}]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// TUN cannot be opened in an unprivileged test; construction still exercises registration.
			err := Check([]byte(tt.config))
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestStartShutdownRestart(t *testing.T) {
	config := []byte(`{"log":{"disabled":true},"inbounds":[{"type":"http","listen":"127.0.0.1","listen_port":0}]}`)
	for i := 0; i < 2; i++ {
		instance, err := Start(context.Background(), config)
		if err != nil {
			t.Fatalf("start %d: %v", i, err)
		}
		if err := instance.Close(); err != nil {
			t.Fatalf("close %d: %v", i, err)
		}
	}
}

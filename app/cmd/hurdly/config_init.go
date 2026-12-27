package main

import (
	"errors"
	"fmt"
	"io"
)

const udpConfigTemplate = `{
  "sources": [{"name": "subscription", "path": "secrets/nodes.json"}],
  "health_profiles": [{
    "name": "standard", "rounds": 3, "successes": 2,
    "targets": [{"url": "https://replace-me.invalid/health", "bytes": 1}],
    "udp": {"mode": "auto"}
  }],
  "pools": [{"name": "gateway", "sources": ["subscription"], "health_profile": "standard"}],
  "policies": [{"name": "gateway", "fallback": "block"}],
  "listeners": [
    {"name": "http", "type": "http", "listen": "127.0.0.1:8080", "pool": "gateway", "policy": "gateway", "allowed_sources": ["127.0.0.0/8"]},
    {"name": "socks", "type": "socks5", "listen": "127.0.0.1:1080", "udp": true, "pool": "gateway", "policy": "gateway", "allowed_sources": ["127.0.0.0/8"]}
  ]
}
`

func runConfigInit(args []string, stdout, stderr io.Writer) error {
	if len(args) != 2 || args[0] != "init" || args[1] != "--udp" {
		return errors.New("usage: hurdly config init --udp")
	}
	if _, err := io.WriteString(stdout, udpConfigTemplate); err != nil {
		return err
	}
	fmt.Fprintln(stderr, "Set the subscription path and replace the TCP health target URL and expected byte count before running hurdly check.")
	return nil
}

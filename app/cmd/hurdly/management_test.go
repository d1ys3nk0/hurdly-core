package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/d1ys3nk0/hurdly/app/internal/config"
	"github.com/d1ys3nk0/hurdly/app/internal/management"
)

func TestManagedRuntimeReloadAndControls(t *testing.T) {
	free := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		a := l.Addr().String()
		l.Close()
		return a
	}
	proxy, control := free(), free()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	tokenFile := filepath.Join(dir, "token")
	token := strings.Repeat("t", 32)
	if err := os.WriteFile(tokenFile, []byte(token), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HURDLY_CONTROL_TOKEN_FILE", tokenFile)
	t.Setenv("HURDLY_CONTROL_ADDRESS", control)
	content := func(action string) string {
		return fmt.Sprintf(`{"sources":[{"name":"s","path":"missing"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r","default_action":%q}],"listeners":[{"name":"l","type":"http","listen":%q,"pool":"p","policy":"r","allowed_sources":["127.0.0.0/8"]}]}`, action, proxy)
	}
	write := func(data string) {
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(content("direct"))
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	runtime, stop, err := startManaged(context.Background(), path, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	defer stop()
	client, err := management.NewClient(control, token)
	if err != nil {
		t.Fatal(err)
	}
	request := func(method, path, body string) (int, string) {
		res, err := client.Do(context.Background(), method, path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		return res.StatusCode, string(b)
	}
	diagnose := func() string {
		code, b := request("POST", "/v1/diagnose", `{"inbound":"l","destination":"example.test"}`)
		if code != 200 {
			t.Fatal(code, b)
		}
		return b
	}
	if !strings.Contains(diagnose(), `"route":"direct"`) {
		t.Fatal("initial route")
	}
	write("{")
	if code, _ := request("POST", "/v1/reload", ""); code != 500 {
		t.Fatal(code)
	}
	if !strings.Contains(diagnose(), `"route":"direct"`) {
		t.Fatal("invalid reload changed route")
	}
	write(content("block"))
	if code, b := request("POST", "/v1/reload", ""); code != 200 {
		t.Fatal(code, b)
	}
	if !strings.Contains(diagnose(), `"route":"block"`) {
		t.Fatal("valid reload not applied")
	}
	if code, b := request("GET", "/v1/status", ""); code != 200 || !strings.Contains(b, `"name":"p"`) {
		t.Fatal(code, b)
	}
}

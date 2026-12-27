package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/sourcestate"
)

func TestVersionCommand(t *testing.T) {
	cmd := exec.Command("go", "run", ".", "version")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("version command: %v: %s", err, out)
	}
	if strings.TrimSpace(string(out)) != "dev" {
		t.Fatalf("version = %q, want dev", out)
	}
}

func TestEmbeddedProxyLifecycle(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("child-process inspection requires pgrep")
	}
	binary := filepath.Join(t.TempDir(), "hurdly")
	build := exec.Command("go", "build", "-tags", "with_quic,with_utls", "-o", binary, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v: %s", err, out)
	}
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "direct") }))
	defer destination.Close()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "expected CONNECT", 400)
			return
		}
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		fmt.Fprint(rw, "HTTP/1.1 200 Connection Established\r\n\r\n")
		rw.Flush()
		req, err := http.ReadRequest(rw.Reader)
		if err != nil {
			return
		}
		req.Body.Close()
		fmt.Fprint(rw, "HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\nproxy-exit")
		rw.Flush()
	}))
	defer upstream.Close()
	direct, err := http.Get(destination.URL)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(direct.Body)
	direct.Body.Close()
	if string(body) != "direct" {
		t.Fatalf("direct: %q", body)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	upstreamURL, _ := url.Parse(upstream.URL)
	upstreamPort, _ := strconv.Atoi(upstreamURL.Port())
	config := fmt.Sprintf(`{"log":{"disabled":true},"inbounds":[{"type":"http","listen":"127.0.0.1","listen_port":%d}],"outbounds":[{"type":"http","tag":"exit","server":"127.0.0.1","server_port":%d}],"route":{"final":"exit"}}`, port, upstreamPort)
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	address := fmt.Sprintf("127.0.0.1:%d", port)
	for i := 0; i < 2; i++ {
		cmd := exec.Command(binary, "run", path)
		cmd.Env = []string{"PATH="}
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		stopped := false
		defer func() {
			if !stopped {
				cmd.Process.Kill()
				cmd.Wait()
			}
		}()
		deadline := time.Now().Add(10 * time.Second)
		for {
			conn, err := net.DialTimeout("tcp", address, 100*time.Millisecond)
			if err == nil {
				conn.Close()
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("listener unavailable: %v; %s", err, stderr.String())
			}
			time.Sleep(25 * time.Millisecond)
		}
		child := exec.Command("/usr/bin/pgrep", "-P", strconv.Itoa(cmd.Process.Pid))
		if out, err := child.Output(); err == nil || !isExitOne(err) {
			t.Fatalf("child process inspection: %v %s", err, out)
		}
		proxyURL, _ := url.Parse("http://" + address)
		client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}, Timeout: 5 * time.Second}
		resp, err := client.Get(destination.URL)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || string(body) != "proxy-exit" {
			t.Fatalf("proxy response: %q %v", body, err)
		}
		if err := cmd.Process.Signal(os.Interrupt); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("shutdown: %v: %s", err, stderr.String())
			}
		case <-time.After(10 * time.Second):
			t.Fatal("shutdown timed out")
		}
		stopped = true
	}
}

func isExitOne(err error) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && exit.ExitCode() == 1
}

func TestPortableRunColdStart(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "hurdly")
	if out, err := exec.Command("go", "build", "-tags", "with_quic,with_utls", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v: %s", err, out)
	}
	dest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "direct") }))
	defer dest.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	data := fmt.Sprintf(`{"sources":[{"name":"s","path":"unused"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r","default_action":"direct"}],"listeners":[{"name":"l","type":"http","listen":%q,"pool":"p","policy":"r","allowed_sources":["127.0.0.0/8"]}]}`, addr)
	path := filepath.Join(t.TempDir(), "config.json")
	if err = os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binary, "run", path)
	stateDir := filepath.Join(t.TempDir(), "private")
	if err := os.Mkdir(stateDir, 0700); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(stateDir, "state")
	if err := os.WriteFile(filepath.Join(filepath.Dir(path), "unused"), []byte("socks5://127.0.0.1:1#fixture\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cmd.Env = []string{"PATH=", "HURDLY_SOURCE_STATE_FILE=" + state}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	proxyURL := &url.URL{Scheme: "http", Host: addr}
	client := http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}, Timeout: time.Second}
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, e := client.Get(dest.URL)
		if e == nil {
			body, e := io.ReadAll(resp.Body)
			resp.Body.Close()
			if e != nil || string(body) != "direct" {
				t.Fatalf("response %q: %v", body, e)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("portable listener: %v, %s", e, stderr.String())
		}
		time.Sleep(25 * time.Millisecond)
	}
	other, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	otherAddr := other.Addr().String()
	other.Close()
	otherPath := filepath.Join(filepath.Dir(path), "other.json")
	if err := os.WriteFile(otherPath, []byte(strings.Replace(data, addr, otherAddr, 1)), 0600); err != nil {
		t.Fatal(err)
	}
	duplicateCtx, cancelDuplicate := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancelDuplicate()
	duplicate := exec.CommandContext(duplicateCtx, binary, "run", otherPath)
	duplicate.Env = cmd.Env
	if out, err := duplicate.CombinedOutput(); err == nil || !strings.Contains(string(out), "source state is already in use") {
		t.Fatalf("duplicate gateway: %v, %s", err, out)
	}
	if err = cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	if err = cmd.Wait(); err != nil {
		t.Fatalf("stop: %v: %s", err, stderr.String())
	}

	// Restart after graceful shutdown, then kill the gateway and verify the
	// operating system releases the lifetime lock without deleting its file.
	restart := exec.Command(binary, "run", path)
	restart.Env = cmd.Env
	if err := restart.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if restart.ProcessState == nil {
			_ = restart.Process.Kill()
			_ = restart.Wait()
		}
	}()
	deadline = time.Now().Add(10 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restart listener: %v", err)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err := restart.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = restart.Wait()
	lock, err := sourcestate.LockGateway(state)
	if err != nil {
		t.Fatalf("lock after forced termination: %v", err)
	}
	defer lock.Close()
	info, err := lock.Stat()
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("gateway lock permissions: %v, %v", info, err)
	}

}

func TestCheckRejectsUnsupportedActivation(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "hurdly")
	if out, err := exec.Command("go", "build", "-tags", "with_quic,with_utls", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v: %s", err, out)
	}
	base := `{"sources":[{"name":"s","path":"nodes"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r"}],"listeners":[{"name":"l","type":"http","listen":"127.0.0.1:8080","pool":"p","policy":"r","allowed_sources":["127.0.0.0/8"]}]}`
	cases := map[string]string{"unrestricted": strings.Replace(base, `,"allowed_sources":["127.0.0.0/8"]`, "", 1), "missing users": strings.Replace(base, `"allowed_sources":["127.0.0.0/8"]`, `"authentication":true`, 1), "udp on http": strings.Replace(base, `"type":"http"`, `"type":"http","udp":true`, 1), "tun": strings.Replace(base, `"type":"http","listen":"127.0.0.1:8080"`, `"type":"tun"`, 1), "fallback": strings.Replace(base, `"name":"r"`, `"name":"r","kill_switch":true,"fallback":"direct"`, 1)}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(path, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			for _, action := range []string{"check", "run"} {
				cmd := exec.Command(binary, action, path)
				if out, err := cmd.CombinedOutput(); err == nil {
					t.Fatalf("%s accepted: %s", action, out)
				}
			}
		})
	}
	udpPath := filepath.Join(t.TempDir(), "udp.json")
	udpConfig := strings.Replace(base, `"type":"http"`, `"type":"socks5","udp":true`, 1)
	if err := os.WriteFile(udpPath, []byte(udpConfig), 0600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(binary, "check", udpPath).CombinedOutput(); err != nil {
		t.Fatalf("UDP config rejected: %v %s", err, out)
	}
	for _, name := range []string{"shared.json", "gateway.json"} {
		cmd := exec.Command(binary, "check", filepath.Join("..", "..", "examples", name))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v %s", name, err, out)
		}
	}
}

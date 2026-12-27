package main

import (
	"bufio"
	"context"
	"encoding/json"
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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"github.com/d1ys3nk0/hurdly-core/app/internal/management"
	"github.com/d1ys3nk0/hurdly-core/app/internal/routing"
	"github.com/d1ys3nk0/hurdly-core/app/internal/watchdog"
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
	metricsFile := filepath.Join(dir, "metrics-token")
	metricsToken := strings.Repeat("m", 32)
	if err := os.WriteFile(metricsFile, []byte(metricsToken), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HURDLY_METRICS_TOKEN_FILE", metricsFile)
	socketDir, err := os.MkdirTemp("/tmp", "hurdly-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(socketDir)
	metricsSocket := filepath.Join(socketDir, "metrics.sock")
	t.Setenv("HURDLY_METRICS_SOCKET", metricsSocket)
	t.Setenv("HURDLY_CONTROL_TOKEN_FILE", tokenFile)
	t.Setenv("HURDLY_CONTROL_ADDRESS", control)
	t.Setenv("HURDLY_OVERRIDES_FILE", filepath.Join(dir, "overrides.json"))
	startMarker := filepath.Join(dir, "started")
	stopMarker := filepath.Join(dir, "stopped")
	startHook := filepath.Join(dir, "start-hook")
	stopHook := filepath.Join(dir, "stop-hook")
	for script, marker := range map[string]string{startHook: startMarker, stopHook: stopMarker} {
		if err := os.WriteFile(script, []byte("#!/bin/sh\n/bin/echo ok > "+marker+"\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("HURDLY_HOOK_START", startHook)
	t.Setenv("HURDLY_HOOK_STOP", stopHook)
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
	socketClient := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", metricsSocket)
	}}}
	for _, tc := range []struct {
		path, credential string
		status           int
	}{
		{"/v1/prometheus", metricsToken, 200},
		{"/v1/prometheus", token, 401},
		{"/v1/status", metricsToken, 404},
	} {
		req, _ := http.NewRequest("GET", "http://socket"+tc.path, nil)
		req.Header.Set("Authorization", "Bearer "+tc.credential)
		response, err := socketClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != tc.status {
			t.Fatalf("socket %s: %d", tc.path, response.StatusCode)
		}
	}
	if _, err := os.Stat(startMarker); err != nil {
		t.Fatal("start hook did not run", err)
	}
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
	if code, body := request("GET", "/v1/live", ""); code != 200 {
		t.Fatalf("unavailable source should not trigger restart: %d %s", code, body)
	}
	if code, body := request("GET", "/v1/metrics", ""); code != 200 || !strings.Contains(body, `"source_exclusions":0`) || !strings.Contains(body, `"live":true`) || !strings.Contains(body, `"state":"absent"`) || strings.Contains(body, `"name"`) || strings.Contains(body, "missing") {
		t.Fatalf("metrics response: %d %s", code, body)
	}
	scraper, err := management.NewClient(control, metricsToken)
	if err != nil {
		t.Fatal(err)
	}
	for _, endpoint := range []string{"/v1/prometheus", "/v1/status", "/v1/events", "/v1/metrics"} {
		resp, err := scraper.Do(context.Background(), "GET", endpoint, nil)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if endpoint == "/v1/prometheus" {
			if resp.StatusCode != 200 || !strings.Contains(string(data), `hurdly_pool_active{pool="0"} 0`) || !strings.Contains(string(data), "hurdly_source_exclusions 0") || !strings.Contains(string(data), `hurdly_source_exclusions_by_reason{reason="malformed"} 0`) || !strings.Contains(string(data), `hurdly_source_exclusions_by_reason{reason="unsupported"} 0`) || !strings.Contains(string(data), "hurdly_source_last_success_timestamp_seconds 0") || !strings.Contains(string(data), "hurdly_recovery_live ") || !strings.Contains(string(data), `hurdly_pool_selected_median_seconds{pool="0"} 0`) || !strings.Contains(string(data), `hurdly_pool_selection_switches_total{pool="0"} 0`) || strings.Contains(string(data), "missing") {
				t.Fatalf("scrape: %d %s", resp.StatusCode, data)
			}
		} else if resp.StatusCode != 401 {
			t.Fatalf("metrics token authorized for %s", endpoint)
		}
	}
	if code, _ := request("GET", "/v1/prometheus", ""); code != 401 {
		t.Fatal("scrape must use separate token")
	}
	statusPath := filepath.Join(dir, "watchdog.json")
	t.Setenv("HURDLY_WATCHDOG_STATUS_FILE", statusPath)
	t.Setenv("HURDLY_WATCHDOG_MAX_AGE", "1m")
	if err := watchdog.WriteStatus(statusPath, watchdog.Snapshot{CompletedAt: time.Now().Add(-2 * time.Minute), Result: watchdog.Failed}); err != nil {
		t.Fatal(err)
	}
	if code, body := request("GET", "/v1/metrics", ""); code != 200 || !strings.Contains(body, `"state":"stale"`) || !strings.Contains(body, `"result":"failed"`) {
		t.Fatalf("stale watchdog: %d %s", code, body)
	}
	if err := watchdog.WriteStatus(statusPath, watchdog.Snapshot{CompletedAt: time.Now(), Result: watchdog.Success}); err != nil {
		t.Fatal(err)
	}
	if code, body := request("GET", "/v1/metrics", ""); code != 200 || !strings.Contains(body, `"state":"fresh"`) || !strings.Contains(body, `"result":"success"`) {
		t.Fatalf("fresh watchdog: %d %s", code, body)
	}

	diagnose := func() string {
		code, b := request("POST", "/v1/diagnose", `{"inbound":"l","destination":"example.test"}`)
		if code != 200 {
			t.Fatal(code, b)
		}
		return b
	}
	if initial := diagnose(); !strings.Contains(initial, `"route":"direct"`) || !strings.Contains(initial, `"observed_exit":"unknown"`) {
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
	proxyURL, _ := url.Parse("http://" + proxy)
	traffic := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}, Timeout: time.Second}
	blockedResponse, _ := traffic.Get("http://private-destination.example/")
	if blockedResponse != nil {
		blockedResponse.Body.Close()
	}
	if code, body := request("GET", "/v1/metrics", ""); code != 200 || strings.Contains(body, "private-destination") || strings.Contains(body, `"blocked_total":0`) {
		t.Fatalf("blocked metric: %d %s", code, body)
	}

	if code, b := request("POST", "/v1/overrides", `{"policy":"r","rules":[{"name":"saved","domain":"example.test","action":"direct"}]}`); code != 200 {
		t.Fatal(code, b)
	}
	if code, _ := request("POST", "/v1/overrides", `{"policy":"r","rules":[{"cidr":"bad","action":"proxy"}]}`); code == 200 {
		t.Fatal("invalid override accepted")
	}
	if !strings.Contains(diagnose(), `"reason":"saved"`) {
		t.Fatal("override lost")
	}
	if code, b := request("POST", "/v1/reload", ""); code != 200 || !strings.Contains(diagnose(), `"reason":"saved"`) {
		t.Fatal(code, b)
	}
	if code, b := request("GET", "/v1/status", ""); code != 200 || !strings.Contains(b, `"name":"p"`) || !strings.Contains(b, `"source_failures":1`) || !strings.Contains(b, `"default_action":"block"`) || strings.Contains(b, `"kill_switch"`) || !strings.Contains(b, `"fallback":"block"`) {
		t.Fatal(code, b)
	}
	if code, b := request("GET", "/v1/metrics", ""); code != 200 || strings.Contains(b, "kill_switch") || !strings.Contains(b, `"effective_fallback"`) {
		t.Fatal(code, b)
	}
	stop()
	if _, err := os.Lstat(metricsSocket); !os.IsNotExist(err) {
		t.Fatal("metrics socket not removed")
	}
	runtime.Close()
	cfg, err = config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	restarted, stopAgain, err := startManaged(context.Background(), path, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	defer stopAgain()
	if !strings.Contains(diagnose(), `"reason":"saved"`) {
		t.Fatal("restart lost override")
	}
	if _, err := os.Stat(stopMarker); err != nil {
		t.Fatal("stop hook did not run", err)
	}
}

func TestHookBoundedAndEnvironmentExcluded(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "hook")
	marker := filepath.Join(dir, "marker")
	content := "#!/bin/sh\nif [ -n \"$HURDLY_TEST_SECRET\" ]; then exit 7; fi\n/bin/echo ok > " + marker + "\nexec /bin/sleep 5\n"
	if err := os.WriteFile(script, []byte(content), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HURDLY_TEST_SECRET", "must-not-inherit")
	start := time.Now()
	err := (management.Hook{Executable: script, Timeout: time.Second}).Run(context.Background())
	if err == nil {
		t.Fatal("expected timeout")
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("hook did not stop promptly")
	}
	if b, e := os.ReadFile(marker); e != nil || string(b) != "ok\n" {
		t.Fatalf("hook environment: %q %v", b, e)
	}
}

func TestCLISelectAndResurvey(t *testing.T) {
	var fail atomic.Bool
	held := make(chan struct{}, 1)
	release := make(chan struct{})
	exit := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, b, e := w.(http.Hijacker).Hijack()
		if e != nil {
			return
		}
		defer c.Close()
		fmt.Fprint(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
		req, e := http.ReadRequest(bufio.NewReader(b))
		if e != nil {
			return
		}
		req.Body.Close()
		if req.URL.Path == "/held" {
			held <- struct{}{}
			<-release
		}
		if fail.Load() {
			fmt.Fprint(c, "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
			return
		}
		fmt.Fprint(c, "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx")
	}))
	defer exit.Close()
	free := func() string {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		defer l.Close()
		return l.Addr().String()
	}
	proxy, address := free(), free()
	dir := t.TempDir()
	nodes := filepath.Join(dir, "nodes")
	if e := os.WriteFile(nodes, []byte(exit.URL), 0600); e != nil {
		t.Fatal(e)
	}
	token := filepath.Join(dir, "token")
	if e := os.WriteFile(token, []byte(strings.Repeat("t", 32)), 0600); e != nil {
		t.Fatal(e)
	}
	t.Setenv("HURDLY_CONTROL_TOKEN_FILE", token)
	t.Setenv("HURDLY_CONTROL_ADDRESS", address)
	t.Setenv("HURDLY_OVERRIDES_FILE", filepath.Join(dir, "overrides.json"))
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: nodes}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1, Targets: []config.HealthTarget{{URL: "http://example.test/", Bytes: 1}}}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h", Strategy: "manual"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: proxy, Pool: "p", Policy: "r", AllowedSources: []string{"127.0.0.0/8"}}}}
	runtime, stop, e := startManaged(context.Background(), "", cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer runtime.Close()
	defer stop()
	binary := filepath.Join(dir, "hurdly")
	build := exec.Command("go", "build", "-tags", "with_quic,with_utls", "-o", binary, ".")
	if b, e := build.CombinedOutput(); e != nil {
		t.Fatalf("build: %v %s", e, b)
	}
	run := func(args ...string) []byte {
		cmd := exec.Command(binary, args...)
		b, e := cmd.CombinedOutput()
		if e != nil {
			t.Fatalf("%v: %v %s", args, e, b)
		}
		return b
	}
	if out := run("live"); !strings.Contains(string(out), `"live":true`) {
		t.Fatalf("liveness response: %s", out)
	}
	var snapshot management.Snapshot
	deadline := time.Now().Add(5 * time.Second)
	for {
		if e = json.Unmarshal(run("status"), &snapshot); e != nil {
			t.Fatal(e)
		}
		if len(snapshot.Servers) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("pool never qualified")
		}
		time.Sleep(25 * time.Millisecond)
	}
	run("select", "p", snapshot.Servers[0].Name)
	if e = json.Unmarshal(run("status"), &snapshot); e != nil || len(snapshot.Pools) != 1 || snapshot.Pools[0].Selected != snapshot.Servers[0].Name {
		t.Fatalf("pin status: %+v %v", snapshot, e)
	}
	client, _ := management.NewClient(address, strings.Repeat("t", 32))
	response, e := client.Do(context.Background(), "GET", "/v1/events", nil)
	if e != nil {
		t.Fatal(e)
	}
	var event management.Event
	e = json.NewDecoder(response.Body).Decode(&event)
	response.Body.Close()
	if e != nil || event.Snapshot == nil || event.Snapshot.Pools[0].Selected != snapshot.Servers[0].Name {
		t.Fatalf("reconnect: %+v %v", event, e)
	}

	proxyURL, _ := url.Parse("http://" + proxy)
	traffic := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL), DisableKeepAlives: true}, Timeout: 3 * time.Second}
	responseData, e := traffic.Get("http://example.test/")
	if e != nil {
		t.Fatal(e)
	}
	data, e := io.ReadAll(responseData.Body)
	responseData.Body.Close()
	if e != nil || string(data) != "x" {
		t.Fatalf("traffic %q %v", data, e)
	}
	diagnose := func(host string) management.Diagnostic {
		body, _ := json.Marshal(management.DiagnosticRequest{Inbound: "l", Destination: host})
		response, e := client.Do(context.Background(), "POST", "/v1/diagnose", strings.NewReader(string(body)))
		if e != nil {
			t.Fatal(e)
		}
		defer response.Body.Close()
		var result management.Diagnostic
		if e = json.NewDecoder(response.Body).Decode(&result); e != nil {
			t.Fatal(e)
		}
		return result
	}
	got := diagnose("EXAMPLE.TEST.")
	if got.ObservedExit != snapshot.Servers[0].Name || got.Inbound != "l" || got.Reachability != "unknown" {
		t.Fatalf("observation %+v", got)
	}
	if got = diagnose("example.test:80"); got.ObservedExit != "unknown" {
		t.Fatalf("port-qualified observation %+v", got)
	}
	if got = diagnose("other.test"); got.ObservedExit != "unknown" {
		t.Fatalf("wrong destination %+v", got)
	}
	response, e = client.Do(context.Background(), "POST", "/v1/overrides", strings.NewReader(`{"policy":"r","rules":[]}`))
	if e != nil {
		t.Fatal(e)
	}
	response.Body.Close()
	if response.StatusCode != 200 {
		t.Fatal(response.StatusCode)
	}
	if got = diagnose("example.test"); got.ObservedExit != "unknown" {
		t.Fatalf("stale observation %+v", got)
	}
	scrape := func() (int64, uint64, bool, *float64, string) {
		resp, err := client.Do(context.Background(), "GET", "/v1/metrics", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		var m struct {
			TCP   int64 `json:"active_tcp"`
			Pools []struct {
				Ready    bool     `json:"ready"`
				Age      *float64 `json:"probe_age_seconds"`
				Failures uint64   `json:"probe_failures_total"`
			} `json:"pools"`
		}
		if err := json.Unmarshal(data, &m); err != nil || len(m.Pools) != 1 {
			t.Fatalf("metrics: %s %v", data, err)
		}
		if strings.Contains(string(data), "example.test") || strings.Contains(string(data), exit.URL) {
			t.Fatalf("metrics contains destination or provider: %s", data)
		}
		return m.TCP, m.Pools[0].Failures, m.Pools[0].Ready, m.Pools[0].Age, string(data)
	}
	_, before, ready, age, _ := scrape()
	if !ready || age == nil {
		t.Fatal("qualified pool has no completion age")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		resp, err := traffic.Get("http://example.test/held")
		if err == nil {
			resp.Body.Close()
		}
	}()
	select {
	case <-held:
	case <-time.After(3 * time.Second):
		t.Fatal("flow did not reach exit")
	}
	tcp, _, _, _, body := scrape()
	if tcp < 1 {
		t.Fatalf("active flow missing: %s", body)
	}
	close(release)
	<-done
	fail.Store(true)
	run("resurvey", "p")
	_, after, _, age, body := scrape()
	if after <= before || age == nil {
		t.Fatalf("failed probe missing: %s", body)
	}
}

func TestEventTokenFileMustDiffer(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "token")
	if err := os.WriteFile(path, []byte(strings.Repeat("x", 32)), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HURDLY_CONTROL_TOKEN_FILE", path)
	t.Setenv("HURDLY_EVENTS_TOKEN_FILE", path)
	if _, _, err := startManaged(context.Background(), "", nil); err == nil {
		t.Fatal("same token accepted")
	}
}

func TestOverrideUnavailableWithoutStatePath(t *testing.T) {
	c := &config.Config{Policies: []config.Policy{{Name: "p"}}, Listeners: []config.Listener{{Name: "i", Policy: "p", Pool: "pool"}}}
	d, err := routing.NewDispatcher(c, "")
	if err != nil {
		t.Fatal(err)
	}
	m := &managedRuntime{router: d}
	err = m.UpdateOverrides(context.Background(), management.OverrideUpdate{Policy: "p", Rules: []config.Rule{{Domain: "example.test", Action: "block"}}})
	if !errors.Is(err, management.ErrUnavailable) || d.Decide("i", "example.test").Action != "proxy" {
		t.Fatalf("update %v", err)
	}
}

func TestBlockedFlowVisibleToAuthenticatedStatusAndReconnect(t *testing.T) {
	free := func() string {
		l, e := net.Listen("tcp4", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		defer l.Close()
		return l.Addr().String()
	}
	proxyAddr, controlAddr := free(), free()
	dir := t.TempDir()
	token := strings.Repeat("t", 32)
	tokenFile := filepath.Join(dir, "token")
	if e := os.WriteFile(tokenFile, []byte(token), 0600); e != nil {
		t.Fatal(e)
	}
	t.Setenv("HURDLY_CONTROL_TOKEN_FILE", tokenFile)
	t.Setenv("HURDLY_CONTROL_ADDRESS", controlAddr)
	path := filepath.Join(dir, "config.json")
	data := fmt.Sprintf(`{"sources":[{"name":"s","path":"missing"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r"}],"listeners":[{"name":"l","type":"http","listen":%q,"pool":"p","policy":"r","allowed_sources":["127.0.0.0/8"]}]}`, proxyAddr)
	if e := os.WriteFile(path, []byte(data), 0600); e != nil {
		t.Fatal(e)
	}
	cfg, e := config.Load(path)
	if e != nil {
		t.Fatal(e)
	}
	rt, stop, e := startManaged(context.Background(), path, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer rt.Close()
	defer stop()
	client, e := management.NewClient(controlAddr, token)
	if e != nil {
		t.Fatal(e)
	}
	fetch := func(path string) *http.Response {
		resp, e := client.Do(context.Background(), "GET", path, nil)
		if e != nil {
			t.Fatal(e)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: %s", path, resp.Status)
		}
		return resp
	}
	stream := fetch("/v1/events")
	var first management.Event
	if e = json.NewDecoder(stream.Body).Decode(&first); e != nil || first.Type != "snapshot" {
		t.Fatalf("initial event: %+v %v", first, e)
	}
	stream.Body.Close()
	proxy := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: proxyAddr})}, Timeout: time.Second}
	response, _ := proxy.Get("http://private.example.test/")
	if response != nil {
		response.Body.Close()
	}
	status := fetch("/v1/status")
	var snapshot management.Snapshot
	e = json.NewDecoder(status.Body).Decode(&snapshot)
	status.Body.Close()
	if e != nil {
		t.Fatal(e)
	}
	if snapshot.BlockedReasons["pool_unavailable"]+snapshot.BlockedReasons["generation_unavailable"] != 1 {
		t.Fatalf("blocked: %+v", snapshot.BlockedReasons)
	}
	reconnect := fetch("/v1/events")
	defer reconnect.Body.Close()
	var event management.Event
	if e = json.NewDecoder(reconnect.Body).Decode(&event); e != nil || event.Snapshot == nil || event.Snapshot.BlockedReasons["pool_unavailable"]+event.Snapshot.BlockedReasons["generation_unavailable"] != 1 {
		t.Fatalf("reconnect: %+v %v", event, e)
	}
}

func TestReloadRevokesOnlyEstablishedDirectFallback(t *testing.T) {
	origin, e := net.Listen("tcp4", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer origin.Close()
	received := make(chan string, 4)
	go func() {
		for {
			c, e := origin.Accept()
			if e != nil {
				return
			}
			go func() {
				defer c.Close()
				b := make([]byte, 64)
				for {
					n, e := c.Read(b)
					if n > 0 {
						received <- string(b[:n])
					}
					if e != nil {
						return
					}
				}
			}()
		}
	}()
	free := func() string {
		l, e := net.Listen("tcp4", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		defer l.Close()
		return l.Addr().String()
	}
	proxyAddr, directAddr, controlAddr := free(), free(), free()
	dir := t.TempDir()
	token := strings.Repeat("t", 32)
	tokenFile := filepath.Join(dir, "token")
	if e = os.WriteFile(tokenFile, []byte(token), 0600); e != nil {
		t.Fatal(e)
	}
	t.Setenv("HURDLY_CONTROL_TOKEN_FILE", tokenFile)
	t.Setenv("HURDLY_CONTROL_ADDRESS", controlAddr)
	path := filepath.Join(dir, "config.json")
	content := func(policy string) string {
		return fmt.Sprintf(`{"sources":[{"name":"s","path":"missing"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r",%s},{"name":"d","default_action":"direct"}],"listeners":[{"name":"l","type":"http","listen":%q,"pool":"p","policy":"r","allowed_sources":["127.0.0.0/8"]},{"name":"d","type":"http","listen":%q,"pool":"p","policy":"d","allowed_sources":["127.0.0.0/8"]}]}`, policy, proxyAddr, directAddr)
	}
	if e = os.WriteFile(path, []byte(content(`"kill_switch":false,"fallback":"direct"`)), 0600); e != nil {
		t.Fatal(e)
	}
	cfg, e := config.Load(path)
	if e != nil {
		t.Fatal(e)
	}
	rt, stop, e := startManaged(context.Background(), path, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer rt.Close()
	defer stop()
	client, e := management.NewClient(controlAddr, token)
	if e != nil {
		t.Fatal(e)
	}
	eventCtx, cancelEvents := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancelEvents()
	stream, e := client.Do(eventCtx, "GET", "/v1/events", nil)
	if e != nil {
		t.Fatal(e)
	}
	defer stream.Body.Close()
	events := json.NewDecoder(stream.Body)
	var event management.Event
	if e = events.Decode(&event); e != nil || event.Type != "snapshot" {
		t.Fatalf("initial event: %+v %v", event, e)
	}
	conn, e := net.DialTimeout("tcp", proxyAddr, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(4 * time.Second))
	fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", origin.Addr(), origin.Addr())
	resp, e := http.ReadResponse(bufio.NewReader(conn), nil)
	if e != nil || resp.StatusCode != 200 {
		t.Fatalf("connect: %v %v", resp, e)
	}
	_, _ = conn.Write([]byte("before"))
	select {
	case <-received:
	case <-time.After(time.Second):
		t.Fatal("fallback did not reach origin")
	}
	direct, e := net.DialTimeout("tcp", directAddr, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	defer direct.Close()
	_ = direct.SetDeadline(time.Now().Add(4 * time.Second))
	fmt.Fprintf(direct, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", origin.Addr(), origin.Addr())
	directResp, e := http.ReadResponse(bufio.NewReader(direct), nil)
	if e != nil || directResp.StatusCode != 200 {
		t.Fatalf("direct connect: %v %v", directResp, e)
	}
	if e = events.Decode(&event); e != nil || event.Type != "update" {
		t.Fatalf("fallback activation event: %+v %v", event, e)
	}

	status, e := client.Do(context.Background(), "GET", "/v1/status", nil)
	if e != nil {
		t.Fatal(e)
	}
	var activity map[string]any
	if e = json.NewDecoder(status.Body).Decode(&activity); e != nil {
		t.Fatal(e)
	}
	status.Body.Close()
	if activity["active_direct"] != float64(1) || activity["active_fallback"] != float64(1) || activity["fallback_activations_total"] != float64(1) {
		t.Fatalf("activity: %v", activity)
	}

	if e = os.WriteFile(path, []byte("{"), 0600); e != nil {
		t.Fatal(e)
	}
	bad, e := client.Do(context.Background(), "POST", "/v1/reload", nil)
	if e != nil {
		t.Fatal(e)
	}
	bad.Body.Close()
	if bad.StatusCode == 200 {
		t.Fatal("invalid reload succeeded")
	}
	_, _ = conn.Write([]byte("still"))
	select {
	case got := <-received:
		if got != "still" {
			t.Fatalf("unexpected payload %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("failed reload closed fallback")
	}
	if e = os.WriteFile(path, []byte(content(`"kill_switch":true`)), 0600); e != nil {
		t.Fatal(e)
	}
	res, e := client.Do(context.Background(), "POST", "/v1/reload", nil)
	if e != nil {
		t.Fatal(e)
	}
	res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatal(res.Status)
	}
	if e = events.Decode(&event); e != nil || event.Type != "update" {
		t.Fatalf("fallback revocation event: %+v %v", event, e)
	}
	_, _ = direct.Write([]byte("direct"))
	select {
	case got := <-received:
		if got != "direct" {
			t.Fatalf("unexpected payload %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("explicit direct closed on reload")
	}
	_, _ = conn.Write([]byte("after"))
	select {
	case got := <-received:
		t.Fatalf("fallback survived enabled reload: %q", got)
	case <-time.After(300 * time.Millisecond):
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	var one [1]byte
	if _, err := conn.Read(one[:]); err == nil {
		t.Fatal("fallback connection remained open after reload")
	} else if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
		t.Fatal("fallback connection did not close after reload")
	}
}

func TestOverrideRevokesEstablishedDirectFallback(t *testing.T) {
	origin, e := net.Listen("tcp4", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer origin.Close()
	received := make(chan string, 4)
	go func() {
		for {
			c, e := origin.Accept()
			if e != nil {
				return
			}
			go func() {
				defer c.Close()
				b := make([]byte, 64)
				for {
					n, e := c.Read(b)
					if n > 0 {
						received <- string(b[:n])
					}
					if e != nil {
						return
					}
				}
			}()
		}
	}()
	free := func() string {
		l, e := net.Listen("tcp4", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		defer l.Close()
		return l.Addr().String()
	}
	proxyAddr, directAddr, controlAddr := free(), free(), free()
	dir := t.TempDir()
	t.Setenv("HURDLY_OVERRIDES_FILE", filepath.Join(dir, "overrides.json"))
	token := strings.Repeat("t", 32)
	tokenFile := filepath.Join(dir, "token")
	if e = os.WriteFile(tokenFile, []byte(token), 0600); e != nil {
		t.Fatal(e)
	}
	t.Setenv("HURDLY_CONTROL_TOKEN_FILE", tokenFile)
	t.Setenv("HURDLY_CONTROL_ADDRESS", controlAddr)
	path := filepath.Join(dir, "config.json")
	content := func(policy string) string {
		return fmt.Sprintf(`{"sources":[{"name":"s","path":"missing"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r",%s},{"name":"d","default_action":"direct"}],"listeners":[{"name":"l","type":"http","listen":%q,"pool":"p","policy":"r","allowed_sources":["127.0.0.0/8"]},{"name":"d","type":"http","listen":%q,"pool":"p","policy":"d","allowed_sources":["127.0.0.0/8"]}]}`, policy, proxyAddr, directAddr)
	}
	if e = os.WriteFile(path, []byte(content(`"kill_switch":false,"fallback":"direct"`)), 0600); e != nil {
		t.Fatal(e)
	}
	cfg, e := config.Load(path)
	if e != nil {
		t.Fatal(e)
	}
	rt, stop, e := startManaged(context.Background(), path, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer rt.Close()
	defer stop()
	conn, e := net.DialTimeout("tcp", proxyAddr, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(4 * time.Second))
	fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", origin.Addr(), origin.Addr())
	resp, e := http.ReadResponse(bufio.NewReader(conn), nil)
	if e != nil || resp.StatusCode != 200 {
		t.Fatalf("connect: %v %v", resp, e)
	}
	_, _ = conn.Write([]byte("before"))
	select {
	case <-received:
	case <-time.After(time.Second):
		t.Fatal("fallback did not reach origin")
	}
	direct, e := net.DialTimeout("tcp", directAddr, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	defer direct.Close()
	_ = direct.SetDeadline(time.Now().Add(4 * time.Second))
	fmt.Fprintf(direct, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", origin.Addr(), origin.Addr())
	directResp, e := http.ReadResponse(bufio.NewReader(direct), nil)
	if e != nil || directResp.StatusCode != 200 {
		t.Fatalf("direct connect: %v %v", directResp, e)
	}
	client, e := management.NewClient(controlAddr, token)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(path, []byte("{"), 0600); e != nil {
		t.Fatal(e)
	}
	bad, e := client.Do(context.Background(), "POST", "/v1/reload", nil)
	if e != nil {
		t.Fatal(e)
	}
	bad.Body.Close()
	if bad.StatusCode == 200 {
		t.Fatal("invalid reload succeeded")
	}
	_, _ = conn.Write([]byte("still"))
	select {
	case got := <-received:
		if got != "still" {
			t.Fatalf("unexpected payload %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("failed reload closed fallback")
	}
	res, e := client.Do(context.Background(), "POST", "/v1/overrides", strings.NewReader(`{"policy":"r","rules":[{"cidr":"127.0.0.0/8","action":"block"}]}`))
	if e != nil {
		t.Fatal(e)
	}
	res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatal(res.Status)
	}
	_, _ = direct.Write([]byte("direct"))
	select {
	case got := <-received:
		if got != "direct" {
			t.Fatalf("unexpected payload %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("explicit direct closed on reload")
	}
	_, _ = conn.Write([]byte("after"))
	select {
	case got := <-received:
		t.Fatalf("fallback survived enabled reload: %q", got)
	case <-time.After(300 * time.Millisecond):
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	var one [1]byte
	if _, err := conn.Read(one[:]); err == nil {
		t.Fatal("fallback connection remained open after reload")
	} else if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
		t.Fatal("fallback connection did not close after reload")
	}
}

func TestStatusEffectiveFallbackByInbound(t *testing.T) {
	free := func() string {
		l, e := net.Listen("tcp4", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		defer l.Close()
		return l.Addr().String()
	}
	a, b, control := free(), free(), free()
	dir := t.TempDir()
	token := strings.Repeat("t", 32)
	tokenFile := filepath.Join(dir, "token")
	if e := os.WriteFile(tokenFile, []byte(token), 0600); e != nil {
		t.Fatal(e)
	}
	t.Setenv("HURDLY_CONTROL_TOKEN_FILE", tokenFile)
	t.Setenv("HURDLY_CONTROL_ADDRESS", control)
	data := fmt.Sprintf(`{"sources":[{"name":"s","path":"missing"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"},{"name":"manual","sources":["s"],"health_profile":"h","strategy":"manual"}],"policies":[{"name":"r","kill_switch":false,"fallback":"direct"}],"listeners":[{"name":"a","type":"http","listen":%q,"pool":"p","policy":"r","allowed_sources":["127.0.0.0/8"]},{"name":"b","type":"http","listen":%q,"pool":"manual","policy":"r","allowed_sources":["127.0.0.0/8"]}]}`, a, b)
	path := filepath.Join(dir, "config.json")
	if e := os.WriteFile(path, []byte(data), 0600); e != nil {
		t.Fatal(e)
	}
	cfg, e := config.Load(path)
	if e != nil {
		t.Fatal(e)
	}
	rt, stop, e := startManaged(context.Background(), path, cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer rt.Close()
	defer stop()
	client, e := management.NewClient(control, token)
	if e != nil {
		t.Fatal(e)
	}
	for _, endpoint := range []string{"/v1/status", "/v1/events"} {
		res, e := client.Do(context.Background(), "GET", endpoint, nil)
		if e != nil {
			t.Fatal(e)
		}
		var snap management.Snapshot
		if endpoint == "/v1/events" {
			var event management.Event
			e = json.NewDecoder(res.Body).Decode(&event)
			if event.Snapshot != nil {
				snap = *event.Snapshot
			}
		} else {
			e = json.NewDecoder(res.Body).Decode(&snap)
		}
		res.Body.Close()
		if e != nil {
			t.Fatal(e)
		}
		got := map[string]string{}
		for _, in := range snap.Inbounds {
			got[in.Name] = in.EffectiveFallback
		}
		if got["a"] != "direct" || got["b"] != "block" {
			t.Fatalf("%s: %v", endpoint, got)
		}
	}
}

func TestActivePolicySnapshotTracksOverrideGeneration(t *testing.T) {
	cfg := &config.Config{Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Policy: "r", Pool: "p"}}}
	router, err := routing.NewDispatcher(cfg, "")
	if err != nil {
		t.Fatal(err)
	}
	first, generation := router.ActiveConfig()
	if len(first.Policies[0].Rules) != 0 {
		t.Fatal("unexpected initial rules")
	}
	if err := router.Update("r", []config.Rule{{Domain: "example.test", Action: "block"}}); err != nil {
		t.Fatal(err)
	}
	next, nextGeneration := router.ActiveConfig()
	if nextGeneration <= generation || len(next.Policies[0].Rules) != 1 || next.Policies[0].Rules[0].Action != "block" {
		t.Fatal("override not reflected in generation snapshot")
	}
	if len(first.Policies[0].Rules) != 0 {
		t.Fatal("prior snapshot mutated")
	}
}

func TestActivePolicyReportsGenerationAndOverride(t *testing.T) {
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: "private"}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: "127.0.0.1:8080", Policy: "r", Pool: "p", AllowedSources: []string{"127.0.0.0/8"}}}}
	router, err := routing.NewDispatcher(cfg, "")
	if err != nil {
		t.Fatal(err)
	}
	m := &managedRuntime{router: router}
	before, err := m.ActivePolicy(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := router.Update("r", []config.Rule{{Domain: "example.test", Action: "block"}}); err != nil {
		t.Fatal(err)
	}
	after, err := m.ActivePolicy(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if after.Generation <= before.Generation || !strings.Contains(string(after.Snapshot), "example.test") || strings.Contains(string(after.Snapshot), "private") {
		t.Fatal("active policy snapshot is stale or leaks source")
	}
}

func TestActivePolicyEndpointRequiresControlCredential(t *testing.T) {
	cfg := &config.Config{Sources: []config.Source{{Name: "s", Path: "x"}}, HealthProfiles: []config.HealthProfile{{Name: "h", Rounds: 1, Successes: 1}}, Pools: []config.Pool{{Name: "p", Sources: []string{"s"}, HealthProfile: "h"}}, Policies: []config.Policy{{Name: "r"}}, Listeners: []config.Listener{{Name: "l", Type: "http", Listen: "127.0.0.1:8080", Policy: "r", Pool: "p", AllowedSources: []string{"127.0.0.0/8"}}}}
	router, err := routing.NewDispatcher(cfg, "")
	if err != nil {
		t.Fatal(err)
	}
	hub, err := management.NewHub(2, 2)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := management.HandlerWithEvents("control", "events", &managedRuntime{router: router}, hub)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		token string
		want  int
	}{{"", http.StatusUnauthorized}, {"events", http.StatusUnauthorized}, {"control", http.StatusOK}} {
		req := httptest.NewRequest("GET", "/v1/active-policy", nil)
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Fatalf("token %q: got %d", tc.token, rec.Code)
		}
	}
}

func TestScrapeReportsSanitizedNonzeroExclusionReasons(t *testing.T) {
	dir := t.TempDir()
	sourcePath := filepath.Join(dir, "source")
	if err := os.WriteFile(sourcePath, []byte("socks://127.0.0.1:1\nunknown://secret.invalid:1234\nmalformed-secret"), 0600); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	path := filepath.Join(dir, "config.json")
	data := fmt.Sprintf(`{"sources":[{"name":"s","path":%q,"skip_invalid":true}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r","default_action":"block"}],"listeners":[{"name":"l","type":"http","listen":%q,"pool":"p","policy":"r","allowed_sources":["127.0.0.0/8"]}]}`, sourcePath, address)
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	rt, err := engine.StartPortableRuntime(context.Background(), cfg, engine.PortableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(5 * time.Second)
	for rt.SourceExclusions() != 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	m := &managedRuntime{runtime: rt, cfg: cfg}
	req := httptest.NewRequest("GET", "/v1/prometheus", nil)
	req.Header.Set("Authorization", "Bearer synthetic-token")
	w := httptest.NewRecorder()
	m.withScrape(http.NotFoundHandler(), "synthetic-token").ServeHTTP(w, req)
	body := w.Body.String()
	for _, want := range []string{`hurdly_source_exclusions_by_reason{reason="malformed"} 1`, `hurdly_source_exclusions_by_reason{reason="unsupported"} 1`} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %s: %s", want, body)
		}
	}
	if strings.Contains(body, "secret") {
		t.Fatal("scrape exposed source content")
	}
}

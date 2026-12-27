package source_test

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/engine"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
)

func TestImportDeduplicatesAcrossSources(t *testing.T) {
	input := []source.Input{{Name: "one", Data: []byte("socks://user:pass@proxy.example:1080#first")}, {Name: "two", Data: []byte("c29ja3M6Ly91c2VyOnBhc3NAcHJveHkuZXhhbXBsZToxMDgwI3NlY29uZA==")}}
	got, err := source.Import(context.Background(), input, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || len(got[0].Membership) != 2 {
		t.Fatalf("unexpected membership: %+v", got)
	}
}

func TestSingBoxAndLinksShareIdentity(t *testing.T) {
	inputs := []source.Input{{Name: "json", Data: []byte(`{"outbounds":[{"type":"socks","tag":"node","server":"proxy.example","server_port":1080,"username":"user","password":"pass"}]}`)}, {Name: "link", Data: []byte("socks://user:pass@proxy.example:1080#other")}}
	got, err := source.Import(context.Background(), inputs, source.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || len(got[0].Membership) != 2 {
		t.Fatalf("unexpected: %+v", got)
	}
}

func TestRealityLinkAndUnsafeOptions(t *testing.T) {
	good := "vless://11111111-1111-1111-1111-111111111111@proxy.example:443?security=reality&sni=example.com&fp=chrome&pbk=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA&sid=0123&flow=xtls-rprx-vision"
	got, err := source.Import(context.Background(), []source.Input{{Name: "a", Data: []byte(good)}}, source.Options{})
	if err != nil || len(got) != 1 {
		t.Fatalf("valid reality: %v", err)
	}
	for _, suffix := range []string{"&spx=%2F", "&pqv=secret", "&encryption=other"} {
		got, err = source.Import(context.Background(), []source.Input{{Name: "a", Data: []byte(good + suffix)}}, source.Options{})
		if err == nil || got != nil {
			t.Fatalf("accepted incompatible option %s", suffix)
		}
	}
}

func TestHTTPSBoundsAndAtomicFailure(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/ok", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "socks://proxy.example:1080#node") })
	mux.HandleFunc("/large", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, strings.Repeat("a", (1<<20)+1)) })
	mux.HandleFunc("/redirect", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://example.invalid/", http.StatusFound)
	})
	srv := httptest.NewTLSServer(mux)
	defer srv.Close()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	good := []source.Input{{Name: "remote", URL: srv.URL + "/ok"}}
	if _, err := source.Import(context.Background(), good, source.Options{}); err == nil {
		t.Fatal("accepted untrusted certificate")
	}
	if got, err := source.Import(context.Background(), good, source.Options{Roots: roots}); err != nil || len(got) != 1 {
		t.Fatalf("trusted fetch: %v", err)
	}
	for _, path := range []string{"/large", "/redirect"} {
		got, err := source.Import(context.Background(), []source.Input{{Name: "inline", Data: []byte("socks://proxy.example:1080")}, {Name: "remote", URL: srv.URL + path}}, source.Options{Roots: roots})
		if err == nil || got != nil {
			t.Fatalf("accepted %s", path)
		}
	}
}
func TestUnsafeJSONRejected(t *testing.T) {
	for _, extra := range []string{`,"detour":"other"`, `,"tls":{"enabled":true,"certificate_path":"/secret"}`, `,"server":"other"`} {
		s := `{"outbounds":[{"type":"http","server":"proxy.example","server_port":80` + extra + `}]} `
		got, err := source.Import(context.Background(), []source.Input{{Name: "test", Data: []byte(s)}}, source.Options{})
		if err == nil || got != nil {
			t.Fatalf("accepted unsafe JSON")
		}
	}
}

func TestCandidatesAcceptedByPinnedEngine(t *testing.T) {
	fixtures := []string{"socks://user:pass@proxy.example:1080", "vless://11111111-1111-1111-1111-111111111111@proxy.example:443?security=reality&sni=example.com&fp=chrome&pbk=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA&sid=0123&flow=xtls-rprx-vision", "hysteria2://password@proxy.example:443?sni=example.com"}
	for _, fixture := range fixtures {
		got, err := source.Import(context.Background(), []source.Input{{Name: "test", Data: []byte(fixture)}}, source.Options{})
		if err != nil {
			t.Fatal(err)
		}
		cfg := append([]byte(`{"outbounds":[`), got[0].Options...)
		cfg = append(cfg, []byte(`]}`)...)
		if err := engine.Check(cfg); err != nil {
			t.Fatalf("candidate rejected by engine: %v", err)
		}
	}
}

func TestSecurityDifferencesAndFailureRedaction(t *testing.T) {
	base := "vless://11111111-1111-1111-1111-111111111111@proxy.example:443?security=tls&sni=example.com"
	got, err := source.Import(context.Background(), []source.Input{{Name: "a", Data: []byte(base)}, {Name: "b", Data: []byte(base + "&fp=chrome")}}, source.Options{})
	if err != nil || len(got) != 2 {
		t.Fatalf("security settings collapsed: %v", err)
	}
	got, err = source.Import(context.Background(), []source.Input{{Name: "a", Data: []byte(base + "\ninvalid://secret-value")}}, source.Options{})
	if err == nil || got != nil || strings.Contains(err.Error(), "secret-value") {
		t.Fatal("partial result or leaked data")
	}
}

func TestFetchCancellationAndTruncation(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	mux.HandleFunc("/short", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		io.WriteString(w, "socks://proxy.example:1080")
	})
	mux.HandleFunc("/compressed", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		io.WriteString(w, "bad")
	})
	srv := httptest.NewTLSServer(mux)
	defer srv.Close()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if got, err := source.Import(ctx, []source.Input{{Name: "a", URL: srv.URL + "/slow"}}, source.Options{Roots: roots}); err == nil || got != nil {
		t.Fatal("timeout accepted")
	}
	for _, path := range []string{"/short", "/compressed"} {
		if got, err := source.Import(context.Background(), []source.Input{{Name: "a", URL: srv.URL + path}}, source.Options{Roots: roots}); err == nil || got != nil {
			t.Fatalf("accepted %s", path)
		}
	}
}

func TestErrorCategoriesAndEquivalentReality(t *testing.T) {
	for _, tc := range []struct {
		data     string
		category source.ErrorCategory
	}{{"vless://11111111-1111-1111-1111-111111111111@proxy.example:443?security=reality&pqv=secret", source.ErrorUnsupported}, {"not a format secret", source.ErrorMalformed}, {`{"outbounds":[{"type":"socks","server":"host","server_port":1,"detour":"secret"}]}`, source.ErrorUnsupported}} {
		_, err := source.Import(context.Background(), []source.Input{{Name: "a", Data: []byte(tc.data)}}, source.Options{})
		var e *source.ImportError
		if !errors.As(err, &e) || e.Index != 0 || e.Category != tc.category || strings.Contains(err.Error(), "secret") {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	base := "vless://11111111-1111-1111-1111-111111111111@proxy.example:443?security=reality&fp=chrome&pbk=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA&sid="
	got, err := source.Import(context.Background(), []source.Input{{Name: "a", Data: []byte(base + "ABCD")}, {Name: "b", Data: []byte(base + "abcd&sni=proxy.example")}}, source.Options{})
	if err != nil || len(got) != 1 || len(got[0].Membership) != 2 {
		t.Fatalf("equivalence: %v %d", err, len(got))
	}
}

func TestTolerantImportSkipsUnsupportedAndMalformedEntries(t *testing.T) {
	input := source.Input{Name: "mixed", Data: []byte("socks://proxy.example:1080\nvless://00000000-0000-0000-0000-000000000001@proxy.example:443?security=reality&spx=secret\nnot a link"), SkipInvalid: true}
	var report source.Report
	got, err := source.Import(context.Background(), []source.Input{input}, source.Options{Report: func(r source.Report) { report = r }})
	if err != nil || len(got) != 1 || report.Unsupported != 1 || report.Malformed != 1 {
		t.Fatalf("got %d candidates, report %+v, error %v", len(got), report, err)
	}
	input.SkipInvalid = false
	if got, err := source.Import(context.Background(), []source.Input{input}, source.Options{}); err == nil || len(got) != 0 {
		t.Fatal("strict import accepted a mixed source")
	}
}

func TestTolerantJSONSkipsOnlyInvalidOutbounds(t *testing.T) {
	input := source.Input{Name: "mixed", SkipInvalid: true, Data: []byte(`{"outbounds":[{"type":"socks","server":"valid.example","server_port":1080},{"type":"vless","server":"bad.example","server_port":443,"tls":{"unknown":"secret"}}]}`)}
	var report source.Report
	got, err := source.Import(context.Background(), []source.Input{input}, source.Options{Report: func(r source.Report) { report = r }})
	if err != nil || len(got) != 1 || report.Unsupported != 1 {
		t.Fatalf("got %d candidates, report %+v, error %v", len(got), report, err)
	}
}

func TestTolerantImportRejectsAmbiguousJSONAndAllInvalidSources(t *testing.T) {
	for _, data := range []string{
		`{"outbounds":[{"type":"socks","type":"http","server":"one.invalid","server_port":1080}]}`,
		"vless://00000000-0000-0000-0000-000000000001@proxy.example:443?security=reality&spx=secret",
	} {
		got, err := source.Import(context.Background(), []source.Input{{Name: "test", Data: []byte(data), SkipInvalid: true}}, source.Options{})
		if err == nil || len(got) != 0 {
			t.Fatal("invalid source was accepted")
		}
	}
}

func TestTolerantImportSkipsDuplicateKeysOnlyInAffectedOutbound(t *testing.T) {
	data := `{"outbounds":[{"type":"socks","server":"good.invalid","server_port":1080},{"type":"socks","type":"http","server":"bad.invalid","server_port":1080}]}`
	var report source.Report
	got, err := source.Import(context.Background(), []source.Input{{Name: "test", Data: []byte(data), SkipInvalid: true}}, source.Options{Report: func(r source.Report) { report = r }})
	if err != nil || len(got) != 1 || report.Malformed != 1 {
		t.Fatalf("got %d candidates, report %+v, error %v", len(got), report, err)
	}
}

func TestImportRejectsDoubleEncodedSubscription(t *testing.T) {
	encoded := base64.StdEncoding.EncodeToString([]byte("socks://example.invalid:1080"))
	double := base64.StdEncoding.EncodeToString([]byte(encoded))
	for _, tolerant := range []bool{false, true} {
		got, err := source.Import(context.Background(), []source.Input{{Name: "test", Data: []byte(double), SkipInvalid: tolerant}}, source.Options{})
		if err == nil || len(got) != 0 {
			t.Fatalf("double encoded source accepted with skip_invalid=%v", tolerant)
		}
	}
}

func TestHTTPSubscriptionRequiresOptInAndBlocksRedirects(t *testing.T) {
	var reached atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached.Store(true)
		fmt.Fprint(w, "http://127.0.0.1:1234")
	}))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, target.URL, http.StatusFound) }))
	defer redirect.Close()
	for _, input := range []source.Input{
		{Name: "s", URL: target.URL + "/secret?token=secret"},
		{Name: "s", URL: redirect.URL + "/secret?token=secret", AllowInsecureHTTP: true},
		{Name: "s", URL: "http://user:secret@" + strings.TrimPrefix(target.URL, "http://"), AllowInsecureHTTP: true},
	} {
		_, err := source.Import(context.Background(), []source.Input{input}, source.Options{})
		if err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatalf("unsafe result: %v", err)
		}
		if reached.Load() {
			t.Fatal("unexpected request to target")
		}
	}
}

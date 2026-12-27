package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/source"
)

func TestSourceExclusionsTrackLatestImport(t *testing.T) {
	r := &PortableRuntime{}
	input := source.Input{Name: "mixed", SkipInvalid: true, Data: []byte("socks://example.invalid:1080\nunknown://not-supported.invalid:1234\nmalformed")}
	if _, err := source.Import(context.Background(), []source.Input{input}, r.observeSourceExclusions(source.Options{})); err != nil {
		t.Fatal(err)
	}
	if got := r.SourceExclusions(); got != 2 {
		t.Fatalf("got %d exclusions, want 2", got)
	}
	if got := r.SourceExclusionReasons(); got.Malformed != 1 || got.Unsupported != 1 {
		t.Fatalf("reason counts: %+v", got)
	}
	input.Data = []byte("socks://example.invalid:1080")
	if _, err := source.Import(context.Background(), []source.Input{input}, r.observeSourceExclusions(source.Options{})); err != nil {
		t.Fatal(err)
	}
	if got := r.SourceExclusions(); got != 0 {
		t.Fatalf("got %d exclusions after clean import", got)
	}
}

func TestStartupReportsAggregateExclusionsAcrossSources(t *testing.T) {
	dir := t.TempDir()
	var sources []config.Source
	for i, data := range []string{"unknown://one.invalid:1234", "unknown://two.invalid:1234"} {
		path := filepath.Join(dir, fmt.Sprintf("%d", i))
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		sources = append(sources, config.Source{Name: fmt.Sprintf("s%d", i), Path: path, SkipInvalid: true})
	}
	r := &PortableRuntime{}
	var report source.Report
	r.prepare(context.Background(), &config.Config{Sources: sources}, nil, source.Options{Report: func(value source.Report) { report = value }})
	if r.SourceExclusions() != 2 || report.Unsupported != 2 {
		t.Fatalf("got count %d and report %+v", r.SourceExclusions(), report)
	}
}

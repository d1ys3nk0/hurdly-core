package engine

import "github.com/d1ys3nk0/hurdly-core/app/internal/source"

// SourceExclusions reports how many entries were excluded in the last import.
// This number is aggregate and never identifies a source or a candidate.
func (r *PortableRuntime) SourceExclusions() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.sourceExclusions
}

func (r *PortableRuntime) observeSourceExclusions(opts source.Options) source.Options {
	upstream := opts.Report
	opts.Report = func(report source.Report) {
		r.mu.Lock()
		r.sourceExclusions = report.Malformed + report.Unsupported
		r.mu.Unlock()
		if upstream != nil {
			upstream(report)
		}
	}
	return opts
}

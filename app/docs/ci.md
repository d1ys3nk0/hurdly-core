# Continuous integration

CI checks pull requests, pushes to `main`, version tags and manual runs. The
Linux job runs formatting, vet, root and independent-module Task
checks, and race tests. Cross-builds cover Linux and Darwin on amd64 and arm64,
plus a Windows amd64 portability build. The Windows build does not establish
runtime support. All engine builds use `with_quic,with_utls`.

Jobs record the Go and Task versions they use. Pull request jobs have only
read access to repository contents, do not persist checkout credentials, and
publish no artifacts or releases.

Keep cross-builds and packaging on Linux. Use a macOS runner only for checks
that require native Apple tools or APIs. TUN integration
requires privileges and belongs in a separate explicitly provisioned lane;
ordinary CI does not open a TUN device. A hosted Actions run is required to
verify the runner environment and cannot be established by local checks alone.

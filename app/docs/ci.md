# Continuous integration

CI checks pull requests, pushes to `main`, version tags and manual runs. Native
Linux and macOS jobs run formatting, vet, root and independent-module Task
checks, and race tests. Cross-builds cover Linux and Darwin on amd64 and arm64,
plus a Windows amd64 portability build. The Windows build does not establish
runtime support. All engine builds use `with_quic,with_utls`.

Jobs record the Go and Task versions they use. Pull request jobs have only
read access to repository contents, do not persist checkout credentials, and
publish no artifacts or releases.

When macOS packaging or container targets are added, add packaging checks on a
macOS runner and container checks on a suitable Linux runner. TUN integration
requires privileges and belongs in a separate explicitly provisioned lane;
ordinary CI does not open a TUN device. A hosted Actions run is required to
verify the runner environment and cannot be established by local checks alone.

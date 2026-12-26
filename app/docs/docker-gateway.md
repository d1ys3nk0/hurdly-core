# Docker gateway

Build from the standalone application context:

```sh
docker build -t hurdly:local app
docker run --rm hurdly:local version
```

The default version is `dev`. Release builders can pass `--build-arg VERSION=v1.2.3`; pass `--build-arg REVISION=<commit>` to identify the source revision in the image label. Use only public values, never secrets. The revision defaults to `unknown`. The image embeds the engine and uses the same `with_quic,with_utls` tags as the app build. It runs as UID and GID 65532, includes the system CA bundle, and starts the executable directly so it receives termination signals. The image contains no shell.

Mount configuration and source files read-only, with permissions permitting UID 65532 to read them. Mount any credentials separately; never place them in the build context, image, build arguments, or command line. The management token must be a regular file private to the container user, as described in [management controls](management.md). Provision a private writable directory owned by UID 65532 for any state required by your configuration. Source refresh persistence is not yet wired into the runtime; see [source refresh](source-refresh.md).

For example, after preparing a compatible configuration and private files under absolute host paths:

```sh
docker run --rm --read-only \
  --mount type=bind,src=/absolute/path/config,dst=/config,readonly \
  --mount type=bind,src=/absolute/path/secrets,dst=/secrets,readonly \
  --mount type=bind,src=/absolute/path/private-state,dst=/state \
  -p 127.0.0.1:18080:8080/tcp -p 127.0.0.1:11080:1080/tcp \
  hurdly:local run /config/gateway.json
```

The configuration determines listener addresses, allowed sources, authentication, and routing. A container loopback address is not the host loopback address, and published traffic may arrive with a bridge address. Explicitly allow only intended client networks and verify the resulting access before use. The example portable configuration restricts clients to loopback and therefore does not automatically grant access to Docker bridge clients. Management binds to container loopback; run management commands in the same container network namespace with access to the private token. Readiness is distinct from a successful end-to-end transfer.

Gateway mode needs no TUN device, privileged mode, `NET_ADMIN`, PDM, or Tailscale. UDP publication and an independent watchdog from the image are planned for their respective downstream features; they are not established by this image. Do not publish a UDP port or rely on a watchdog until those features are implemented and verified.

## Local rehearsal

On OrbStack 29.4.0, an image built from commit `df919c3` ran a portable configuration on a disposable internal bridge with a synthetic HTTP exit and controlled origin. The authenticated status reported a ready pool with no source failures. HTTP forwarding, CONNECT, and SOCKS5 each returned the controlled response through the exit; its fixture observed the qualification and transfer connections. SIGTERM exited successfully, and the restarted gateway became ready and forwarded again. A management override update wrote a private state file owned by UID 65532 with mode 0600. A separate restricted-listener rehearsal on commit `a6049ff` rejected a bridge client. Synthetic token values were absent from the inspected logs and image history.

The image's bundled CA file was present and readable. This rehearsal did not exercise a TLS connection. OrbStack did not assign a host port to the attempted loopback-only publication on the internal bridge, so host-published access is not established by this test. The internal bridge results do not establish UDP relay, a watchdog, or the later Xray replacement scenarios.

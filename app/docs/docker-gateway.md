# Docker gateway

Build the image from the standalone application context, then start the default HTTP proxy:

```sh
docker build -t hurdly:local app
docker run --rm --read-only --network host hurdly:local
```

Configure a client to use `http://127.0.0.1:8080` as its HTTP proxy. The bundled configuration routes directly to destinations; it does not provide VPN tunneling or upstream proxy selection. The proxy has no authentication. The host network lets the proxy bind directly to host loopback instead of exposing an unauthenticated listener on a Docker bridge. This requires Docker host networking. On Linux, the address is on the Docker host. On OrbStack, it is in the Linux VM and is not reachable at macOS loopback; connect from the VM or use a platform-specific forwarding configuration. Other processes sharing the host network namespace can reach the proxy.

To inspect the version without starting the gateway, run `docker run --rm hurdly:local version`. For a published build, use a versioned image such as `ghcr.io/d1ys3nk0/hurdly:v0.1.0`. Use `hurdly live` inside a running managed container to check recovery progress.

The default version is `dev`. Release builders can pass `--build-arg VERSION=v1.2.3`; pass `--build-arg REVISION=<commit>` to identify the source revision in the image label. Use only public values, never secrets. The revision defaults to `unknown`. The image embeds the engine and uses the same `with_quic,with_utls` tags as the app build. It runs as UID and GID 65532, includes the system CA bundle, and starts the executable directly so it receives termination signals. The image contains no shell.

Mount configuration and source files read-only, with permissions permitting UID 65532 to read them. Mount any credentials separately; never place them in the build context, image, build arguments, or command line. The management token must be a regular file private to the container user, as described in [management controls](management.md). Provision a private writable directory owned by UID 65532 for any state required by your configuration. See [source refresh](source-refresh.md) for persistence details.

For example, after preparing a compatible configuration and private files under absolute host paths:

```sh
docker run --rm --read-only \
  --mount type=bind,src=/absolute/path/config,dst=/config,readonly \
  --mount type=bind,src=/absolute/path/secrets,dst=/secrets,readonly \
  --mount type=bind,src=/absolute/path/private-state,dst=/state \
  -p 127.0.0.1:18080:8080/tcp -p 127.0.0.1:11080:1080/tcp \
  hurdly:local run /config/gateway.json
```

### Environment inputs

Set `HURDLY_CONFIG_BASE64` to the encoded portable configuration and run the image with `run --config-env`. A subscription can reference its own encoded environment value, for example `{"name":"psg","env_base64":"HURDLY_PSG_URL_BASE64"}`. Set `HURDLY_CONTROL_TOKEN_BASE64` and `HURDLY_METRICS_TOKEN_BASE64` to enable management and authenticated scraping. File and environment inputs can be combined across roles.

Supply the variables through your deployment's secret settings. Base64 preserves input bytes, and anyone with access to the deployment settings, container environment, or Swarm service specification can read the encoded values. Restart or redeploy to change environment inputs. See [portable configuration](configuration.md) and [management controls](management.md) for validation and permissions.

The configuration determines listener addresses, allowed sources, authentication, and routing. A container loopback address is not the host loopback address, and published traffic may arrive with a bridge address. Explicitly allow only intended client networks and verify the resulting access before use. The example portable configuration restricts clients to loopback and therefore does not automatically grant access to Docker bridge clients. Management binds to container loopback; run management commands in the same container network namespace with access to the private token. Readiness is distinct from a successful end-to-end transfer.

Gateway mode needs no TUN device, privileged mode, `NET_ADMIN`, PDM, or Tailscale. See [gateway acceptance](gateway-acceptance-docker.md) for UDP and watchdog coverage.

For automatic UDP qualification, start from [the container UDP example](../examples/udp-gateway.json). Replace the subscription path and TCP target, and configure `allowed_sources` for the client network as seen inside the container. The example binds container interfaces and initially permits only loopback. Publish the HTTP and SOCKS ports on host loopback as shown above. For SOCKS UDP, configure `udp_relay` with a reachable advertised address and publish the same bounded UDP port range on the host and container. See [UDP qualification](udp.md) for relay details. Keep the subscription and configuration mounted read-only.

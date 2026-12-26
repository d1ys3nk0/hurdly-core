---

# Docker sibling gateway acceptance

A bounded synthetic rehearsal on OrbStack Docker 29.4.0 used a clean `git archive` of `c5558fd533dfc35d1bf0390b942131fdbe263650`. The application Dockerfile built Linux arm64 image `sha256:44995415f9f3bb5ef03e88881445dd6b4533fb2a70c5a7bb3a34890ffc1cc4a4`, labeled with that revision. This is fixture evidence, not production interoperability or host-published UDP evidence.

An `--internal` Docker bridge (`172.30.94.0/24`) contained a synthetic HTTP and UDP echo origin at `172.30.94.2:8090`, a second copy of the image at `172.30.94.3` running a raw sing-box SOCKS inbound on port 1081 with only a direct outbound, the portable gateway at `172.30.94.4`, and a sibling Python 3.12 client. The upstream was a fixture, not an external proxy. The gateway had a read-only root, UID/GID 65532, all capabilities dropped, and a read-only configuration mount. No host ports, TUN device or elevated privileges were used. The engine logged a missing default interface on the internal network.

The source file contained `socks5://172.30.94.3:1081`. The portable configuration used this health profile and listeners, with source `s`, pool `p`, policy `r`, and `172.30.94.0/24` allowed on each listener:

```json
{"health_profiles":[{"name":"h","rounds":1,"successes":1,"targets":[{"url":"http://172.30.94.2:8090/health","bytes":2,"timeout_ms":1000}],"udp":{"address":"172.30.94.2:8090","request":"probe-23","expected":"probe-23","timeout_ms":1000}}],"listeners":[{"name":"http","type":"http","listen":"0.0.0.0:8080","pool":"p","policy":"r","allowed_sources":["172.30.94.0/24"]},{"name":"socks","type":"socks5","listen":"0.0.0.0:1080","pool":"p","policy":"r","udp":true,"udp_relay":{"port_start":30000,"port_end":30001,"advertise_address":"172.30.94.4"},"allowed_sources":["172.30.94.0/24"]}]}
```

The controlled origin returned two bytes for the HTTP health probe and echoed UDP payloads. After startup, the sibling client received distinct response markers over HTTP forwarding, explicit HTTP CONNECT, and SOCKS5 TCP. Two SOCKS5 UDP ASSOCIATE sessions each returned their own echoed marker; after closing the first TCP control connection and waiting one second, the second reused advertised relay `172.30.94.4:30000`. The client used four-second socket timeouts and a bounded 30-attempt startup loop. Successful UDP transfer demonstrates UDP eligibility in this fixture; the management readiness snapshot was not collected. The first startup preceded the origin's readiness, so the gateway was restarted after the origin was available. The final successful transfer followed that restart.

The image was built using `docker build -t hurdly23udp6d51:fixture --build-arg REVISION=c5558fd533dfc35d1bf0390b942131fdbe263650 <clean-archive>/app`. The temporary Python fixtures and client were not retained, so these exact observations are not independently replayable from this document. This does not establish host port publication, TLS, a watchdog, source cache restart behavior, throughput, external reachability or production upstream compatibility.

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

## Guest loopback publication

A separate disposable Ubuntu guest with native Docker 29.1.3 loaded that image using `docker save` and `docker load`. The loaded image ID was `sha256:f99876c348666dbdaab03aaa252a638cb9889e36ec6dd250bfc9815a6cb1bade`; its root filesystem layer digests and revision label were recorded independently. Docker did not assign published ports to the internal-only bridge. The gateway was therefore attached to Docker's ordinary bridge for loopback publication and to the internal fixture bridge for the origin and upstream. The origin and upstream remained solely on the internal bridge. No external traffic was generated.

Guest-local connections to `127.0.0.1:18080` and `127.0.0.1:11080` returned distinct forwarding, CONNECT, and SOCKS TCP markers. Two simultaneously open SOCKS UDP associations echoed different markers through published `127.0.0.1:30000` and `:30001`; a separate sequential test demonstrated reuse of port 30000 after closing its control connection. Authenticated `hurdly status` reported `running: true`, pool `ready: true`, server `available: true`, and `source_failures: 0`. Its `blocked_reasons.pool_unavailable` counter was 1 from an earlier startup attempt and is not a current readiness state. A separate same-image watchdog reported `success` and HTTP 200; with the gateway stopped it reported `failed` and exited 1. Starting the gateway again restored all four transfer types and relay reuse. That restart used the still-present source file; the separate cached subscription test is described below. The guest loopback test does not establish reachability from the Mac host or another machine.

The following fixture inputs and commands reproduce the shape of the guest test on an isolated Linux Docker host with the required image and Python 3. Use a disposable environment, ensure the chosen subnet and ports are free, and set `D` to its Docker command. The source and token are synthetic. The temporary directory and all names below belong solely to this fixture.

```sh
D=docker
mkdir -p /tmp/hurdly23udp6d51
cd /tmp/hurdly23udp6d51
printf '%s\n' 'socks5://172.30.94.3:1081' > source.txt
printf '%s' '12345678901234567890123456789012' > token
sudo chown 65532:65532 token
chmod 600 token
cat > raw.json <<'JSON'
{"inbounds":[{"type":"socks","listen":"0.0.0.0","listen_port":1081}],"outbounds":[{"type":"direct","tag":"direct"}],"route":{"final":"direct"}}
JSON
cat > config.json <<'JSON'
{"sources":[{"name":"s","path":"/config/source.txt"}],"health_profiles":[{"name":"h","rounds":1,"successes":1,"targets":[{"url":"http://172.30.94.2:8090/health","bytes":2,"timeout_ms":1000}],"udp":{"address":"172.30.94.2:8090","request":"probe-23","expected":"probe-23","timeout_ms":1000}}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r"}],"listeners":[{"name":"http","type":"http","listen":"0.0.0.0:8080","pool":"p","policy":"r","allowed_sources":["172.30.94.0/24","172.17.0.0/16"]},{"name":"socks","type":"socks5","listen":"0.0.0.0:1080","pool":"p","policy":"r","udp":true,"udp_relay":{"port_start":30000,"port_end":30001,"advertise_address":"127.0.0.1"},"allowed_sources":["172.30.94.0/24","172.17.0.0/16"]}]}
JSON
```

The bridge CIDR `172.17.0.0/16` reflects this guest's Docker bridge; substitute the actual bridge subnet if different. Save the following as `origin.py`:

```python
import http.server, socket, threading
class Handler(http.server.BaseHTTPRequestHandler):
 def do_GET(self):
  b=b'OK' if self.path=='/health' else b'OK-'+self.path.encode(); self.send_response(200); self.send_header('Content-Length',str(len(b))); self.end_headers(); self.wfile.write(b)
 def log_message(self,*a): pass
def udp():
 s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); s.bind(('0.0.0.0',8090))
 while True:
  b,a=s.recvfrom(65535); s.sendto(b,a)
threading.Thread(target=udp,daemon=True).start()
http.server.ThreadingHTTPServer(('0.0.0.0',8090),Handler).serve_forever()
```

Save the following as `client.py` and replace `G='172.30.94.4'` with `G='127.0.0.1'`, `conn(8080)` with `conn(18080)`, and `conn(1080)` with `conn(11080)` for the guest-local published test:

```python
import socket,struct,time
G='172.30.94.4'; O='172.30.94.2'; P=8090
def conn(port): return socket.create_connection((G,port),timeout=4)
def recvuntil(s,part):
 b=b''
 while part not in b:
  x=s.recv(4096)
  if not x: break
  b+=x
 return b
def get(s,path,absolute=False):
 uri=('http://%s:%d'%(O,P) if absolute else '')+'/'+path
 s.sendall(('GET '+uri+' HTTP/1.1\r\nHost: %s:%d\r\nConnection: close\r\n\r\n'%(O,P)).encode()); b=b''
 while True:
  x=s.recv(4096)
  if not x:break
  b+=x
 assert b'OK-/'+path.encode() in b,repr(b)
def tcp_socks(cmd):
 s=conn(1080);s.sendall(b'\x05\x01\x00'); assert s.recv(2)==b'\x05\x00';s.sendall(b'\x05'+bytes([cmd])+b'\x00\x01'+socket.inet_aton(O if cmd==1 else '0.0.0.0')+struct.pack('!H',P if cmd==1 else 0)); r=b''
 while len(r)<10:r+=s.recv(10-len(r))
 assert r[:4]==b'\x05\x00\x00\x01',repr(r)
 return s,(socket.inet_ntoa(r[4:8]),struct.unpack('!H',r[8:])[0])
for attempt in range(30):
 try:
  s=conn(8080);get(s,'forward-23',True);s.close();break
 except (OSError,AssertionError): time.sleep(1)
else: raise RuntimeError('readiness timed out after 30 seconds')
print('HTTP forwarding marker OK')
s=conn(8080);s.sendall(('CONNECT %s:%d HTTP/1.1\r\nHost: %s:%d\r\n\r\n'%(O,P,O,P)).encode());r=recvuntil(s,b'\r\n\r\n');assert b' 200 ' in r,repr(r);get(s,'connect-23');s.close();print('CONNECT marker OK')
s,_=tcp_socks(1);get(s,'socks-tcp-23');s.close();print('SOCKS TCP marker OK')
def udp(marker):
 s,relay=tcp_socks(3);assert relay[0]==G and 30000<=relay[1]<=30001,relay
 u=socket.socket(socket.AF_INET,socket.SOCK_DGRAM);u.settimeout(4);u.sendto(b'\x00\x00\x00\x01'+socket.inet_aton(O)+struct.pack('!H',P)+marker,relay);r,_=u.recvfrom(1024);assert r[10:]==marker,repr(r);u.close();s.close();return relay
r=udp(b'udp-first-23');time.sleep(1);q=udp(b'udp-second-23');print('UDP ASSOCIATE markers OK; relays',r,q)
assert r==q,(r,q);print('control close and relay port reuse OK')
```

Start the fixture, allowing the origin to become ready before starting the gateway. The two networks are deliberately distinct:

```sh
$D network create --internal --subnet 172.30.94.0/24 hurdly23udp6d51
$D run -d --name h23-origin --network hurdly23udp6d51 --ip 172.30.94.2 -v "$PWD/origin.py:/origin.py:ro" python:3.12-alpine python /origin.py
$D run -d --name h23-upstream --network hurdly23udp6d51 --ip 172.30.94.3 --read-only --cap-drop ALL -v "$PWD/raw.json:/raw.json:ro" hurdly23udp6d51:fixture run /raw.json
$D run -d --name h23-gateway --network bridge --read-only --cap-drop ALL -e HURDLY_CONTROL_TOKEN_FILE=/config/token -v "$PWD:/config:ro" -p 127.0.0.1:18080:8080/tcp -p 127.0.0.1:11080:1080/tcp -p 127.0.0.1:30000-30001:30000-30001/udp hurdly23udp6d51:fixture run /config/config.json
$D network connect --ip 172.30.94.4 hurdly23udp6d51 h23-gateway
$D restart -t 1 h23-gateway
python3 client.py
$D exec h23-gateway /hurdly status
$D run --rm --network hurdly23udp6d51 --read-only --tmpfs /tmp:uid=65532,gid=65532 --cap-drop ALL hurdly23udp6d51:fixture watchdog -once -proxy http://172.30.94.4:8080 -target http://172.30.94.2:8090/health -timeout 4s -expected-bytes 2 -status-file /tmp/status.json
$D rm -f h23-gateway h23-upstream h23-origin
$D network rm hurdly23udp6d51
```

The sequential client above exercises port 30000 and reuse. The simultaneous two-port check used the following separate client while the gateway was running:

```python
import socket,struct
G="127.0.0.1"; O="172.30.94.2"; P=8090
sessions=[]
for i in range(2):
 s=socket.create_connection((G,11080),4);s.sendall(b"\x05\x01\x00");assert s.recv(2)==b"\x05\x00";s.sendall(b"\x05\x03\x00\x01\x00\x00\x00\x00\x00\x00");r=b""
 while len(r)<10:r+=s.recv(10-len(r))
 assert r[:4]==b"\x05\x00\x00\x01";relay=(socket.inet_ntoa(r[4:8]),struct.unpack("!H",r[8:])[0]);u=socket.socket(socket.AF_INET,socket.SOCK_DGRAM);u.settimeout(4);mark=("published-"+str(i)).encode();u.sendto(b"\x00\x00\x00\x01"+socket.inet_aton(O)+struct.pack("!H",P)+mark,relay);reply,_=u.recvfrom(1024);assert reply[10:]==mark;sessions.append((s,u,relay))
print("simultaneous UDP relays",[x[2] for x in sessions]);assert {x[2][1] for x in sessions}=={30000,30001}
for s,u,_ in sessions:s.close();u.close()
```

## Cached subscription restart

A separate extension of the guest fixture replaced the inline source with `https://172.30.94.5:8443/sub`, served by a task-owned Python HTTPS container on the internal bridge. Its body was the same synthetic SOCKS URL. A one-day self-signed certificate with IP subject alternative name `172.30.94.5` was mounted into the gateway and selected with `SSL_CERT_FILE`. The gateway used `HURDLY_SOURCE_STATE_FILE=/state/sources.json` with an existing UID 65532 directory mode 0700. After initial qualification and successful transfers, status showed ready and zero source failures; the state file existed with UID 65532 and mode 0600.

The gateway was stopped with Docker's normal SIGTERM, then the HTTPS feed was stopped. The unchanged gateway restarted with the same state and source URL while the origin and SOCKS fixture remained running. The upstream log recorded new TCP and UDP connections to the health origin after restart, before the client transfers. HTTP forwarding, CONNECT, SOCKS TCP and UDP markers then passed again. Status showed pool ready and server available, with `source_failures: 1` reflecting the unavailable feed. This demonstrates requalification and transfer from restored inventory in this bounded fixture; it does not prove that stale cached inventory alone qualifies a member or establish production subscription recovery.

For this extension, before creating the gateway, generate a fixture certificate and source feed in the same disposable directory:

```sh
mkdir -p state feed
sudo chown 65532:65532 state
chmod 700 state
openssl req -x509 -newkey rsa:2048 -nodes -keyout feed/key.pem -out feed/cert.pem -days 1 -subj /CN=172.30.94.5 -addext subjectAltName=IP:172.30.94.5
cp source.txt feed/sub
printf '%s\n' https://172.30.94.5:8443/sub > source.txt
```

Save this as `feed/server.py`:

```python
import http.server, ssl, os
os.chdir('/feed')
s = http.server.ThreadingHTTPServer(('0.0.0.0', 8443), http.server.SimpleHTTPRequestHandler)
c = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
c.load_cert_chain('cert.pem', 'key.pem')
s.socket = c.wrap_socket(s.socket, server_side=True)
s.serve_forever()
```

Start the feed with `docker run -d --name h23-feed --network hurdly23udp6d51 --ip 172.30.94.5 -v "$PWD/feed:/feed:ro" python:3.12-alpine python /feed/server.py`. Add `-e HURDLY_SOURCE_STATE_FILE=/state/sources.json -e SSL_CERT_FILE=/config/feed/cert.pem -v "$PWD/state:/state"` to the gateway command above. After verifying initial readiness and the state file, stop the gateway, stop the feed, start the gateway again, inspect fresh upstream health connections and rerun the client and status commands. Remove `h23-feed` with the other named fixture containers during cleanup.

## Replay of watchdog and cached restart

The commands below are reconstructed from the executed fixture commands and observations; they were not rerun as a single script after the guest was removed. Run them in a shell with `set -e` so a failed assertion stops the replay. Use the guest-local published fixture above, its synthetic `client.py` modified for ports 18080 and 11080, and its running `h23-origin`, `h23-upstream`, and `h23-gateway`. Run these before the cleanup commands above. All addresses, tokens and certificate material in this fixture are synthetic. The commands require a disposable Linux host with Python 3, OpenSSL and Docker; they make no claim about another host's network.

First check the watchdog with the existing gateway running, stop the gateway, check the failure, then start it again. The assertions require success with HTTP 200 and exit 0, followed by `failed` and exit 1. The watchdog is a separate container and does not restart the gateway:

```sh
watchdog() {
  $D run --rm --network hurdly23udp6d51 --read-only \
    --tmpfs /tmp:uid=65532,gid=65532 --cap-drop ALL \
    hurdly23udp6d51:fixture watchdog -once \
    -proxy http://172.30.94.4:8080 -target http://172.30.94.2:8090/health \
    -timeout 4s -expected-bytes 2 -status-file /tmp/status.json
}
watchdog > watchdog-success.json
python3 -c 'import json; d=json.load(open("watchdog-success.json")); assert d["result"] == "success" and d["status_code"] == 200'
$D stop -t 1 h23-gateway
watchdog > watchdog-failed.json && rc=0 || rc=$?
test "$rc" -eq 1
python3 -c 'import json; assert json.load(open("watchdog-failed.json"))["result"] == "failed"'
$D start h23-gateway
python3 client.py
```

For the cached restart, create the `state`, `feed`, certificate and `feed/server.py` shown above while the inline `source.txt` still contains the SOCKS URL. The `cp source.txt feed/sub` step must precede replacing `source.txt` with the HTTPS URL. Start the publisher, then recreate the gateway with the CA and state mounts; the source URL remains unchanged across its later restart:

```sh
$D run -d --name h23-feed --network hurdly23udp6d51 --ip 172.30.94.5 \
  -v "$PWD/feed:/feed:ro" python:3.12-alpine python /feed/server.py
feed_ready=0
for attempt in $(seq 1 30); do
  if $D exec h23-feed python -c 'import socket; socket.create_connection(("127.0.0.1", 8443), 1).close()'; then feed_ready=1; break; fi
  sleep 1
done
test "$feed_ready" -eq 1
$D rm -f h23-gateway
$D run -d --name h23-gateway --network bridge --read-only --cap-drop ALL \
  -e HURDLY_CONTROL_TOKEN_FILE=/config/token \
  -e HURDLY_SOURCE_STATE_FILE=/state/sources.json \
  -e SSL_CERT_FILE=/config/feed/cert.pem \
  -v "$PWD:/config:ro" -v "$PWD/state:/state" \
  -p 127.0.0.1:18080:8080/tcp -p 127.0.0.1:11080:1080/tcp \
  -p 127.0.0.1:30000-30001:30000-30001/udp \
  hurdly23udp6d51:fixture run /config/config.json
$D network connect --ip 172.30.94.4 hurdly23udp6d51 h23-gateway
$D restart -t 1 h23-gateway
python3 client.py
$D exec h23-gateway /hurdly status > status-before.json
python3 -c 'import json; d=json.load(open("status-before.json")); assert d["running"] and d["source_failures"] == 0 and d["pools"][0]["ready"] and d["servers"][0]["available"]'
test -f state/sources.json
python3 -c 'import os,stat; s=os.stat("state/sources.json"); assert s.st_uid == 65532 and stat.S_IMODE(s.st_mode) == 0o600'
```

After the successful first run, stop the gateway and only the feed. Keep the upstream and origin running. Record a log boundary after both stops; poll authenticated status for at most 30 seconds. Before running any client transfer, assert that the new upstream log contains both TCP and UDP health connections to the controlled origin. These log assertions distinguish fresh probes from the later transfers. Then assert the restored member is ready despite the source failure and repeat the marker transfers:

```sh
$D stop -t 5 h23-gateway
$D stop -t 2 h23-feed
before=$($D logs h23-upstream 2>&1 | wc -l | tr -d ' ')
$D start h23-gateway
ready=0
for attempt in $(seq 1 30); do
  if $D exec h23-gateway /hurdly status > status-after.json 2>/dev/null &&
     python3 -c 'import json; d=json.load(open("status-after.json")); assert d["running"] and d["source_failures"] == 1 and d["pools"][0]["ready"] and d["servers"][0]["available"]'; then
    ready=1
    break
  fi
  sleep 1
done
test "$ready" -eq 1
$D logs h23-upstream 2>&1 | tail -n "+$((before + 1))" > fresh-upstream.log
grep -q 'inbound connection to 172\.30\.94\.2:8090' fresh-upstream.log
grep -q 'inbound packet connection to 172\.30\.94\.2:8090' fresh-upstream.log
python3 client.py
$D rm -f h23-gateway h23-upstream h23-origin h23-feed
$D network rm hurdly23udp6d51
```

The original observed status after the feed outage had one source failure, a ready pool and an available server. The original upstream log showed fresh TCP and UDP origin connections after gateway startup; the client then returned its distinct HTTP, CONNECT, SOCKS TCP and UDP markers. The replay's log-boundary and JSON assertions make those observations explicit; their combined script was not independently executed.

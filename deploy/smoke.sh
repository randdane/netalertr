#!/usr/bin/env bash
# Runs netalertr:dev under the compose restrictions against a Python fake of
# dream and ntfy on the host's Docker gateway. Builds nothing; run
# `docker build -t netalertr:dev .` first. Invented data only.
set -euo pipefail
ctr="netalertr-smoke-$$"
vol="netalertr-smoke-$$"
fake_pid=""
work=$(mktemp -d)

cleanup() {
    if [ -n "$fake_pid" ]; then
        kill "$fake_pid" 2>/dev/null || true
    fi
    docker rm -f "$ctr" >/dev/null 2>&1 || true
    docker volume rm "$vol" >/dev/null 2>&1 || true
    rm -rf "$work"
}
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }

gw=$(docker network inspect bridge -f '{{(index .IPAM.Config 0).Gateway}}')
[ -n "$gw" ] || fail "no bridge gateway"

cat > "$work/fake.py" <<'PY'
import json, sys
from http.server import BaseHTTPRequestHandler, HTTPServer

def rec(mac, name, ip):
    return {"mac": mac, "name": name, "oui": "Acme", "last_ip": ip, "ip": ip,
            "network": "lan", "last_connection_network_name": "lan",
            "first_seen": 100, "last_seen": 200}

USERS = [rec("02:00:00:00:00:01", "test-device-1", "192.0.2.1"),
         rec("02:00:00:00:00:02", "test-device-2", "192.0.2.2"),
         rec("02:00:00:00:00:03", "test-device-3", "192.0.2.3")]

class H(BaseHTTPRequestHandler):
    def _send(self, body):
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
    def do_GET(self):
        if self.headers.get("X-API-KEY") != "smoke-key":
            self.send_response(401); self.send_header("Content-Length", "0"); self.end_headers(); return
        rows = USERS[:2] if self.path.endswith("/stat/sta") else USERS
        self._send({"meta": {"rc": "ok"}, "data": rows})
    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self._send({})
    def log_message(self, *a):
        pass

srv = HTTPServer((sys.argv[1], 0), H)
print(srv.server_address[1], flush=True)
srv.serve_forever()
PY

python3 "$work/fake.py" "$gw" > "$work/port" &
fake_pid=$!
for _ in $(seq 50); do
    if [ -s "$work/port" ]; then break; fi
    sleep 0.1
done
port=$(cat "$work/port")
[ -n "$port" ] || fail "fake did not start"

docker volume create "$vol" >/dev/null
docker run -d --name "$ctr" -v "$vol:/data" \
    --read-only --cap-drop ALL --security-opt no-new-privileges:true --memory 32m \
    -e UNIFI_URL="http://$gw:$port/proxy/network" -e UNIFI_API_KEY=smoke-key \
    -e NTFY_URL="http://$gw:$port" -e NTFY_TOPIC=smoke -e NTFY_TOKEN=smoke-ntfy \
    -e API_TOKEN=smoke-api \
    netalertr:dev >/dev/null

# The process's uid as the host sees it.
pid=$(docker inspect -f '{{.State.Pid}}' "$ctr")
uid=$(ps -o uid= -p "$pid" | tr -d ' ')
[ "$uid" = 10001 ] || fail "process runs as uid '$uid', want 10001"
echo "ok: process uid is $uid"

# State appears in the volume after seeding.
seeded=""
for _ in $(seq 30); do
    if docker cp "$ctr:/data/state.json" - 2>/dev/null | tar -xO 2>/dev/null | grep -Eq '"seeded": *true'; then
        seeded=1
        break
    fi
    sleep 1
done
if [ -z "$seeded" ]; then
    docker logs "$ctr" >&2 || true
    fail "no seeded state in the volume"
fi
echo "ok: state seeded in the volume"

out=$(docker exec "$ctr" /netalertr --healthcheck) || fail "healthcheck failed: $out"
echo "ok: healthcheck exit 0 ($out)"
echo "smoke passed"

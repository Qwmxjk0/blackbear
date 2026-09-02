#!/usr/bin/env bash
# Remote-client-style HTTPS access to a disposable production service, with a trusted fixture CA.
set -euo pipefail
umask 077
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "$root/scripts/test/release-archive.sh"
temporary="$(mktemp -d)"
project="blackbear-https-test-$$"
proxy="$project-proxy"
pack=""
node_image="${BLACKBEAR_RELEASE_TEST_NODE_IMAGE:-blackbear-blackbear-node}"
web_image="${BLACKBEAR_RELEASE_TEST_WEB_IMAGE:-blackbear-blackbear-web}"
version="${BLACKBEAR_RELEASE_TEST_IMAGE_VERSION:-latest}"
compose() { (cd "$pack"; COMPOSE_PROJECT_NAME="$project" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" BLACKBEAR_VERSION="$version" BLACKBEAR_WEB_PORT=0 BLACKBEAR_SECURE_COOKIES=true docker compose "$@"); }
cleanup() {
  docker rm --force "$proxy" >/dev/null 2>&1 || true
  if [[ -n "$pack" ]]; then compose down --volumes --remove-orphans >/dev/null 2>&1 || true; fi
  rm -rf -- "$temporary"
}
trap cleanup EXIT INT TERM
pack="$(prepare_release_archive "$root" "${BLACKBEAR_RELEASE_TEST_TAG:-v0.2.0}" "$temporary" "${BLACKBEAR_RELEASE_TEST_ARCHIVE:-}")"
(cd "$pack"; COMPOSE_PROJECT_NAME="$project" BLACKBEAR_NODE_IMAGE="$node_image" BLACKBEAR_WEB_IMAGE="$web_image" BLACKBEAR_VERSION="$version" BLACKBEAR_WEB_PORT=0 BLACKBEAR_SECURE_COOKIES=true ./scripts/ops/trial.sh >/dev/null)
cat > "$temporary/certificate.cnf" <<'EOF'
[req]
prompt = no
distinguished_name = dn
x509_extensions = extensions
[dn]
CN = localhost
[extensions]
subjectAltName = DNS:localhost
basicConstraints = critical,CA:TRUE
EOF
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -config "$temporary/certificate.cnf" -keyout "$temporary/server.key" -out "$temporary/server.crt" >/dev/null 2>&1
cat > "$temporary/proxy.conf" <<'EOF'
server {
  listen 443 ssl;
  server_name localhost;
  ssl_certificate /fixture/server.crt;
  ssl_certificate_key /fixture/server.key;
  location / {
    proxy_pass http://blackbear-web:80;
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-Proto https;
    proxy_connect_timeout 3s;
    proxy_read_timeout 5s;
  }
}
EOF
docker run --detach --name "$proxy" --network "${project}_default" --publish 127.0.0.1::443 --memory 64m --cpus 0.25 \
  --volume "$temporary/proxy.conf:/etc/nginx/conf.d/default.conf:ro" \
  --volume "$temporary/server.crt:/fixture/server.crt:ro" --volume "$temporary/server.key:/fixture/server.key:ro" "$web_image:$version" >/dev/null
port="$(docker inspect "$proxy" | jq -r '.[0].NetworkSettings.Ports["443/tcp"][0].HostPort')"
url="https://localhost:$port"
request() { curl --silent --show-error --fail --connect-timeout 3 --max-time 5 --cacert "$temporary/server.crt" "$@"; }
ready=false
for _attempt in {1..30}; do
  if request "$url/health/ready" > "$temporary/ready.json" 2>/dev/null; then ready=true; break; fi
  sleep 1
done
[[ "$ready" == true ]] || { echo 'HTTPS readiness failed' >&2; exit 1; }
request --dump-header "$temporary/page.headers" "$url/" > "$temporary/page.html"
grep -qi '^x-frame-options: DENY' "$temporary/page.headers"
grep -qi '^content-security-policy:' "$temporary/page.headers"
grep -qi '^cache-control: no-store' "$temporary/page.headers"
request --dump-header "$temporary/login.headers" --cookie-jar "$temporary/cookies" --header 'Content-Type: application/json' \
  --data '{"username":"https_fixture","password":"Synthetic-HTTPS-Fixture!7294"}' "$url/api/v1/auth/setup" > "$temporary/setup.json"
grep -Ei '^set-cookie:.*HttpOnly.*Secure|^set-cookie:.*Secure.*HttpOnly' "$temporary/login.headers" >/dev/null
request --cookie "$temporary/cookies" "$url/api/v1/auth/me" > "$temporary/me.json"
jq -e '.username == "https_fixture" and .role == "admin"' "$temporary/me.json" >/dev/null
echo 'HTTPS service access, certificate trust, security headers, Secure/HttpOnly session, and authenticated API passed.'

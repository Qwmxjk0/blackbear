#!/usr/bin/env bash
# Called only for the disposable containers owned by postgres-version-matrix.sh.
set -euo pipefail
container="${1:?owned PostgreSQL test container required}"
port="${2:?published fixture port required}"
[[ "$container" == blackbear-pg-*-* ]] || exit 1
fixture="$(mktemp -d)"
trap 'rm -rf -- "$fixture"' EXIT
umask 077
openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 1 -subj '/CN=Blackbear fixture CA' -keyout "$fixture/ca.key" -out "$fixture/ca.crt" >/dev/null 2>&1
openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 1 -subj '/CN=Untrusted fixture CA' -keyout "$fixture/other.key" -out "$fixture/other.crt" >/dev/null 2>&1
openssl req -new -newkey rsa:2048 -nodes -subj '/CN=localhost' -keyout "$fixture/server.key" -out "$fixture/server.csr" >/dev/null 2>&1
printf '%s\n' 'subjectAltName=DNS:localhost' 'extendedKeyUsage=serverAuth' > "$fixture/extensions"
sign() { openssl x509 -req -in "$fixture/server.csr" -CA "$fixture/ca.crt" -CAkey "$fixture/ca.key" -CAcreateserial -days "$1" -sha256 -extfile "$fixture/extensions" -out "$fixture/server.crt" >/dev/null 2>&1; }
test_tls() {
  echo "PostgreSQL TLS fixture: $1"
  SSL_CERT_FILE="$2" BLACKBEAR_TLS_HOST="$3" BLACKBEAR_TLS_EXPECT_SUCCESS="$4" BLACKBEAR_POSTGRES_PORT="$port" \
    cargo test -p blackbear-connector-postgres --test tls_matrix -- --ignored --nocapture
}
install_cert() {
  docker cp "$fixture/server.crt" "$container:/tmp/blackbear-server.crt" >/dev/null
  docker cp "$fixture/server.key" "$container:/tmp/blackbear-server.key" >/dev/null
  docker exec --user root "$container" chown postgres:postgres /tmp/blackbear-server.crt /tmp/blackbear-server.key
  docker exec --user root "$container" chmod 600 /tmp/blackbear-server.key
}
test_tls disabled "$fixture/ca.crt" localhost false
sign 1
install_cert
docker exec "$container" psql -U postgres -d blackbear_test -v ON_ERROR_STOP=1 \
  -c "ALTER SYSTEM SET ssl_cert_file='/tmp/blackbear-server.crt'" \
  -c "ALTER SYSTEM SET ssl_key_file='/tmp/blackbear-server.key'" \
  -c "ALTER SYSTEM SET ssl=on" -c 'SELECT pg_reload_conf()' >/dev/null
# Reload is asynchronous; allow its bounded fixture transition to complete.
sleep 1
test_tls trusted "$fixture/ca.crt" localhost true
test_tls hostname-mismatch "$fixture/ca.crt" 127.0.0.1 false
test_tls untrusted "$fixture/other.crt" localhost false
mkdir "$fixture/issued"
touch "$fixture/index"
printf '10\n' > "$fixture/serial"
cat > "$fixture/expired.cnf" <<EOF
[ca]
default_ca = fixture_ca
[fixture_ca]
database = $fixture/index
new_certs_dir = $fixture/issued
certificate = $fixture/ca.crt
private_key = $fixture/ca.key
serial = $fixture/serial
default_md = sha256
policy = subject_policy
[subject_policy]
commonName = supplied
[server_ext]
subjectAltName = DNS:localhost
extendedKeyUsage = serverAuth
EOF
openssl ca -batch -notext -config "$fixture/expired.cnf" -extensions server_ext \
  -startdate 20200101000000Z -enddate 20200102000000Z \
  -in "$fixture/server.csr" -out "$fixture/server.crt" >/dev/null 2>&1
install_cert
docker exec "$container" psql -U postgres -d blackbear_test -v ON_ERROR_STOP=1 -c 'SELECT pg_reload_conf()' >/dev/null
sleep 1
test_tls expired "$fixture/ca.crt" localhost false

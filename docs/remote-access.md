# Remote access to the installed service

This guide is for the persistent **Docker Compose service**, not the Vite
development server. Users should open one shared HTTPS URL directly; SSH
tunnels are an optional administrative tool, not the normal user access model.

## What listens where

| Listener | Default | Purpose |
| --- | --- | --- |
| Host web upstream | `127.0.0.1:5173` | Web console and proxied `/api` requests |
| Node API | Container network only | Application backend; no public host port |
| ClickHouse | Container network only | Telemetry storage; no public host port |
| Public HTTPS | Configured by the operator | Direct browser access for users |

`127.0.0.1` means the current machine. A loopback listener cannot accept requests
to the server's public IP, even if a firewall permits port 5173. Opening only
the firewall does not change this bind address. Conversely, binding a service
to a network interface does not configure routing, NAT, or cloud security groups.

## Temporary private administrator access

Use an SSH tunnel for first-administrator setup or diagnosis while trusted HTTPS
is not configured. First, run this in the installed Compose directory on Ubuntu
to discover the current loopback port:

```bash
docker compose port blackbear-web 80
```

If it prints `127.0.0.1:32771`, run this on the administrator's computer and keep
the terminal open:

```bash
ssh -N -L 8443:127.0.0.1:32771 ubuntu@SERVER_IP
```

Then open <http://127.0.0.1:8443>. Substitute the actual port printed by Docker
and the server's reachable VPN or public address. The browser connection is HTTP
to local loopback and then travels inside SSH; this is a temporary operator path,
not the shared pilot URL. It works for restricted bootstrap while
`BLACKBEAR_SECURE_COOKIES=false`. Before inviting pilot users, configure trusted
HTTPS, set `BLACKBEAR_SECURE_COOKIES=true`, test from their real VPN/browser
network, and stop relying on per-user tunnels.

## Same-host HTTPS reverse proxy

1. Choose the DNS name users will open, such as `blackbear.example.com`, point
   it to the server, and obtain a certificate trusted by those users. An IP URL
   needs a trusted certificate valid for that IP. Do not bypass certificate warnings.
2. Keep the Compose web upstream bound to loopback. In the existing `.env`,
   **edit only these settings**, preserving passwords and the keyring:

   ```dotenv
   BLACKBEAR_WEB_BIND_ADDRESS=127.0.0.1
   BLACKBEAR_WEB_PORT=5173
   BLACKBEAR_SECURE_COOKIES=true
   BLACKBEAR_PUBLIC_URL=https://blackbear.example.com
   ```

3. **Before enabling or reloading the proxy, restrict its HTTPS ingress to the
   operator's client address**, using the host/upstream firewall or a temporary
   proxy allowlist. An already-open port 443 can expose first-admin setup as soon
   as the proxy is enabled. Keep this restriction until setup is complete.
   Configure your host HTTPS proxy to forward to `http://127.0.0.1:5173`.
   The following Nginx server block assumes Nginx and valid certificate files
   are already installed on the host; substitute your hostname and certificate paths:

   ```nginx
   server {
       listen 443 ssl;
       server_name blackbear.example.com;
       ssl_certificate /etc/blackbear-tls/fullchain.pem;
       ssl_certificate_key /etc/blackbear-tls/privkey.pem;
       ssl_protocols TLSv1.2 TLSv1.3;

       location / {
           proxy_pass http://127.0.0.1:5173;
           proxy_http_version 1.1;
           proxy_set_header Host $host;
           proxy_set_header X-Forwarded-Proto $scheme;
           proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
           proxy_connect_timeout 5s;
           proxy_read_timeout 60s;
       }
   }
   ```

   Use a dedicated site configuration; do not replace unrelated sites. Validate
   with `sudo nginx -t` before `sudo systemctl reload nginx`. See the official
   [Nginx HTTPS configuration](https://nginx.org/en/docs/http/configuring_https_servers.html)
   and [proxy module documentation](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_pass).

4. Rerun `./scripts/ops/trial.sh` to apply the settings, check local health,
   and print the configured external URL. It preserves existing configuration
   and secrets. Keep access
   restricted to the operator until the first administrator is created through
   HTTPS. First-time setup is available to the first reachable visitor.
5. Allow intended client networks to reach TCP 443 in the host firewall and
   any upstream security group/router. Keep raw HTTP 5173 and backend/storage
   ports inaccessible to public clients. Visit the HTTPS URL from a client and
   verify setup/login; then use Admin/DBA/Viewer project permissions as appropriate.

`BLACKBEAR_SECURE_COOKIES=true` does not enable TLS on its own. It tells browsers
to send session cookies only over HTTPS. `BLACKBEAR_PUBLIC_URL` is an HTTPS
origin used in installer output; no credentials, path, query, or fragment are
allowed. Neither variable changes firewall rules or validates external reachability.

If you want the public HTTPS URL to use port 5173, use another **internal**
web port (for example `BLACKBEAR_WEB_PORT=5174`), point the proxy upstream at
`127.0.0.1:5174`, configure Nginx `listen 5173 ssl`, and set
`BLACKBEAR_PUBLIC_URL=https://blackbear.example.com:5173`. Clients must then be
allowed to reach TCP 5173. Use `https://`, not `http://`, for that listener.

This procedure assumes the HTTPS proxy runs on the same host as Compose.
The installation smoke check uses the loopback web upstream; a proxy on another
host with an exclusively private-interface bind requires a separate deployment
and validation procedure. Do not publish `0.0.0.0:5173` indiscriminately to the internet.

## Diagnose an unreachable URL

On Ubuntu:

```bash
docker compose ps
docker compose port blackbear-web 80
curl --fail http://127.0.0.1:5173/health/ready
sudo ss -lntp
```

Adjust the curl address/port for a changed internal bind. A local 200 response
only verifies the upstream. From a client, use your actual public URL:

```bash
curl --connect-timeout 5 --max-time 10 --fail https://blackbear.example.com/health/ready
```

Connection refused suggests no listener or active rejection; a timeout suggests
routing or filtering. A 502 suggests the proxy cannot reach the upstream.
Certificate errors require correcting TLS, not disabling verification. If login
does not persist, confirm you are using HTTPS with secure cookies enabled.

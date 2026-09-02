# Install Blackbear as a service on Ubuntu

Use Docker Compose to install Blackbear for users. **Do not run `dev.sh`,
`cargo run`, or `npm run dev` for this installation.** Those commands start a
synthetic development demo whose accounts disappear on restart.

The Compose deployment stores users/configuration in SQLite, telemetry in
ClickHouse, and encrypted credential envelopes with a separate host keyring.
It runs in the background with container restart policies. This is still a
Preview build: production qualification and HA support are not complete.

## 1. Check the host requirements

You need Docker Engine, the Docker Compose plugin, OpenSSL, curl, and standard Ubuntu
shell utilities. A source checkout also needs Git. Rust, Cargo, Node.js, and npm
are **not required on the host**: source builds run inside Docker.

```bash
docker --version
docker compose version
docker info >/dev/null
openssl version
curl --version
```

If Docker is missing, follow the official
[Docker Engine installation instructions for Ubuntu](https://docs.docker.com/engine/install/ubuntu/).
The user running the scripts must be able to access Docker. Docker access is
privileged; do not change socket permissions to make it world-writable.
Missing host utilities can be installed with
`sudo apt install -y ca-certificates curl openssl git` after `sudo apt update`.

Plan storage and host headroom in addition to the configured container limits:
the standard profile allows 4 GiB for ClickHouse, 2 GiB for Node, and 256 MiB for
Web. Backups need additional space. These are resource limits, not a tested
minimum hardware specification.

## 2. Stop any development demo, then install

If `./scripts/dev.sh` is running, stop it with Ctrl+C in that terminal before
using port 5173 for Compose. Demo accounts do not migrate; create the persistent
administrator during service setup. Do not delete a `data/` directory or Docker
volumes just to free a port.

For an existing source checkout:

```bash
cd /home/ubuntu/blackbear
./scripts/ops/trial.sh
```

For a downloaded release Compose pack, run the same command from the extracted
pack directory. It uses the pinned release images instead of local source
builds. Keep the original Compose project name and directory for future
start/backup/uninstall operations.

Despite its historical name, `trial.sh` installs the **persistent Compose
stack**, not the in-memory demo. It creates only missing configuration and
secrets, starts the containers, waits for local health checks, and prints the
access instructions. It refuses to replace missing secrets for existing data.
Do not overwrite `.env` or the keyring when rerunning installation.

## 3. Configure access for users

Installation initially binds the web upstream to `127.0.0.1:5173` to keep the
first-administrator setup private. **This alone is not an externally accessible
installation.** It is normal for `http://SERVER_IP:5173` to be unreachable at
this stage.

Follow [remote access and HTTPS](remote-access.md) to put an HTTPS listener in
front of the web service and set `BLACKBEAR_PUBLIC_URL`. Users then access the
HTTPS URL directly from their own computers; no SSH tunnel is needed per user.
Complete first-administrator setup while ingress is restricted to the operator,
then grant access to the intended users.

The public URL setting labels the installation banner; it does not install a
proxy, issue certificates, or open firewall rules. Local container health is
not proof that external routing, DNS, or TLS works. Test the URL from an actual
client before declaring the installation ready for users.

## 4. Operate the service

```bash
docker compose ps
docker compose logs --tail=100 blackbear-node blackbear-web
./scripts/ops/doctor.sh
```

The terminal can be closed after installation. `unless-stopped` container
restart policies apply when Docker restarts; deliberately stopped containers
remain stopped until started again. To stop the service without deleting data:

```bash
docker compose stop
```

To apply configuration or start it again:

```bash
./scripts/ops/start.sh
```

See [operations and backup](operations.md), [PostgreSQL onboarding](m1-trial.md),
[SQL Server onboarding](mssql-trial.md), and [uninstall and cleanup](uninstall.md).
Blackbear does not create database logins, grant privileges, or change monitored
database settings.

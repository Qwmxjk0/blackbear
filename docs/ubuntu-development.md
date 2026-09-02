# Develop Blackbear on Ubuntu

**For installation as a service, use the [Ubuntu service guide](ubuntu-service.md).**

These requirements apply only to `./scripts/dev.sh`, which builds from source and
runs the synthetic demo. For a persistent Docker Compose installation, follow
the [trial guide](m1-trial.md) instead; host Rust and Node.js are not required
when builds run in containers.

## Install requirements

Use your regular Ubuntu user. Use `sudo` only for the system packages below,
not for `npm`, `cargo`, rustup, or nvm.

Install native build tools:

```bash
sudo apt update
sudo apt install -y build-essential pkg-config libssl-dev cmake curl ca-certificates git
```

Install Rust and Cargo 1.85 or newer using the official
[rustup installer](https://rust-lang.org/tools/install/):

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
. "$HOME/.cargo/env"
rustc --version
cargo --version
```

If Rust is already installed but `cargo` is not found, try
`. "$HOME/.cargo/env"` first. If the installed version is too old, run
`rustup update stable` and check both versions again.

Install Node.js 24 with [nvm](https://github.com/nvm-sh/nvm#installing-and-updating):

```bash
export NVM_DIR="$HOME/.nvm"
curl -fsSL https://raw.githubusercontent.com/nvm-sh/nvm/v0.40.7/install.sh | bash
. "$NVM_DIR/nvm.sh"
nvm install 24
nvm use 24
nvm alias default 24
node --version
npm --version
```

The installer commands above download and execute scripts from their respective
projects. Review them first if required by your environment's software policy.
`node --version` must report `v24.x.x` or newer. Node.js 18 can install packages
with warnings in older checkouts but fails when Vite imports `node:util.styleText`.
The repository now rejects unsupported Node.js versions during npm installation.

## Start the demo

From your checkout (for example, `/home/ubuntu/blackbear`):

```bash
cd /home/ubuntu/blackbear
./scripts/check-dev-requirements.sh
npm --prefix web ci
./scripts/dev.sh
```

The requirements check reports all missing or outdated runtimes before either
service starts. It does not install software or verify every native library.
After switching Node.js versions, use `npm ci` to reinstall the locked web
dependencies; do not delete the lockfile.

Wait for the initial Rust compilation to finish and for
`Blackbear node listening` to appear. Keep the terminal running. On Ubuntu with
a local browser, open <http://127.0.0.1:5173> and create the first administrator
with a password of at least 12 characters.

The API uses port 3000. Its root `/` returns 404; use
<http://127.0.0.1:3000/health/live> to check liveness. Port 5173 serves the console
and proxies API requests. Demo state is held in memory and is lost on restart.

## Open from another computer

Both development listeners bind to Ubuntu's loopback address. Opening
`http://127.0.0.1:5173` on your laptop does not connect to the Ubuntu server.
Run this on the computer where your browser runs, substituting your server's
SSH address and keeping the terminal open:

```bash
ssh -N -L 15173:127.0.0.1:5173 ubuntu@YOUR_SERVER_IP
```

Open <http://127.0.0.1:15173> on that computer. Only the web port needs a tunnel;
the console's API requests use its existing proxy. No public listener or new
firewall rule for ports 3000/5173 is needed.

If `15173` is already occupied locally, choose another free local port on the
left side of `-L` and use that same port in the browser URL.

Changing `BLACKBEAR_WEB_BIND_ADDRESS` in `.env` affects Docker Compose, not
`dev.sh`. To install a shared service, use the [Ubuntu service guide](ubuntu-service.md).

## Stop or uninstall

Press Ctrl+C in the development terminal to stop the API and web console.
Stopping the demo discards its in-memory state. To clean build files, remove a
Compose installation, or deliberately erase persistent data, follow
[uninstall and cleanup](uninstall.md); each operation has a different data impact.

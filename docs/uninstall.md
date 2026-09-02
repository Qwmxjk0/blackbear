# Stop, uninstall, and clean Blackbear

Choose the operation by its data impact. **Uninstall does not mean erase all
data.** Run Compose commands from the original installation directory, with the
same Compose files, environment, and project name used to install. Keep `.env`
and configuration available: Compose still needs them to resolve this deployment.

| Operation | Result |
| --- | --- |
| `docker compose stop` | Stop services; retain containers and data |
| `docker compose down` | Remove this stack's containers/network; retain named data volumes |
| `docker compose down --volumes` | Permanently delete this stack's named data volumes |
| Clean source build artifacts | Free reproducible build files; retain configuration and data |

Docker documents removal behavior in
[the Compose down reference](https://docs.docker.com/reference/cli/docker/compose/down/).

## Stop or remove the service while keeping data

From your installation directory, inspect the deployment first:

```bash
docker compose ps
docker compose ls
```

If you used a custom `COMPOSE_PROJECT_NAME`, `-p`, `-f`, or environment file,
use that same identity for all following commands; do not assume the default
`blackbear` project is the installation you intend to remove.

Stop without removing containers:

```bash
docker compose stop
```

Or remove the containers/network while retaining persistent data:

```bash
docker compose down
```

To resume, run `./scripts/ops/start.sh`. Keep the following together as a
recoverable deployment: control database, telemetry/outbox/export volumes,
the matching host credential keyring, `.env`, configuration, and required images.
Never regenerate keys merely because containers have been removed.

## Permanently erase deployment data

**Destructive, optional:** do this only when you intend to lose users, sessions,
connections, monitor configuration, audit state, queued telemetry, exports, and
ClickHouse history. Verify the target project and a usable backup first if any
of that data must be retained. The command below is documentation, not a step
run automatically by installation or ordinary uninstall:

```bash
docker compose down --volumes
```

This removes the six volume categories declared by the standard Compose files:
`blackbear_control`, `blackbear_outbox`, `blackbear_exports`,
`blackbear_clickhouse`, and the derived `blackbear_credentials` and
`blackbear_config` copies. Actual
Docker volume names depend on the Compose project. Inspect any customized
Compose files before using `--volumes`; their additional volumes may also be removed.

It **does not delete** host bind mounts, `.env`, `config/blackbear.toml`, the host
`secrets/credentials` keyring, CA files, repository files, Docker images, or
external backups. Deleting the keyring can make retained encrypted credentials
unrecoverable. Do not delete keys while a retained backup still depends on them.

The qualified [backup procedure](operations.md#backup) requires the configured
release images to match running containers and a synchronized keyring. It is
not a universal backup path for arbitrary locally built source images. If it
rejects your source deployment, retain the volumes and configuration and use
the non-destructive `down` path; do not proceed to purge just because backup failed.

After explicitly deciding to discard all data and all backups that rely on it,
you may remove the installation directory and separately configured host paths.
Review the actual paths first; there is intentionally no automatic recursive
deletion of configuration, secrets, repositories, or backups in this guide.

## Clean a development checkout

This section applies only if you previously used the development commands.
Stop `./scripts/dev.sh` with Ctrl+C in its terminal. A demo restart loses its
in-memory accounts and telemetry, but may leave filesystem directories behind.
The same checkout could also contain data from an earlier non-demo run.

After stopping, run these commands from the checkout root to remove only
reproducible build/dependency outputs:

```bash
rm -rf -- target web/node_modules web/apps/community-console/node_modules web/apps/community-console/dist
rm -f -- web/apps/community-console/tsconfig.tsbuildinfo
```

Keep source code and lockfiles. Keep `.env`, `config/blackbear.toml`, `secrets/`,
`data/`, backups, and exports unless separately reviewed for permanent removal.
Avoid `git clean -fdx`, global `docker system prune --volumes`, and broad
`pkill node`/`killall` commands: they can affect secrets or unrelated applications.

## Other resources are separate

- Rust, Node.js, npm, Docker, and system build tools may serve other projects.
  Removing Blackbear does not require uninstalling them.
- Remove only the proxy site, DNS entry, and firewall rules created for this
  installation if they are no longer needed; preserve shared services and SSH access.
- A DBA must separately review monitored-database roles and grants after
  collection stops. Do not automatically drop logins, extensions, or change
  database settings as part of uninstall.

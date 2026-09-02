#!/usr/bin/env python3
"""Verify the Linux application image's TLS policy against disposable SQL Servers."""
import http.cookiejar
import io
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
MATRIX = [
    (15, "mcr.microsoft.com/mssql/server:2019-latest@sha256:46f719fd3457d4e7e8e5845fe00c35c20e7bae7ff1e8b9fe595f2a81029f5ba8"),
    (16, "mcr.microsoft.com/mssql/server:2022-latest@sha256:ba4c8329f48fb8f02e1416be6a930ebfd71268caee78aa985f3af4315e457c89"),
    (17, "mcr.microsoft.com/mssql/server:2025-latest@sha256:4bab24f36c1ecd48e85f7d37df26e6bf301641d84c3fe652f9a0dcc947d512e1"),
]
SA_PASSWORD = "Synthetic-TLS-SA!9264"
MONITOR_PASSWORD = "Synthetic-TLS-Monitor!4817"


def command(args, **kwargs):
    return subprocess.run(args, check=True, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, **kwargs).stdout


def main():
    project = f"blackbear-mssql-tls-{os.getpid()}"
    database_container = f"{project}-database"
    env = dict(os.environ, COMPOSE_PROJECT_NAME=project, BLACKBEAR_WEB_PORT="0",
               BLACKBEAR_NODE_IMAGE=os.environ.get("BLACKBEAR_RELEASE_TEST_NODE_IMAGE", "blackbear-blackbear-node"),
               BLACKBEAR_WEB_IMAGE=os.environ.get("BLACKBEAR_RELEASE_TEST_WEB_IMAGE", "blackbear-blackbear-web"),
               BLACKBEAR_VERSION=os.environ.get("BLACKBEAR_RELEASE_TEST_IMAGE_VERSION", "latest"),
               BLACKBEAR_TLS_CA_BUNDLE="/etc/blackbear/ca-certificates/bundle.pem")
    pack = None
    with tempfile.TemporaryDirectory(prefix=project) as directory:
        temporary = Path(directory)

        def compose(*args):
            return command(["docker", "compose", *args], cwd=pack, env=env)

        try:
            pack = Path(command([
                "bash", "-c",
                'source "$1/scripts/test/release-archive.sh"; prepare_release_archive "$1" "$2" "$3" "$4"',
                "fixture", str(ROOT), os.environ.get("BLACKBEAR_RELEASE_TEST_TAG", "v0.2.0"),
                directory, os.environ.get("BLACKBEAR_RELEASE_TEST_ARCHIVE", ""),
            ]).decode().strip())
            (temporary / "root.cnf").write_text(
                "[req]\ndistinguished_name=dn\nx509_extensions=ca\n[dn]\nCN=fixture\n"
                "[ca]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n")
            for name in ("root", "other"):
                command(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
                         "-config", "root.cnf", "-subj", f"/CN=Blackbear synthetic {name}", "-keyout", f"{name}.key",
                         "-out", f"{name}.pem"], cwd=temporary)
            command(["openssl", "req", "-new", "-key", "root.key", "-subj",
                     "/CN=Blackbear synthetic root", "-out", "root.csr"], cwd=temporary)
            (temporary / "index").write_text("")
            (temporary / "serial").write_text("01\n")
            (temporary / "expired.cnf").write_text(
                "[ca]\ndefault_ca=CA\n[CA]\ndatabase=index\nserial=serial\nnew_certs_dir=.\n"
                "certificate=root.pem\nprivate_key=root.key\ndefault_md=sha256\npolicy=policy\n"
                "x509_extensions=extensions\n[policy]\ncommonName=supplied\n"
                "[extensions]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n")
            command(["openssl", "ca", "-batch", "-selfsign", "-config", "expired.cnf",
                     "-in", "root.csr", "-startdate", "20200101000000Z", "-enddate", "20210101000000Z",
                     "-out", "expired-root.pem"], cwd=temporary)
            command(["openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes",
                     "-subj", "/CN=localhost", "-keyout", "server.key", "-out", "server.csr"], cwd=temporary)
            (temporary / "server.ext").write_text(
                "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
                "extendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost\n")
            command(["openssl", "x509", "-req", "-in", "server.csr", "-CA", "root.pem",
                     "-CAkey", "root.key", "-CAcreateserial", "-days", "1", "-sha256",
                     "-extfile", "server.ext", "-out", "server.pem"], cwd=temporary)
            (temporary / "mssql.conf").write_text(
                "[network]\ntlscert=/var/opt/mssql/server.pem\ntlskey=/var/opt/mssql/server.key\n"
                "tlsprotocols=1.2\nforceencryption=1\n")
            trust_directory = pack / "secrets/ca-certificates"
            trust_directory.mkdir(parents=True)
            trust_directory.chmod(0o755)
            bundle = trust_directory / "bundle.pem"

            def trust(*files):
                bundle.write_bytes(b"".join((temporary / file).read_bytes() for file in files))
                bundle.chmod(0o644)

            trust("other.pem", "root.pem")  # Signing root is deliberately not first.
            command(["bash", "scripts/ops/trial.sh"], cwd=pack, env=env)
            node = compose("ps", "--quiet", "blackbear-node").decode().strip()
            web = compose("ps", "--quiet", "blackbear-web").decode().strip()
            port = json.loads(command(["docker", "inspect", web]))[0]["NetworkSettings"]["Ports"]["80/tcp"][0]["HostPort"]
            base = f"http://127.0.0.1:{port}"
            opener = urllib.request.build_opener(
                urllib.request.ProxyHandler({}),
                urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

            def request(path, body=None):
                data = json.dumps(body).encode() if body is not None else None
                req = urllib.request.Request(base + path, data=data,
                                             headers={"Content-Type": "application/json"})
                try:
                    with opener.open(req, timeout=15) as response:
                        return response.status, json.load(response)
                except urllib.error.HTTPError as error:
                    return error.code, json.load(error)

            assert request("/api/v1/auth/setup", {"username": "tls_fixture", "password": "Synthetic-TLS-Admin!9274"})[0] == 201

            for major, image in MATRIX:
                command(["docker", "create", "--platform", "linux/amd64", "--name", database_container,
                         "--network", f"container:{node}", "--memory", "3g", "--cpus", "2",
                         "--env", "ACCEPT_EULA=Y", "--env", "MSSQL_PID=Developer",
                         "--env", f"MSSQL_SA_PASSWORD={SA_PASSWORD}", image])
                # Set synthetic TLS files to the SQL Server UID before its first start.
                archive = io.BytesIO()
                with tarfile.open(fileobj=archive, mode="w") as tar:
                    for name in ("server.pem", "server.key", "mssql.conf"):
                        info = tar.gettarinfo(str(temporary / name), arcname=name)
                        info.uid, info.gid, info.mode = 10001, 0, 0o600
                        with (temporary / name).open("rb") as source:
                            tar.addfile(info, source)
                command(["docker", "cp", "-", f"{database_container}:/var/opt/mssql/"], input=archive.getvalue())
                command(["docker", "start", database_container])
                sqlcmd = "/opt/mssql-tools18/bin/sqlcmd"
                if subprocess.run(["docker", "exec", database_container, "test", "-x", sqlcmd],
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode:
                    sqlcmd = "/opt/mssql-tools/bin/sqlcmd"

                def sql(query):
                    return command(["docker", "exec", database_container, sqlcmd, "-C", "-b", "-l", "3", "-t", "5",
                                    "-S", "localhost", "-U", "sa", "-P", SA_PASSWORD, "-Q", query])

                for attempt in range(120):
                    try:
                        sql("SELECT 1")
                        break
                    except subprocess.CalledProcessError:
                        time.sleep(1)
                else:
                    raise RuntimeError(f"SQL Server {major} TLS fixture did not start")
                permission = "VIEW DATABASE PERFORMANCE STATE" if major >= 16 else "VIEW DATABASE STATE"
                sql("CREATE DATABASE blackbear_tls; ALTER DATABASE blackbear_tls SET QUERY_STORE = ON; "
                    f"CREATE LOGIN blackbear_tls WITH PASSWORD='{MONITOR_PASSWORD}', CHECK_POLICY=OFF;")
                sql(f"USE blackbear_tls; CREATE USER blackbear_tls FOR LOGIN blackbear_tls; "
                    f"GRANT CONNECT TO blackbear_tls; GRANT {permission} TO blackbear_tls;")
                cases = [
                    ("trusted-multi-ca", "localhost", ("other.pem", "root.pem"), True),
                    ("hostname-mismatch", "127.0.0.1", ("root.pem",), False),
                    ("unknown-ca", "localhost", ("other.pem",), False),
                    ("expired-ca", "localhost", ("expired-root.pem",), False),
                    ("malformed-ca", "localhost", (), False),
                    ("missing-ca", "localhost", None, False),
                    ("trust-restored", "localhost", ("other.pem", "root.pem"), True),
                ]
                for label, host, roots, expected in cases:
                    if roots is None:
                        bundle.unlink()
                    elif roots:
                        trust(*roots)
                    else:
                        bundle.write_text("not a certificate\n")
                    status, connection = request("/api/v1/connections", {
                        "project_id": "tls-fixture", "name": label, "instance_id": f"tls-{major}-{label}",
                        "environment": "test", "engine": "mssql", "host": host, "port": 1433,
                        "bootstrap_database": "blackbear_tls", "username": "blackbear_tls",
                        "password": MONITOR_PASSWORD, "tls_mode": "verify-full"})
                    assert status == 201, (label, status)
                    status, result = request(f"/api/v1/connections/{connection['id']}/test", {})
                    if expected:
                        assert status == 200 and result["eligible_for_enable"], (major, label, status, result)
                    else:
                        assert status == 502 and result.get("error", {}).get("code") == "connection_test_failed", (major, label, status, result)
                    print(f"SQL Server {major}: {label} passed", flush=True)
                command(["docker", "rm", "--force", "--volumes", database_container])
            print("Linux SQL Server verified TLS matrix passed.", flush=True)
        finally:
            subprocess.run(["docker", "rm", "--force", "--volumes", database_container],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if pack is not None:
                subprocess.run(["docker", "compose", "down", "--volumes", "--remove-orphans"],
                               cwd=pack, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


if __name__ == "__main__":
    main()

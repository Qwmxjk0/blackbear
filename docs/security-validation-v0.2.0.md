# Candidate security validation — 2026-09-01

**Production gate: failed.** This records the exact local candidate, not a
published release or an approved vulnerability exception. No ignore list,
`--ignore-unfixed`, or blanket risk acceptance was applied.

## Executed audits

| Component | Tool and scope | Result |
| --- | --- | --- |
| Cargo.lock | cargo-audit 0.22.2, RustSec database | 0 vulnerabilities, 0 warnings |
| Locked web dependencies | npm audit | 0 vulnerabilities |
| Node Linux amd64 | Trivy 0.74.0, High/Critical | 30 findings, 14 distinct CVEs; failed |
| Web Linux amd64 | Trivy 0.74.0, High/Critical | 0 findings |
| Pinned ClickHouse, cached Linux arm64 image | Trivy 0.74.0, High/Critical | 0 findings; not amd64 qualification |
| Pinned credential-init, cached Linux arm64 image | Trivy 0.74.0, High/Critical | 30 findings, 14 distinct CVEs; failed |

The Node image ID is
`sha256:0ddd80117e3fbeb289ca4fe7fe21189544a0bb79043797e367518fb18913e271`.
The Web image ID is
`sha256:e3b305b5be5efacb85e637335afb683255ca2eaab0e643ae9a70e77a6c28bb31`.
These are local Docker image identifiers; do not use them as registry-qualified
pull references. Raw scanner JSON accompanies the local candidate bundle.

The outdated SQL Server Rustls/webpki dependency path was replaced by native TLS
and verified through the deployed Linux OpenSSL transport. A yanked transitive
dependency was updated. The Web runtime upgrades packages within its pinned
Alpine branch. Removing Node's curl runtime and adding a bounded internal
health probe reduced its previous 43 findings / 22 CVEs to the count above.
No fixed version was offered by the scanner for the remaining findings.

## Node triage, not applied exceptions

The review inspected installed files, module availability, dynamic linkage,
application subprocess usage, architecture, and the shipped Compose boundary.
It found the following possible dispositions. They require retained,
image-specific evidence and security acceptance before a VEX policy can clear
the scanner gate; the vulnerable packages must not be described as patched.

| CVE | Evidence and proposed disposition |
| --- | --- |
| [2023-45853](https://security-tracker.debian.org/tracker/CVE-2023-45853) | Debian excludes affected MiniZip code from Bookworm zlib binaries; MiniZip is absent |
| [2026-42496](https://security-tracker.debian.org/tracker/CVE-2026-42496), [2026-42497](https://security-tracker.debian.org/tracker/CVE-2026-42497), [2026-9538](https://security-tracker.debian.org/tracker/CVE-2026-9538) | Affected Archive::Tar module is absent |
| [2026-48962](https://security-tracker.debian.org/tracker/CVE-2026-48962) | File::GlobMapper and IO::Compress are absent |
| [2026-57433](https://security-tracker.debian.org/tracker/CVE-2026-57433) | Storable is absent |
| [2026-8376](https://security-tracker.debian.org/tracker/CVE-2026-8376) | Requires 32-bit Perl; the image has 64-bit pointers and integers |
| [2026-13221](https://security-tracker.debian.org/tracker/CVE-2026-13221), [2026-57432](https://security-tracker.debian.org/tracker/CVE-2026-57432) | Perl is present; Node neither embeds nor invokes it. Execution-path candidate, not component absence |
| [2026-41992](https://security-tracker.debian.org/tracker/CVE-2026-41992) | gzip decompression CLI is present but not invoked by Node |
| [2025-69720](https://security-tracker.debian.org/tracker/CVE-2025-69720) | Affected infocmp CLI is present but not invoked; Node does not link ncurses |
| [2026-54369](https://security-tracker.debian.org/tracker/CVE-2026-54369) | Node neither links libacl nor invokes ACL helpers |
| [2026-53613](https://security-tracker.debian.org/tracker/CVE-2026-53613) | No user-mount fstab entries; Node runs nonroot with all capabilities dropped and no-new-privileges |
| [2026-53615](https://security-tracker.debian.org/tracker/CVE-2026-53615) | Node does not link libblkid, invoke partition tools, run probing daemons, or receive device mappings |

The first seven CVEs have component/platform evidence. The remaining seven
depend on the supported execution and deployment paths, which must be reviewed
again when either changes. No remotely reachable Node path was identified by
this review; that is not proof that a package is safe for arbitrary use.

**Do not copy Node's dispositions to credential-init.** That separate helper
runs as root and invokes `install`, which links libacl. Its security assessment
remains open. A narrower runtime/helper implementation or vendor fixes may
remove findings; neither is represented as completed here.

The release workflow now scans all four services on both advertised
architectures and retains reports. SemVer promotion depends on that gate.
Local results above do not claim that this updated hosted workflow ran or that
the unbuilt application arm64 candidate passed.

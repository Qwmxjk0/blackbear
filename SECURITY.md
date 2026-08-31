# Security Policy

## Reporting a Vulnerability

Do not open a public issue for a suspected vulnerability. Use GitHub's private
[security advisory form](https://github.com/Qwmxjk0/blackbear/security/advisories/new)
and include:

- Affected version or commit
- Reproduction steps or a minimal proof of concept
- Expected and observed impact
- Whether credentials, query text, telemetry, or tenant boundaries are exposed
- Any safe mitigation already identified

Do not include production credentials or customer data. Use synthetic evidence
and redact internal hostnames and identities.

The project will acknowledge reports and coordinate fixes on a best-effort
basis. Blackbear does not currently provide response-time, disclosure-date, or
24/7 support guarantees. Please allow a reasonable remediation period before
public disclosure.

## Supported Versions

Blackbear has not reached a production release. Only the latest `main` revision
is currently maintained, and no version has an LTS or compatibility promise.

## Operational Scope

Security reports include authentication or authorization bypass, secret or query
leakage, cross-project access, unsafe collector behavior, injection, dependency
compromise, and denial of service that crosses documented resource boundaries.
General hardening suggestions may be filed publicly if they do not reveal an
exploitable condition.

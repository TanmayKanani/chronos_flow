# Security Policy

## Supported versions

Security fixes are applied to the latest minor release.

## Reporting

Do not open a public issue for a vulnerability. Contact the repository owner privately through the security advisory feature.

## Threat model

ChronosFlow executes only handlers registered in the application. It does not evaluate arbitrary Python source from job payloads.

Applications using ChronosFlow should:

- Validate payloads before submission
- Authenticate and authorize API callers
- Restrict which callers may submit which task names
- Avoid storing secrets in job payloads
- Protect the SQLite file with operating-system permissions
- Redact sensitive errors before exposing them through HTTP
- Set request-size and rate limits on the control plane
- Use subprocess/container isolation for untrusted workloads

The included FastAPI control plane is a reference surface and does not include authentication by default.

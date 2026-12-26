# Security

Report vulnerabilities privately through
[GitHub security advisories](https://github.com/viethoangcr/go-durable-objects/security/advisories/new),
not in a public issue. Include the version, how to reproduce it and the impact.

Fixes go into a new release from `main`; older minor versions are not patched
while the project is on v0.

Client ports are plaintext and unauthenticated by default. Run the `godo` command
behind trusted infrastructure. Embedded services can add TLS and authorization
hooks; see [transports and authorization](docs/guides/transports-and-auth.md).
The health listener is always plaintext and unauthenticated; keep it private.

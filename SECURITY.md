# Security and deployment boundaries

[Operations](docs/operations/README.md) · [Identity](internal/platform/identity/README.md) · [Release workflow](.github/workflows/README.md)

The reference shop is intended for synthetic data and local identities only. It must refuse deployments that would expose a demonstration identity to real traffic. No operational authentication provider or deployment credentials are included.

The implemented [local foundation](docs/decisions/foundation.md) exposes anonymous operations on 127.0.0.1. Any local process can call them. Use trusted code, local configuration and generator inputs. Nonlocal listeners, remote RPC targets and other profiles are refused. No configuration flag installs authentication. Do not expose the listeners via a proxy or port forwarding. Verify the [pinned tools](dev/README.md) before generation.

## Before accepting real traffic

* Select a trusted identity provider and validate issuer, audience, token profile, expiry and key rotation. Verify service identities separately. Authorize every resource action and replay using the current policy.
* Require verified TLS outside isolated local profiles. Pin trust roots where appropriate. Separate migration, provisioning, publisher, subscriber and application privileges. A service has no access to a neighbor's tables.
* Load secrets from the deployment environment. Keep real secrets, access-bearing URLs and sensitive payloads out of examples, images, logs, traces, errors and CI artifacts.
* Bound body sizes, request time, outbound destinations, connection pools, concurrency, retries and queue growth. Review proxy trust, cross-origin and browser credential policies for the actual client.
* Run non-root images with resource limits. Validate dependencies and images, keep an update owner and separate release permissions from pull-request checks.
* Define backup, restore, retention and deletion policies for business state, events, jobs, logs and deduplication keys. Test how recovery affects replay before enabling it.

The adopting team owns its domain names, secrets, registry, issuer, policies, isolation, recovery objectives and incident response. Review these settings when generating a product and on every relevant upgrade.

## Reporting

Report a suspected vulnerability [privately on GitHub](https://github.com/Dankosik/go-zero-backend-template/security/advisories/new) to the repository maintainer, @Dankosik. Include the affected commit, the observed impact and a minimal reproduction with synthetic data. Keep vulnerability details out of public issues and pull requests. Never include live credentials or customer data.

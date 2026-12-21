# Security and deployment boundaries

[Operations](docs/operations/README.md) · [Identity](internal/platform/identity/README.md) · [Backend handoff](docs/operations/release.md)

Use synthetic data and identities for the examples. Keep demonstration credentials and fault controls out of deployed products. The repository includes no operational identity provider or deployment credentials.

Standalone, Quotes and Rates use the [local profile](docs/decisions/foundation.md) for anonymous operations on 127.0.0.1. Any local process can call them. Use trusted code, local configuration and API contracts. Nonlocal listeners, remote RPC targets and other profiles are refused. No configuration flag installs authentication. Do not expose the listeners via a proxy or port forwarding. The [Invitations API](examples/invitations/README.md) requires its own HTTPS, issuer and database trust inputs. Verify the [pinned tools](dev/README.md) before generation.

## Before accepting real traffic

* Select a trusted identity provider and validate issuer, audience, token profile, expiry and key rotation. Verify service identities separately. Authorize every resource action and replay using the current policy.
* Require verified TLS outside isolated local profiles. Pin trust roots where appropriate. Separate migration, provisioning, publisher, subscriber and application privileges. A service has no access to a neighbor's tables.
* Load secrets from the deployment environment. Keep real secrets, access-bearing URLs and sensitive payloads out of examples, images, logs, traces, errors and CI artifacts.
* Bound body sizes, request time, outbound destinations, connection pools, concurrency, retries and queue growth. Review proxy trust, cross-origin and browser credential policies for the actual client.
* Run non-root images with resource limits. Validate dependencies and images, keep an update owner and separate release permissions from pull-request checks.
* Define backup, restore, retention and deletion policies for business state, events, jobs, logs and deduplication keys. Test how recovery affects replay before enabling it.

The adopting team owns its domain names, secrets, registry, issuer, policies, isolation, recovery objectives and incident response. Review these settings when adopting this source and on every relevant upgrade.

## Repository checks

The [database profile](internal/platform/postgres/README.md) requires verified TLS and SCRAM even in the fixture. The operator owns trust roots, server login rules and password files. Each service needs a separate database and independent migration and application logins. The test namespace uses only synthetic credentials. Keep the administrative socket private to the disposable server. Never pass application, migration or operator secrets to a neighboring process. Review privileges and new certificate connections before retiring old sessions. The [rotation and interruption tests](tests/data.md#process-failures) cover the compiled local development profile. A new mode or telemetry exporter needs its own marker checks before enabling it.

The [workflow guide](.github/workflows/README.md) identifies which revisions and checks run. Gitleaks checks the working tree in `just check`. The pull request and merge group workflow also scans the changed history. Keep scanner diagnostics redacted. A clean scan can miss private material in encoded data, logs and images.

Run `just audit` for the Go source and dependency checks in [the Just recipes](justfile). Review findings against the actual product graph, tool versions and deployment environment. Check results apply to the inputs and advisory data available at the time. A failed download or interrupted scan leaves that check unresolved.

The [image smoke](dev/smoke_image.sh) exercises one example. Before redistribution, the product owner reviews the actual shipped binary, image layers, dependencies, third-party notices and base image license terms. The template's license covers only the template. Keep any distribution evidence with the product release.

## Risk acceptance and incident response

Review changes to the workflows, dependency pins, build inputs and scanner configuration independently. Document unresolved exposure, owner, mitigation and review deadline in the affected product's release decision. A passing template check cannot authorize deployment.

On a suspected leak, stop promotion, contact the owner privately, revoke or rotate the credential and review history, logs and retained artifacts. Removing the file leaves earlier commits exposed. Investigate on a trusted machine with redaction enabled. Keep the original value out of tickets and reports.

For a new advisory on a published digest, freeze promotion, locate affected inventories and notify owners privately. Review exposure and choose a verified rollback or a patched release with a new digest. If build tooling was compromised, isolate the builder, rotate affected access and repeat verification on a clean trusted runner before resuming.

## Reporting

Report a suspected vulnerability [privately on GitHub](https://github.com/Dankosik/go-zero-backend-template/security/advisories/new) to the repository maintainer, @Dankosik. Include the affected commit, the observed impact and a minimal reproduction with synthetic data. Keep vulnerability details out of public issues and pull requests. Never include live credentials or customer data.

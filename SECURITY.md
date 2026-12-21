# Security and deployment boundaries

[Operations](docs/operations/README.md) · [Identity](internal/platform/identity/README.md) · [Backend handoff](docs/operations/release.md)

The reference shop is intended for synthetic data and local identities only. It must refuse deployments that would expose a demonstration identity to real traffic. No operational authentication provider or deployment credentials are included.

The implemented [local foundation](docs/decisions/foundation.md) exposes anonymous operations on 127.0.0.1. Any local process can call them. Use trusted code, local configuration and API contracts. Nonlocal listeners, remote RPC targets and other profiles are refused. No configuration flag installs authentication. Do not expose the listeners via a proxy or port forwarding. Verify the [pinned tools](dev/README.md) before generation.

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

The driver scans the immutable commit range once within a single invocation. It keeps the identity of the checked inputs, range and scratch directory in shell memory until the source audit. A changed identity blocks the audit. Each phase still scans the working directory, and image layers, configuration and reports have their own checks. A standalone `just security` always scans history and the checkout. Never reuse a previous result to skip a new attempt.

On failure use the phase and the command printed by the driver. Set `BASE_SHA` to the original full ancestor. A hosted PR uses its event base and contributor head for the history scan, while a local comparison ends at the tested commit. Rerun the whole hosted attempt to reproduce its range. Avoid sharing raw scanner output, private paths or proxy settings. Restore the earlier driver and scanner together to repeat every scan if the identity cannot be established.

The [workflow plan](.github/workflows/README.md) determines coverage. PRs and main pushes check for secrets. When PRs select Docker checks, the driver exercises local images and containers in `runtime` mode. [Main deep](.github/workflows/main-deep.yml) runs the full source and image scans in `images-security` when selected. Keep the results of each check separate. Backend checks cannot authorize publication.

Use `just audit-tools` and `just verify-images S/C` to check the selected command, peers and related database commands. The image check verifies the shipped binaries, scans the selected application packages, collects matching notices, checks secrets and compares the evidence with the tested image. It scans and includes the migration executable only for database selections. Omit the target to check all images. The separate source audit covers tool packages, generators and both Go manifests.

The runner synchronizes a fresh Grype snapshot in its private scratch directory. Validate the original sync time, database identity and age on every scan. Never restore the snapshot across runs. Only protected main jobs may seed public compilation and BuildKit caches. Keep private material out of intermediate layers. Verified image builds use a fresh builder without PR layer imports.

Use the locked mise tools and run `just tools`, `just audit-tools` and `just security` from a clean checkout with full history. The scanner driver needs Python 3.11 or later and curl with a working HTTPS trust store. Before scanning, it verifies the three generators and govulncheck on PATH against the project executables and tool module. If a binary is missing or mismatched, reinstall both groups and retry `just security`. The source check writes `out/reports/security.json` and per-command notices under `out/reports/notices/`. Review the listed non-Go code, third-party notices and base image license terms before redistribution. The template's license only covers the template.

* Gitleaks uses its built-in rules and disables inline allow comments. It scans the checkout and the commits introduced by the PR head or tested revision since the base. Without a base it scans the tested commit's full history. In `verify`, Gitleaks scans the image configuration and every compressed layer, including files later deleted. Scan evidence again before upload. Detection is heuristic and can miss secrets in binaries or encoded data.
* OSV-Scanner matches [go.mod](go.mod) and [dev/tools/go.mod](dev/tools/go.mod) against a local Go database. The reported dependencies must match the requirements in each module. Any affected version blocks until reviewed. Govulncheck checks each Linux command with CGO disabled, native repository tools with their tests, all four declared `tool` packages, the installed generator binaries, the Linux amd64 migration binary when installed and the executable extracted from each image. The tool module has no source packages under `./...`. Its scan must report all four roots against the same Go database. Symbol findings block even when the JSON command exits successfully. A binary symbol match alone cannot establish that the call is reachable. The [schema handoff](docs/operations/release.md#postgresql-artifacts) compares the shipped bytes to this scan and checks every migration notice.
* Syft reads the Linux amd64 child digest from the temporary loopback registry and produces both inventories together. The scan checks the Debian 13 base, Go modules and executable digest. Grype reads the saved native inventory. High, critical, unknown and known-exploited findings block. Service owners review the remaining matches. Review base support separately before promotion and stop using the image if its distribution loses support.
* Syft records settings even for disabled lookups. The producer pins neutral cache and proxy settings for the image scan and checks them before accepting the native inventory. Go builds keep their configured module access. Keep old bundles private until you review their metadata.

Each verification downloads fresh [Go](https://go.dev/doc/security/vuln/database), [OSV](https://google.github.io/osv-scanner/usage/) and [Grype](https://oss.anchore.com/docs/guides/vulnerability/database/) data as needed. The attempt owns its scratch space. Allow several GB for the Grype database. The reports record sources, sync times and hashes. The Grype hash identifies the downloaded archive. Database timestamps in the future, syncs older than six hours and Grype builds older than 48 hours block verification. Go's content modification time can be older. HTTPS and recorded hashes do not establish an independent vendor signature. No database or raw scanner logs are uploaded. Retry failed downloads with a fresh verification. Keep the release blocked if the data or scanner cannot be trusted.

The Go and OSV ZIP checks accept up to 64 MiB per download, 100,000 unique JSON records, 16 MiB per record and 256 MiB expanded per archive. If a provider changes its layout or exceeds these bounds, review the upstream snapshot before updating the limits.

The native inventory records scanner settings. Local Go and Maven cache lookups are off during the image scan. Fixed unused directory settings keep host paths out of the inventory. The scanner and verifier both reject unexpected settings. Migration notice hashes and the executable scan must follow the exact package through transfer.

## Risk acceptance and incident response

Protect changes to the workflows, locks, scanner driver and [exceptions](dev/policy/exceptions.json) with independent owner review. An exception is one JSON object in the array. Copy the exact `scanner`, `target`, `platform`, `subject`, `id`, sorted `aliases`, `component`, `version` and `severity` from the finding. Add `owner`, `exposure`, `reason`, `mitigation`, an HTTPS `issue` link, `approver`, and timezone-aware ISO 8601 `approved` and `expires` timestamps. Critical and unknown severity acceptances last at most 72 hours, others at most 14 days. Remove expired entries. Review authority comes from repository protections. A name in JSON cannot grant approval.

Commit the policy change and repeat verification. The report keeps the actual tested commit, policy hash and, for an image, the scanned manifest digest. Copy the finding's `subject` for approval. A policy edit itself changes the commit and the image revision label.

* Source govulncheck findings use `material`, the SHA-256 of the NUL-terminated records from `git ls-tree -rz --full-tree HEAD` after removing exactly the `dev/policy/exceptions.json` record. Another file or mode change invalidates this scope. The policy must be a regular file matching the tested commit.
* Binary govulncheck and OSV findings use the SHA-256 of the scanned executable or module manifest respectively.
* Grype findings use `grype_subject`. Its SHA-256 covers the source material, target, ordered base layer digests, runtime configuration excluding the verified revision label, and the exact binary hash. The final layer must contain only that binary at `/app` with the expected owner and mode. Build timestamps can change. Every new manifest still needs fresh scans and release verification.

Secrets and failed checks cannot be waived here. On a suspected leak, stop promotion, contact the owner privately, revoke or rotate the credential and review history, logs and retained artifacts. Removing the file leaves earlier commits exposed. Scanner diagnostics give the rule, line and a SHA-256 prefix of the path. Investigate on a trusted machine with redaction enabled. Keep the original value out of tickets and reports.

For a new advisory on a published digest, freeze promotion, locate affected inventories and notify owners privately. Review exposure and choose a verified rollback or a patched release with a new digest. If build tooling was compromised, isolate the builder, rotate affected access and repeat verification on a clean trusted runner before resuming.

## Reporting

Report a suspected vulnerability [privately on GitHub](https://github.com/Dankosik/go-zero-backend-template/security/advisories/new) to the repository maintainer, @Dankosik. Include the affected commit, the observed impact and a minimal reproduction with synthetic data. Keep vulnerability details out of public issues and pull requests. Never include live credentials or customer data.

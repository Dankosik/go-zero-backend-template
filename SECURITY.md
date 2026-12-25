# Security and deployment boundaries

[Operations](docs/operations/README.md) · [Identity](internal/platform/identity/README.md) · [Backend handoff](docs/operations/release.md)

Examples use synthetic data/identities; no operational IdP or deployment credentials ship here—exclude demo credentials and fault controls from products. Standalone, Quotes and Rates use the anonymous `127.0.0.1` [local profile](docs/decisions/foundation.md) (no auth flag; never proxy or port-forward; trusted code/config/contracts only). [Invitations](examples/invitations/README.md) requires HTTPS, issuer and DB trust inputs. Verify [pinned tools](dev/README.md) before generation.

## Before accepting real traffic

* Validate IdP issuer, audience, token profile, expiry and key rotation; verify service identities separately and authorize every action and replay against current policy.
* Enforce verified TLS outside local profiles (pin trust roots where appropriate); separate migration, provisioning, publisher, subscriber and app privileges with no cross-service table access.
* Load secrets from deployment env; keep secrets, access-bearing URLs and sensitive payloads out of examples, images, logs, traces, errors and CI artifacts.
* Bound body sizes, request time, outbound targets, pools, concurrency, retries and queues; review proxy trust, CORS and browser credential policies for the client.
* Run non-root images with resource limits; validate deps/images, assign an update owner and separate release permissions from PR checks.
* Define backup, restore, retention and deletion policies for state, events, jobs, logs and deduplication keys; test recovery impact on replay first.

Adopters own domains, secrets, trust roots, login/password files, registries, issuers, policies, isolation, recovery objectives and incident response—review on adoption and relevant upgrades.

## Repository checks

* **PostgreSQL:** Follows [database profile](internal/platform/postgres/README.md) with synthetic creds. Keep the disposable admin socket private, never share app/migration/operator secrets across processes and verify grants/new-cert connections before retiring old sessions. [Rotation/interruption tests](tests/data.md#process-failures) cover the local profile only; new modes or exporters need their own marker checks.
* **Scanners and audits:** See [workflow scope](.github/workflows/README.md). `just check` runs working-tree Gitleaks; PR/merge-group scans changed history. Keep diagnostics redacted—clean scans miss secrets in encoded data, logs or images. `just audit` ([justfile](justfile)) checks Go source/deps against current advisories; assess findings vs product graph, tool versions and deployment env (failed downloads or interrupted scans remain unresolved).
* **Images and licenses:** [dev/smoke_image.sh](dev/smoke_image.sh) exercises representative non-root images (Standalone, Invitations migrator, Quotes/Rates RPC). Before redistribution, owners audit binaries, layers, deps, third-party notices and base-image licenses and retain release evidence; this template’s license covers only the template.

## Risk acceptance and incident response

Independently review workflow, pin, build-input and scanner-config changes. Record unresolved exposure, owner, mitigation and deadline in the product release decision; passing template checks never authorize deployment.

* **Suspected leak:** Stop promotion, notify owner privately, revoke/rotate credentials, audit git history/logs/artifacts (deleting a file leaves earlier commits exposed), investigate on a trusted redacted host and omit raw values from tickets/reports.
* **Published-digest advisory:** Freeze promotion, locate affected inventories, notify owners privately, assess exposure and ship a verified rollback or patched digest.
* **Compromised build tooling:** Isolate builder, rotate affected access and re-verify on a clean trusted runner before resuming.

## Reporting

Report vulnerabilities [privately on GitHub](https://github.com/Dankosik/go-zero-backend-template/security/advisories/new) to `@Dankosik` with affected commit, impact and minimal synthetic repro. Keep details out of public issues/PRs; never include live credentials or customer data.

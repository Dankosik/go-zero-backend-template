# Security and deployment boundaries for nilshift

[Operations](docs/operations/README.md) · [Backend handoff](docs/operations/release.md)

Reference services in this repository use synthetic data and synthetic identities. No operational identity provider, trust root, or deployment credential ships here—exclude test fixtures, synthetic credentials, and fault controls from production builds. Local anonymous profiles exist only for isolated loopback development and must never be exposed through a proxy or network interface.

## Before accepting real traffic

* Validate identity provider issuer, audience, token profile, expiry, and key rotation; verify service-to-service identity separately and authorize every action and replay against current policy before reading protected bodies.
* Enforce verified TLS and mTLS outside isolated loopback development (pin private trust roots where appropriate); separate cluster provisioning, migration, serving, worker, and operator privileges with no cross-service table access.
* Supply secrets and certificates from the deployment environment; keep secrets, credentials, access-bearing URLs, and sensitive payloads out of source, images, logs, traces, metrics, error responses, and CI artifacts.
* Bound body sizes, request deadlines, outbound targets, connection pools, concurrency, retries, and queues; review proxy trust, CORS, and browser credential policies for client origins.
* Run non-root, read-only containers with dropped capabilities and explicit resource limits; audit dependencies, transitive licenses, and built images before redistribution; separate release permissions from PR checks.
* Define backup, restore, retention, and deletion policies for business state, events, jobs, logs, and deduplication keys; test recovery impact on replay before production use.

Adopting products and infrastructure owners remain responsible for domains, certificates, secrets, identity providers, access policies, network isolation, vulnerability triage, recovery objectives, and incident response.

## Risk acceptance and incident response

Review workflow, build-input, tool-pin, and scanner-configuration changes independently. Passing repository checks never authorizes production deployment; record any unresolved exposure with an owner, mitigation, and expiry date in the product release decision.

* **Suspected secret leak:** Stop promotion, notify the owner privately, revoke and rotate affected credentials, audit git history, logs, and artifacts (deleting a file leaves prior commits exposed), and investigate without placing raw values in tickets or reports.
* **Published-artifact advisory:** Freeze promotion, identify affected deployed digests, notify owners privately, assess reachability, and ship a verified rollback or patched digest.
* **Compromised build tooling:** Isolate the builder, rotate affected access, and re-verify on a clean trusted runner before resuming releases.

## Reporting

Report vulnerabilities in nilshift privately through [GitHub Security Advisories](https://github.com/Dankosik/nilshift/security/advisories/new) with the affected revision, impact, and a minimal synthetic reproduction. Keep security reports out of public issues and pull requests, and never include live credentials or customer data.

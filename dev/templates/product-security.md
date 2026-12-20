# Security reporting

Before sharing this repository, assign a product security owner and publish a private contact or enable private vulnerability reporting on the hosting platform. Confirm that the owner can receive a test report. Review the build workflows, release policy and required checks with that owner.

Use the product owner's private channel for security issues. If no channel is listed, ask a maintainer privately for one. Keep exploit details, logs, credentials and customer records out of public issues. Include the affected commit or image digest, expected and actual behavior, impact and a minimal reproduction with synthetic data.

The default services are for isolated local use. Review authentication, transport protection and operations before exposing a service. Keep credentials outside Git, build contexts and verification artifacts.

The image scan keeps host cache paths and Go proxy rules out of the Syft settings it records. Review old inventories before sharing a bundle. If they contain private settings, retain the original privately and create a fresh candidate with a new version.

Run `just security` on a clean revision after installing the verification tools. It scans history and the working checkout. A single PR invocation can reuse its own check of the identical commit range while rescanning the mutable checkout. Repeat a failed check from the original revision. Scanner failures and secrets cannot be waived. Keep scanner diagnostics and proxy credentials out of shared reports.

## Risk acceptance

The product security owner is responsible for [scanner exceptions](dev/policy/exceptions.json). New products start with an empty array (`[]`). Configure repository protections to require independent approval of policy changes. An approver name in JSON cannot enforce review.

1. Review the finding in the product's `security.json` report. For a temporary exception, copy its exact `scanner`, `target`, `platform`, `subject`, `id`, `aliases`, `component`, `version` and `severity` into one object in the array.
2. Record the `owner`, `exposure`, `reason`, `mitigation`, an HTTPS `issue` link and the independent `approver`. Set `approved` and `expires` to ISO 8601 timestamps with time zones. Allow at most 72 hours for Critical or Unknown severity and 14 days otherwise.
3. Commit the reviewed policy and repeat verification. Check that the intended finding shows `accepted` for the same subject. Remove the entry when the fix lands or before it expires. A changed scope requires a new decision.

# Working on the template

Read the [project status](README.md), [ownership rules](docs/architecture/README.md) and [roadmap](docs/roadmap.md) before changing an affected module. The design describes planned behavior. Check the actual implementation and available commands before claiming support.

For Stage 4 work, start with the [Messaging design and implementation guide](docs/architecture/messaging/README.md). It maps the proposed transaction boundaries, recovery procedures, failure cases and release gates to their owners.

* Write project materials in English. Use names and tests to express invariants. Keep rationale in documentation. Avoid comments in handwritten Go and tests. Preserve tool directives and never edit generated files by hand.
* Prefer go-zero conventions and supported extension points. Keep reusable integration policy separate from service-owned business decisions. Do not copy a framework feature without documenting the missing guarantee.
* Preserve independent service releases and data ownership. Keep product generation free of reference shop dependencies and synthetic identities.
* Preserve editable scaffold files and migration history. Review generated changes against the contract source and test clean regeneration.
* Test changed behavior at the layer that can observe the effect. Use the [verification plan](tests/README.md) and implemented repository checks. Report what actually ran and any unverified claims.
* Update the owning document and [decision records](docs/decisions/README.md) when a contract, default or recovery procedure changes. Update roadmap status only with implementation evidence.

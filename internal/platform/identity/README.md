# Identity and access

[Catalog](../README.md) · [Security boundary](../../../SECURITY.md)

Provide a replaceable integration with a chosen identity provider. Keycloak is a possible local OIDC example. Validate access tokens for the configured resource and issuer, enforce audience and expiry, handle key rotation and reject ambiguous identities. Define a separate profile for service credentials.

Expose a verified principal to the operation. The service checks its resource and action policy on every call, including replay. Never infer identity from a request field. Forward only the context a trusted downstream actually needs.

Exercise missing and invalid credentials, wrong audience, stale grants, key rotation and provider outage. A synthetic identity is confined to the reference environment. Real deployment requires an explicit provider and policies.

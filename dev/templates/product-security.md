# Security reporting

Before sharing this repository, assign a product security owner and publish a private contact or enable private vulnerability reporting on the hosting platform. Confirm that the owner can receive a test report. Review the build workflows, release policy and required checks with that owner.

Use the product owner's private channel for security issues. If no channel is listed, ask a maintainer privately for one. Keep exploit details, logs, credentials and customer records out of public issues. Include the affected commit or image digest, expected and actual behavior, impact and a minimal reproduction with synthetic data.

The default services are for isolated local use. Review authentication, transport protection and operations before exposing a service. Keep credentials outside Git, build contexts and verification artifacts.

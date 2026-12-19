# Local Headroom branch

Start with [the Codex stability guide](docs/CODEX_STABILITY.md). Check the current
branch, commit, dirty files, runtime version and active launch settings before
diagnosing an incident. The deployed build can lag this branch.

Use an isolated checkout and synthetic input. Keep the running proxy, user
configuration and data intact. Preserve the five launch settings, compression,
cache semantics and VPN binding. Do not retry a POST if upstream processing is
uncertain. Record the reproducer, change, tests and unresolved limitations in
the guide. Deployment is a separate decision.

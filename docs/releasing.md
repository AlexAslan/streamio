# Releasing the modules

The repository holds four Go modules that release separately: the core (`v*` tags), `objectio`
(`objectio/v*`), the CLI (`cmd/streamio/v*`) and, in its own repository, the OpenTelemetry receiver. `objectio` requires the released core (v0.1.0) and builds without a workspace; CI checks that it is tidy. The CLI
still builds only through a Go workspace (`make workspace`), until it requires released versions of the core and
`objectio`.

The CLI's `go.mod` must require a core release that no longer contains `cmd/streamio/`, or `go mod tidy` fails
with an ambiguous import. So the order matters:

1. Done: the core is tagged `v0.1.0`.
2. Done in the pull request that adds this note: `objectio/go.mod` requires v0.1.0 and is tidy. Tag `objectio/v0.0.1`.
3. In `cmd/streamio/go.mod`, require the new core and `objectio` versions, run `go mod tidy`, merge, and tag
   `cmd/streamio/v0.0.1`. Then add `/cmd/streamio` back to `.github/dependabot.yml`.
4. Bump the receiver's `go.mod` to the new versions and release it.

Before the first tag, run the release workflow by hand with publishing off to check the workspace step.

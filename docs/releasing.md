# Releasing the modules

The repository holds four Go modules that release separately: the core (`v*` tags), `objectio`
(`objectio/v*`), the CLI (`cmd/streamio/v*`) and, in its own repository, the OpenTelemetry receiver. Until the
first release that contains `rangeio`, `objectio` and the CLI build only through a Go workspace
(`make workspace`), because the versions they require do not yet contain what they import.

The CLI's `go.mod` must require a core release that no longer contains `cmd/streamio/`, or `go mod tidy` fails
with an ambiguous import. So the order matters:

1. Merge the pull requests; tag the core (`v0.0.18`), which starts the release workflow.
2. In `objectio/go.mod`, require that core version, run `go mod tidy`, merge, and tag `objectio/v0.0.1`.
3. In `cmd/streamio/go.mod`, require the new core and `objectio` versions, run `go mod tidy`, merge, and tag
   `cmd/streamio/v0.0.1`. Then add `/cmd/streamio` back to `.github/dependabot.yml`.
4. Bump the receiver's `go.mod` to the new versions and release it.

Before the first tag, run the release workflow by hand with publishing off to check the workspace step.

# Releasing the modules

The repository holds four Go modules that release separately: the core (`v*` tags), `objectio`
(`objectio/v*`), the CLI (`cmd/streamio/v*`) and, in its own repository, the OpenTelemetry receiver. `objectio` and the CLI require released versions (core v0.1.0, `objectio/v0.0.1`) and build without a workspace; CI
checks that each is tidy.

The CLI's `go.mod` must require a core release that no longer contains `cmd/streamio/` (v0.1.0 and later), or
`go mod tidy` fails with an ambiguous import. So the order matters:

1. Done: the core is tagged `v0.1.0`.
2. Done: `objectio` requires it, and `objectio/v0.0.1` is tagged.
3. Done in the pull request that adds this note: the CLI requires both and is tidy. Tag `cmd/streamio/v0.1.0`.
4. Bump the receiver's `go.mod` to the new versions and release it.

The release workflow runs only for `v*` tags and builds the binaries in a workspace linking the tagged source. It has
no manual trigger; to check a change to it, run `goreleaser release --snapshot --clean` locally with a workspace.

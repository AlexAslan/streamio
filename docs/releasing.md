# Releasing the modules

The repository holds three Go modules that release separately: the core (`v*` tags), `objectio` (`objectio/v*`)
and the CLI (`cmd/streamio/v*`). The OpenTelemetry receiver is in its own repository. `objectio` and the CLI require
released versions of the modules below them and build without a workspace; CI checks that each is tidy.

The CLI's `go.mod` must require a core release that no longer contains `cmd/streamio/` (v0.1.0 and later), or
`go mod tidy` fails with an ambiguous import. So the order matters. The latest release went out like this:

1. The core: `v0.2.0`.
2. `objectio`, requiring that core: `objectio/v0.0.2`.
3. The CLI, requiring that core: `cmd/streamio/v0.2.0`, so
   `go install github.com/AlexAslan/streamio/cmd/streamio@v0.2.0` works. It still requires `objectio` v0.0.1, which is
   enough until the CLI needs something from a later `objectio`.
4. The receiver, in its own repository, requiring the core and `objectio`: `v0.0.13`. It is released after its pull
   request merges. It has a second module in `bench/`, so run `go mod tidy` there too.

For the next release, repeat the order: tag the core, bump `objectio/go.mod` and tag it, bump `cmd/streamio/go.mod`
and tag it. Each module's tidy check fails until the module below it is tagged.

The release workflow runs only for `v*` tags and builds the binaries in a workspace linking the tagged source. It has
no manual trigger; to check a change to it, run `goreleaser release --snapshot --clean` locally with a workspace.

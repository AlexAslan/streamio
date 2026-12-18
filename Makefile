SHELL=/bin/bash

include .versions.env
export

GOPATH_BIN := $(shell go env GOBIN)
ifeq ($(strip $(GOPATH_BIN)),)
GOPATH_BIN := $(shell go env GOPATH)/bin
endif

PKG := ./...
DEFAULT_TESTS_TIMEOUT := 1m

GIT_REMOTE ?= $(shell git remote | grep -x upstream || git remote | grep -x origin || git remote | head -1)
BASE_BRANCH ?= $(shell git remote show $(GIT_REMOTE) 2>/dev/null | sed -n '/HEAD branch/s/.*: //p')
BASE_REF ?= $(if $(BASE_BRANCH),$(GIT_REMOTE)/$(BASE_BRANCH),upstream/main)

.PHONY: help build test fmt lint lint-fix lint-new-issues deps-setup-lint notices licenses-check workspace cli-test cli-lint cli-licenses-check objectio-test objectio-integration objectio-lint objectio-licenses-check objectio-tidy-check cli-tidy-check bench bench-ci bench-large

help:
	@echo "Available commands:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-20s : %s\n", $$1, $$2}'

build: workspace ## Build the streamio CLI for the host OS/arch, without Google Cloud Storage as the releases are.
	cd cmd/streamio && go build -tags objectio_no_gcs -o ../../build/streamio .

test: ## Run unit tests.
	go test -v `go list $(PKG)` -race -covermode=atomic -count=1 -shuffle=on -timeout $(DEFAULT_TESTS_TIMEOUT)

deps-setup-lint: ## Install golangci-lint. Used standalone by CI.
	curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/main/install.sh | \
		sh -s -- -b $(GOPATH_BIN) $(GOLANGCI_LINT_VERSION)

lint: ## Run linters on Go code.
	$(GOPATH_BIN)/golangci-lint run -v

lint-fix: ## Run linters and perform fixes. Preferably used in local development.
	$(GOPATH_BIN)/golangci-lint run --fix && \
	$(GOPATH_BIN)/golangci-lint run -v

lint-new-issues: ## Run linters checking only for new issues introduced compared to $(BASE_REF) (default: autodetected remote default branch). Override with `make lint-new-issues BASE_REF=<ref>`.
	$(GOPATH_BIN)/golangci-lint run --new-from-merge-base=$(BASE_REF)

fmt: ## Format Go code.
	$(GOPATH_BIN)/golangci-lint fmt

notices: ## Generate THIRD_PARTY_NOTICES.md (done automatically on release).
	scripts/third-party-notices.sh

licenses-check: ## Fail if any dependency uses a non-permissive license.
	go run github.com/google/go-licenses/v2@$(GO_LICENSES_VERSION) check ./... --allowed_licenses=MIT,BSD-3-Clause,BSD-2-Clause,Apache-2.0,ISC 2>&1 | grep -vE 'non-Go code|\.(s|h)$$' ; test $${PIPESTATUS[0]} -eq 0

# The objectio module requires the released core, which may not yet contain what it uses, so its targets run
# in a workspace that points at this checkout. go.work is gitignored; `workspace` creates it when missing.
workspace: ## Create go.work linking the core, ./cmd/streamio and ./objectio, unless one exists.
	test -f go.work || go work init . ./cmd/streamio ./objectio

objectio-tidy-check: ## Fail if objectio's go.mod or go.sum is not tidy, resolved from released versions (no workspace).
	cd objectio && GOWORK=off go mod tidy && git diff --exit-code -- go.mod go.sum

objectio-test: workspace ## Run the objectio module's unit tests.
	cd objectio && go test -v ./... -race -covermode=atomic -count=1 -shuffle=on -timeout $(DEFAULT_TESTS_TIMEOUT)

objectio-integration: workspace ## Run objectio against emulators; set FLOCI_S3_ENDPOINT, FLOCI_GCS_ENDPOINT and FLOCI_AZ_ENDPOINT (see the integration tests).
	cd objectio && go test -tags=integration -race -count=1 ./... -timeout $(DEFAULT_TESTS_TIMEOUT)

objectio-lint: workspace ## Run linters on the objectio module.
	cd objectio && $(GOPATH_BIN)/golangci-lint run -v

objectio-licenses-check: workspace ## Fail if any objectio dependency uses a non-permissive license.
	cd objectio && go run github.com/google/go-licenses/v2@$(GO_LICENSES_VERSION) check ./... --allowed_licenses=MIT,BSD-3-Clause,BSD-2-Clause,Apache-2.0,ISC 2>&1 | grep -vE 'non-Go code|\.(s|h)$$' ; test $${PIPESTATUS[0]} -eq 0

cli-tidy-check: ## Fail if the CLI's go.mod or go.sum is not tidy, resolved from released versions (no workspace).
	cd cmd/streamio && GOWORK=off go mod tidy && git diff --exit-code -- go.mod go.sum

cli-test: workspace ## Run the CLI module's unit tests, as built by default and as the releases are built (without GCS).
	cd cmd/streamio && go test ./... -race -covermode=atomic -count=1 -shuffle=on -timeout $(DEFAULT_TESTS_TIMEOUT)
	cd cmd/streamio && go test ./... -race -count=1 -shuffle=on -tags objectio_no_gcs -timeout $(DEFAULT_TESTS_TIMEOUT)

cli-lint: workspace ## Run linters on the CLI module, as built by default and as the releases are built (without GCS).
	cd cmd/streamio && $(GOPATH_BIN)/golangci-lint run -v
	cd cmd/streamio && $(GOPATH_BIN)/golangci-lint run --build-tags objectio_no_gcs

cli-licenses-check: workspace ## Fail if any dependency of the CLI uses a non-permissive license.
	cd cmd/streamio && go run github.com/google/go-licenses/v2@$(GO_LICENSES_VERSION) check . --allowed_licenses=MIT,BSD-3-Clause,BSD-2-Clause,Apache-2.0,ISC 2>&1 | grep -vE 'non-Go code|\.(s|h)$$' ; test $${PIPESTATUS[0]} -eq 0

# The benchmark targets run .github/scripts/bench.sh, the script CI runs, so a local result is comparable with the
# comment on a pull request. Results go to build/bench/<scale>/; see docs/benchmarks.md for how to read them.
bench: workspace ## Run every benchmark at the local scale, one sample each (about 90 seconds).
	STREAMIO_BENCH_SCALE=local BENCH_COUNT=1 .github/scripts/bench.sh build/bench/local

bench-ci: workspace ## Run every benchmark as CI does: the CI scale, six samples each.
	STREAMIO_BENCH_SCALE=ci .github/scripts/bench.sh build/bench/ci

bench-large: workspace ## Run the end-to-end benchmarks at the large scale (millions of rows), one sample each.
	STREAMIO_BENCH_SCALE=large BENCH_COUNT=1 BENCH_KINDS=e2e .github/scripts/bench.sh build/bench/large

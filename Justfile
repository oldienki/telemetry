# LightTelemetry monorepo recipes. Run `just --list` for an overview.

# Dev environment bootstrap.
install-deps:
    cargo check --workspace
    cd python && uv sync
    cd go/light-telemetry && go mod download

# Everything: fmt check, all unit tests, lints.
all: fmt-check test lint

# Format all code.
fmt:
    cargo fmt --all
    cd python && uv run ruff format .
    cd go/light-telemetry && gofmt -w .

# Check formatting without writing.
fmt-check:
    cargo fmt --all -- --check
    cd python && uv run ruff format --check .
    cd go/light-telemetry && test -z "$(gofmt -l .)"

# All unit tests across languages.
test: test-server test-clients

# All unit tests (alias of test-units for the original recipe).
test-units: test

# Server crate tests (memory/sqlite + env-gated pg).
test-server:
    cargo test -p light-telemetry --all-features

# All client tests (Rust, Python, Go).
test-clients:
    cargo test -p light-telemetry-client -p light-telemetry-tracing
    cd python && uv run pytest
    cd go/light-telemetry && go test ./...

# Lint everything.
lint:
    cargo clippy --workspace --all-features --all-targets -- -D warnings
    cd python && uv run ruff check . && uv run mypy light_telemetry
    cd go/light-telemetry && go vet ./...

# End-to-end: build server, emit from all clients, assert via /wait.
test-e2e *ARGS:
    python3 tests/e2e/run_e2e.py {{ARGS}}

# End-to-end against the Python server launcher.
test-e2e-py *ARGS:
    python3 tests/e2e/run_e2e.py --server python {{ARGS}}

# Run the server with defaults (memory engine).
run:
    cargo run -p light-telemetry -- --storage memory

# Run the server against SQLite.
run-sqlite db="sqlite:telemetry.db":
    cargo run -p light-telemetry -- --storage sqlite --db-url {{db}}

# Run the Python server with defaults (memory engine).
run-py:
    /bin/sh python/light-telemetry.sh --storage memory

# Run the Python server against SQLite.
run-py-sqlite db="sqlite:telemetry.db":
    /bin/sh python/light-telemetry.sh --storage sqlite --db-url {{db}}

# Bump the unified version (patch|minor|major|X.Y.Z) across all manifests.
bump-version part="patch" *ARGS="":
    python3 scripts/version_bump.py {{part}} {{ARGS}}

# Publish Rust crates to crates.io (dependency order).
publish-rust *ARGS:
    bash scripts/publish_rust.sh {{ARGS}}

# Build and publish the Python package to PyPI.
publish-python *ARGS:
    bash scripts/publish_python.sh {{ARGS}}

# Tag (and optionally push) the Go module — Go versions via git tags.
publish-go *ARGS:
    bash scripts/publish_go.sh {{ARGS}}

# Docker image name (override: IMAGE=foo/bar just docker-build).
IMAGE := env_var_or_default("IMAGE", "oldienki/light-telemetry")

# Package version from the workspace manifest.
VERSION := `grep -m1 '^version' Cargo.toml | cut -d'"' -f2`

# Build the light-telemetry server image locally.
docker-build *ARGS:
    docker build -t {{IMAGE}}:latest {{ARGS}} .

# Build and push the image to a registry (tags: latest + package version).
docker-publish-fn *ARGS:
    #!/usr/bin/env bash
    set -euo pipefail
    DRY=false
    BUILD_ARGS=()
    for arg in {{ARGS}}; do
        if [[ "$arg" == "--dry-run" ]]; then
            DRY=true
        else
            BUILD_ARGS+=("$arg")
        fi
    done
    just docker-build "${BUILD_ARGS[@]+"${BUILD_ARGS[@]}"}"
    docker tag {{IMAGE}}:latest {{IMAGE}}:{{VERSION}}
    if $DRY; then
        echo "== dry run: would push {{IMAGE}}:latest and {{IMAGE}}:{{VERSION}} =="
    else
        git-docker-publish {{IMAGE}}:latest
        git-docker-publish {{IMAGE}}:{{VERSION}}
    fi

# Publish to GHCR.
publish-ghcr *ARGS:
    IMAGE=ghcr.io/oldienki/light-telemetry just docker-publish-fn {{ARGS}}

# Publish to Docker Hub.
publish-docker *ARGS:
    IMAGE=docker.io/oldienki/light-telemetry just docker-publish-fn {{ARGS}}

# Publish all targets (Rust, Python, Go, GHCR, Docker Hub). Supports --dry-run.
publish-all *ARGS:
    #!/usr/bin/env bash
    set -euo pipefail
    DRY_ARGS=()
    GO_ARGS=("push")
    for arg in {{ARGS}}; do
        case "$arg" in
            --dry-run)
                DRY_ARGS=("--dry-run")
                GO_ARGS=("push" "--dry-run")
                ;;
            *)
                echo "unknown argument: $arg (supported: --dry-run)" >&2
                exit 2
                ;;
        esac
    done
    just publish-rust "${DRY_ARGS[@]+"${DRY_ARGS[@]}"}"
    just publish-python "${DRY_ARGS[@]+"${DRY_ARGS[@]}"}"
    just publish-go "${GO_ARGS[@]}"
    just publish-ghcr "${DRY_ARGS[@]+"${DRY_ARGS[@]}"}"
    #just publish-docker "${DRY_ARGS[@]+"${DRY_ARGS[@]}"}"


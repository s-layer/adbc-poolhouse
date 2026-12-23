# Development Guide

This document provides guidance for developers working on adbc-poolhouse.

## Setup

### Prerequisites

- [uv](https://docs.astral.sh/uv/) - Modern Python package and project manager
- Python 3.11 or later

### Initial Setup

```bash
# Install dependencies
uv sync --dev

# Install git hooks
prek install
```

## Quality Gates

All code must pass strict quality checks before committing. The unified command:

```bash
prek run --all-files  # Runs typecheck, lint, format, test
```

Or run individually:

```bash
# Type checking
uv run ty check

# Linting
uv run ruff check

# Format validation
uv run ruff format --check

# Auto-fix formatting and linting
uv run ruff format
uv run ruff check --fix

# Test suite
uv run pytest

# Test coverage
uv run pytest --cov=src/adbc_poolhouse --cov-report=term
```

### Quality Gate Details

- **ty**: Type checking, with extra rules on and warnings treated as errors. ruff's `ANN` rules cover the unannotated parameters ty doesn't report.
- **ruff check**: Linting rules (E, F, W, I, UP, B, SIM, TCH, D, ANN)
- **ruff format**: Code formatting with 100-char line length
- **pytest**: Test suite with coverage tracking

## Code Conventions

### Line Length
100 characters maximum

### Docstrings
Multi-line docstrings follow D213 format (summary on second line after opening quotes):

```python
def function():
    """
    Brief summary on the second line.

    More details here if needed.
    """
```

### Type Annotations
- ty runs with warnings as errors and extra rules on; ruff's `ANN` rules catch unannotated parameters
- Fix types rather than suppress findings. Where no type hint can say it, write `# ty: ignore[rule] -- reason`; a pyproject.toml-level exemption is the last resort
- Use `TYPE_CHECKING` blocks to avoid circular imports when needed

### Import Sorting
Automated via ruff isort (I rules) - runs as part of `ruff format`

## Development Workflow

1. Create a feature branch from `main`
2. Make code changes
3. Run quality gates: `prek run --all-files`
4. Commit with conventional commit format:
   ```
   <type>(<scope>): <message>

   Types: feat, fix, docs, chore, test, refactor, perf, style
   ```
5. Push to remote and create pull request
6. CI automatically runs on push and pull request

## Project Structure

```
adbc-poolhouse/
├── src/adbc_poolhouse/      # Package source (internal modules prefixed with _)
│   ├── __init__.py             # Public API exports
│   └── py.typed                # PEP 561 type marker
├── tests/                       # Test suite
│   ├── conftest.py             # Shared fixtures
│   └── __init__.py
├── docs/                        # Documentation source
│   ├── src/                     # Markdown pages
│   └── scripts/                 # mkdocs hooks (gen_ref_pages.py)
├── .github/                     # GitHub configuration
│   ├── workflows/
│   │   ├── ci.yml              # CI/CD pipeline
│   │   ├── docs.yml            # Docs build (PRs) and deployment (main)
│   │   ├── pr.yml              # PR coverage reporting
│   │   └── release.yml         # PyPI release pipeline
│   └── dependabot.yml          # Dependency updates
├── pyproject.toml              # Build and tool configuration
├── mkdocs.yml                  # Documentation site config
├── justfile                    # Common dev tasks (just build, just serve)
├── uv.lock                     # Locked dependencies (committed)
├── .python-version             # Python version pin (pyenv/asdf)
├── .pre-commit-config.yaml     # Pre-commit hooks (prek)
├── .cliff.toml                 # Changelog generation (git-cliff)
├── .secrets.baseline           # detect-secrets baseline
├── LICENSE                     # MIT
├── README.md                   # User documentation
├── CONTRIBUTING.md             # Contributing guide
└── DEVELOP.md                  # This file
```

## Testing

- Tests located in `tests/` directory
- Use pytest for test discovery and execution
- Fixtures defined in `tests/conftest.py` for reuse
- Test naming convention: `test_<specific_behavior>`

### Integration tests (pytest-adbc-replay)

Tests requiring real credentials are marked with `snowflake` and `databricks` pytest markers. The `conftest` will fail fast if driver-specific credential env vars are not set.

Credentials are loaded via dotenv. First copy `.env.example` to `.env` and then fill in the details.

These integration tests use [`pytest-adbc-replay`](https://github.com/paulbenschmidt/pytest-adbc-replay) to do a VCR-style record/replay of the db session, so that CI tests can run without a real Snowflake or Databricks db connection. The idea is that you will run it locally to record the cassettes, whenever it needs to change, then commit the result.

Once your `.env` is configured you can run the tests normally:

```bash
# Run Snowflake tests (requires SNOWFLAKE_* env vars)
uv run pytest --override-ini="addopts=" -m snowflake

# Record or update cassettes
uv run pytest --override-ini="addopts=" -m snowflake --adbc-record=once
```

Cassettes are committed to `tests/cassettes/` and replayed in CI without credentials.


## Building and Distribution

### Build Locally

```bash
uv build
```

Creates wheel and source distribution in `dist/`:
- `.whl` - Wheel (binary)
- `.tar.gz` - Source distribution

### Publishing to PyPI

Automated on release tag push:

```bash
git tag v1.2.3
git push origin v1.2.3
```

This triggers the release workflow which:
1. Builds distributions
2. Validates across Python versions
3. Generates changelog
4. Publishes to PyPI

Requires PyPI Trusted Publishing setup in GitHub repository settings.

## Version Management

Version is defined in `pyproject.toml` only:

```toml
[project]
version = "1.0.1"
```

Not duplicated in `__init__.py` - maintain single source of truth.

## Common Tasks

### Add a new dependency

```bash
# Development dependency
uv add --group dev <package>

# Production dependency
uv add <package>
```

Then update your code and run quality gates.

### Update dependencies

```bash
# Update all dependencies
uv sync --upgrade --dev
```

### Build and serve docs

```bash
# Build docs site (strict mode)
just build

# Start dev server with hot-reload
just serve

# Custom port
just serve 8001
```

### Generate changelog

```bash
# Preview unreleased commits
git cliff --unreleased

# Write full changelog to file
git cliff --output CHANGELOG.md
```

## Troubleshooting

### Quality gate failures
If a quality gate fails during pre-commit, the commit is aborted. Fix the issue and commit again:

```bash
prek run --all-files  # Identify the failure
# Fix the code
prek run --all-files  # Verify fix
git add .
git commit -m "fix: message"
```

When hooks are installed (`prek install`), they run automatically before each commit.

### Type checking in IDE

If your IDE shows type errors but `ty check` passes:

1. Ensure your IDE uses Python 3.11+
2. Check that your IDE is using the ty language server, not mypy or pylance
3. Verify venv is activated properly

### Slow builds

```bash
# Clear uv cache if it grows large
uv cache clean
uv cache prune
```

## Foundry Driver Management

Some ADBC backends (MySQL, ClickHouse) use drivers distributed via the ADBC Driver Foundry rather than PyPI. The `dbc` CLI manages these drivers.

### Install dbc

```bash
just install-dbc
```

This installs the `dbc` CLI if it is not already on your PATH. To install manually:

```bash
curl -LsSf https://dbc.columnar.tech/install.sh | sh
```

### Install Foundry drivers

With an active virtualenv (`uv sync` or `source .venv/bin/activate`):

```bash
just install-foundry-drivers
```

This installs the MySQL and ClickHouse drivers into `$VIRTUAL_ENV/etc/adbc/drivers/`, where `adbc_driver_manager` resolves them automatically.

### Verify installation

```bash
dbc info mysql
dbc info clickhouse
```

### Uninstall

```bash
dbc uninstall mysql
dbc uninstall clickhouse
```

## Questions?

Refer to official documentation:
- [uv](https://docs.astral.sh/uv/)
- [ty](https://docs.astral.sh/ty/)
- [ruff](https://docs.astral.sh/ruff/)
- [pytest](https://docs.pytest.org/)

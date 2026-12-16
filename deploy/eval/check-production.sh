#!/usr/bin/env bash
# Run from the repository root. Include Coolify builds and deploy scripts.
set -euo pipefail
if git grep --untracked -ilE 'eval-fixture|--all-features|WORKER_EVAL_FIXTURE_HOST|patina-eval:|deploy/eval/' -- \
    deploy .github/workflows '*[Dd]ockerfile*' '*[Cc]ontainerfile*' '*[Cc]oolify*' '*compose*.y*ml' \
    ':!deploy/eval' ':!.github/workflows/eval-scripted.yml' ':!.agents' ':!*.md'; then
    echo 'Production builds and deployments cannot enable the evaluation fixture.' >&2
    exit 1
else
    status=$?
    [[ "$status" == 1 ]] || exit "$status"
fi

# Require an explicit opt-in, including when the worker grows more features.
uv run --no-project --python '>=3.12' python - <<'PYTHON'
import tomllib
from pathlib import Path

features = tomllib.loads(Path("apps/worker/Cargo.toml").read_text())["features"]
for name, dependencies in features.items():
    if "eval-fixture" in dependencies:
        raise SystemExit(f"Worker feature {name} implicitly enables eval-fixture")
PYTHON

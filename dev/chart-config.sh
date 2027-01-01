#!/usr/bin/env bash
# Renders the Helm chart with dev/chart-values.yaml and has the configuration
# loader read what came out.
set -euo pipefail
cd "$(dirname "$0")/.."
rendered=$(mktemp -d)
trap 'rm -rf "$rendered"' EXIT
helm template pg2osync deploy/helm/pg2osync -f dev/chart-values.yaml --show-only templates/configmap.yaml |
  awk '/^  pg2osync\.toml: \|/ { inside = 1; next } inside && /^ ? ?[^ ]/ { inside = 0 } inside { sub(/^    /, ""); print }' \
    >"$rendered/pg2osync.toml"
[ -s "$rendered/pg2osync.toml" ] || { echo "the chart rendered no configuration" >&2; exit 1; }
PG2OSYNC_CHART_CONFIG="$rendered/pg2osync.toml" cargo test --locked -p pg2osync --bin pg2osync -- \
  --ignored --exact config::tests::the_config_the_chart_renders_is_read

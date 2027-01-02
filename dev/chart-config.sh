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

# Non-plain sync section names are quoted so they cannot inject TOML headers.
helm template pg2osync deploy/helm/pg2osync -f - --show-only templates/configmap.yaml <<'YAML' >"$rendered/quoted.yaml"
config:
  sync:
    "users.v2":
      table: public.users
      transform:
        email: redact
    "a]b":
      table: public.orders
      transform:
        note: redact
YAML
grep -q '\[sync\."users\.v2"\]' "$rendered/quoted.yaml"
grep -q '\[sync\."users\.v2"\.transform\]' "$rendered/quoted.yaml"
grep -q '\[sync\."a\]b"\]' "$rendered/quoted.yaml"
grep -q '\[sync\."a\]b"\.transform\]' "$rendered/quoted.yaml"

# Non-plain configs keys are refused because they become <name>.toml and source names.
for bad in "a/b" "a.b" "../escape" "a:b" "a b"; do
  if helm template pg2osync deploy/helm/pg2osync -f - --show-only templates/configmap.yaml >/dev/null 2>&1 <<YAML
configs:
  "$bad":
    sync:
      users:
        table: public.users
YAML
  then
    echo "expected helm template to refuse configs key: $bad" >&2
    exit 1
  fi
done

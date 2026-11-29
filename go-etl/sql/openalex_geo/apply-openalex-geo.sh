#!/usr/bin/env bash
set -euo pipefail

required=(
  CLICKHOUSE_ETL_WRITER_GEO_PASSWORD
  CLICKHOUSE_GO_WRITER_GEO_PASSWORD
  CLICKHOUSE_PYTHON_WRITER_GEO_PASSWORD
  CLICKHOUSE_REPORT_READER_GEO_PASSWORD
)
for name in "${required[@]}"; do
  if [[ -z "${!name:-}" ]]; then
    printf 'missing environment variable: %s\n' "$name" >&2
    exit 2
  fi
  if [[ "${!name}" == *$'\n'* ]]; then
    printf 'environment variable %s contains a newline\n' "$name" >&2
    exit 2
  fi
done

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
template="$script_dir/openalex_geo.sql.tmpl"
rendered="$(mktemp)"
trap 'rm -f "$rendered"' EXIT
chmod 600 "$rendered"

sql_escape() {
  printf '%s' "$1" | sed "s/'/''/g"
}

sed_escape() {
  printf '%s' "$1" | sed 's/[\\&|]/\\&/g'
}

sed \
  -e "s|__ETL_WRITER_GEO_PASSWORD__|$(sed_escape "$(sql_escape "$CLICKHOUSE_ETL_WRITER_GEO_PASSWORD")")|g" \
  -e "s|__GO_PIPELINE_WRITER_GEO_PASSWORD__|$(sed_escape "$(sql_escape "$CLICKHOUSE_GO_WRITER_GEO_PASSWORD")")|g" \
  -e "s|__PYTHON_PIPELINE_WRITER_GEO_PASSWORD__|$(sed_escape "$(sql_escape "$CLICKHOUSE_PYTHON_WRITER_GEO_PASSWORD")")|g" \
  -e "s|__REPORT_READER_GEO_PASSWORD__|$(sed_escape "$(sql_escape "$CLICKHOUSE_REPORT_READER_GEO_PASSWORD")")|g" \
  "$template" >"$rendered"

client="${CLICKHOUSE_CLIENT:-clickhouse-client}"
"$client" --multiquery --queries-file "$rendered"
printf 'openalex_geo schema and grants applied\n'

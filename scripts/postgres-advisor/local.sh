#!/usr/bin/env bash
# Explicit local integration only. No existing database, container or volume is used.
set -euo pipefail
if [[ ${GITHUB_ACTIONS+x} ]]; then
    echo 'PostgreSQL integration must not run in GitHub Actions' >&2
    exit 1
fi
for command in docker duckdb curl openssl python3 cargo; do
    command -v "$command" >/dev/null || { echo "missing $command" >&2; exit 1; }
done
# Never inherit a remote Docker context. Only explicit local Unix sockets qualify.
if [[ -z ${DOCKER_HOST:-} ]]; then
    for socket in "$HOME/.orbstack/run/docker.sock" "$HOME/.docker/run/docker.sock" /var/run/docker.sock; do
        if [[ -S $socket ]]; then export DOCKER_HOST="unix://$socket"; break; fi
    done
fi
[[ ${DOCKER_HOST:-} == unix://* ]] || { echo 'local Unix Docker socket required' >&2; exit 1; }
script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd "$script_dir/../.." && pwd)
image=optd-local-pg-hints:17.9-1.7.0-06dd306328c6
expected=06dd306328c67a4248f48403c50444f30959fb61ebe963248dbc2afb396fe600
build_dir=
cid=
cleanup() {
    if [[ -n $cid ]]; then docker rm -f "$cid" >/dev/null || true; cid=; fi
    if [[ -n $build_dir ]]; then rm -rf -- "$build_dir"; build_dir=; fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP
if docker image inspect "$image" >/dev/null 2>&1; then
    actual=$(docker image inspect --format '{{index .Config.Labels "org.optd.hint-source-sha256"}}' "$image")
    [[ $actual == "$expected" ]] || { echo 'refusing to replace an unrelated local image' >&2; exit 1; }
else
    build_dir=$(mktemp -d "${TMPDIR:-/tmp}/optd-pg-hints-build.XXXXXX")
    curl -fL --retry 2 --connect-timeout 20 --max-time 120 \
        https://codeload.github.com/ossc-db/pg_hint_plan/tar.gz/refs/tags/REL17_1_7_0 \
        -o "$build_dir/pg_hint_plan.tar.gz"
    actual=$(openssl dgst -sha256 "$build_dir/pg_hint_plan.tar.gz" | awk '{print $NF}')
    [[ $actual == "$expected" ]] || { echo 'pg_hint_plan release checksum mismatch' >&2; exit 1; }
    cp "$script_dir/Dockerfile" "$build_dir/Dockerfile"
    docker build --tag "$image" "$build_dir"
fi
[[ ${1:-test} == build ]] && exit 0
[[ ( ${1:-test} == test || ${1:-test} == collect-all || ${1:-test} == validate-job-pk ) && $# -le 1 ]] || { echo 'usage: bash scripts/postgres-advisor/local.sh [build|test|collect-all|validate-job-pk]' >&2; exit 1; }
mode=${1:-test}
memory=4g
[[ $mode == test ]] || memory=12g
for dataset in tpch/sf-0.1 job; do
    [[ -d $repo/optd/connectors/datafusion/data/$dataset ]] || { echo "missing repository fixtures: $dataset" >&2; exit 1; }
done
nonce=$(openssl rand -hex 16)
cid=$(docker run --rm --detach --network none --memory "$memory" --cpus 2 \
    --tmpfs /var/lib/postgresql/data:rw,size="$memory" \
    --label "org.optd.test.nonce=$nonce" \
    -e POSTGRES_USER=optd -e POSTGRES_DB=advisor -e "POSTGRES_PASSWORD=$nonce" "$image")
for ((attempt=0; attempt<60; attempt++)); do
    if docker exec "$cid" pg_isready -h 127.0.0.1 -U optd -d advisor >/dev/null 2>&1; then break; fi
    if (( attempt == 59 )); then docker logs "$cid" >&2; exit 1; fi
    sleep 1
done
pg() {
    local schema=$1
    shift
    docker exec -i -e "PGOPTIONS=-csearch_path=$schema -cstatement_timeout=120000" "$cid" \
        psql -X -q -A -t -v ON_ERROR_STOP=1 -U optd -d advisor "$@"
}
load() {
    local schema=$1 directory=$2 table=$3 escaped
    escaped=$(python3 -c "import sys; print(sys.argv[1].replace(chr(39), chr(39)*2))" "$directory/$table.parquet")
    duckdb -csv -noheader -nullvalue '' -c "SELECT * FROM read_parquet('$escaped')" |
        pg "$schema" -c "\\copy $table FROM STDIN WITH (FORMAT csv)"
}
pg public -c 'CREATE EXTENSION pg_hint_plan; SELECT version();'
pg public -f - < "$repo/optd/connectors/datafusion/scripts/tpch_postgres_schema.sql"
for table in region nation supplier customer part partsupp orders lineitem; do
    load public "$repo/optd/connectors/datafusion/data/tpch/sf-0.1" "$table"
done
pg public -f - < "$repo/optd/connectors/datafusion/scripts/tpch_postgres_indexes.sql"
pg public -c 'ANALYZE; CREATE SCHEMA job;'
pg job -f - < "$repo/scripts/job_schema_duckdb.sql"
tables=(company_type info_type movie_companies movie_info_idx title)
if [[ $mode != test ]]; then
    tables=()
    for file in "$repo"/optd/connectors/datafusion/data/job/*.parquet; do
        tables+=("$(basename "$file" .parquet)")
    done
    [[ ${#tables[@]} == 21 ]] || { echo 'expected all 21 JOB tables' >&2; exit 1; }
fi
for table in "${tables[@]}"; do
    load job "$repo/optd/connectors/datafusion/data/job" "$table"
    pg job -c "ANALYZE $table;"
done
if [[ $mode != validate-job-pk ]]; then
    pg job -c 'CREATE INDEX movie_companies_movie_id_idx ON movie_companies(movie_id); CREATE INDEX movie_companies_type_idx ON movie_companies(company_type_id); CREATE INDEX movie_info_idx_movie_id_idx ON movie_info_idx(movie_id); CREATE INDEX movie_info_idx_info_type_idx ON movie_info_idx(info_type_id);'
fi
cd "$repo"
evidence="$repo/.pi/pg-advisor/$nonce"
mkdir -p "$evidence"
filter=(--skip postgres_collect_all_benchmark_statistics --skip postgres_validate_all_job_pk)
[[ $mode != collect-all ]] || filter=(postgres_collect_all_benchmark_statistics)
[[ $mode != validate-job-pk ]] || filter=(postgres_validate_all_job_pk)
OPTD_ADVISOR_TEST_CONTAINER="$cid" OPTD_ADVISOR_TEST_NONCE="$nonce" OPTD_ADVISOR_EVIDENCE_DIR="$evidence" \
    cargo test --release -p optd-datafusion --test postgres_hints --locked -- "${filter[@]}" --ignored --nocapture

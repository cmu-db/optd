#!/usr/bin/env bash
set -euo pipefail

scripts="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

repo="$scratch/repo"
linked="$scratch/linked"
fixtures="$scratch/fixtures"
data=optd/connectors/datafusion/data
tpch="$data/tpch/sf-0.1"
job="$data/job"

# Do not inherit the caller's Git paths, hooks, or templates.
while IFS= read -r name; do unset "$name"; done < <(git rev-parse --local-env-vars)
export GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null
git init -q --template= "$repo"
git -C "$repo" -c user.name=Fixture -c user.email=fixture@example.invalid \
    commit -qm 'Create fixture repo' --allow-empty
git -C "$repo" worktree add -q --detach "$linked"

mkdir -p "$fixtures" "$scratch/bin" "$scratch/corrupt"
printf 'tiny TPC-H fixture\n' > "$fixtures/lineitem.parquet"
printf 'tiny JOB fixture\n' > "$fixtures/title.parquet"
printf 'corrupt download\n' > "$scratch/corrupt/title.parquet"
printf 'stale local fixture\n' > "$scratch/stale"
if command -v sha256sum >/dev/null; then
    hash=(sha256sum)
else
    hash=(shasum -a 256)
fi
for checkout in "$repo" "$linked"; do
    mkdir -p "$checkout/scripts"
    cp "$scripts/setup_test_data.sh" "$checkout/scripts/"
    (
        cd "$fixtures"
        "${hash[@]}" lineitem.parquet > "$checkout/scripts/tpch.sha256"
        "${hash[@]}" title.parquet > "$checkout/scripts/job.sha256"
    )
done

cat > "$scratch/bin/curl" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
while (( $# )); do
    case $1 in
        https://*) url=$1; shift ;;
        -o) output=$2; shift 2 ;;
        --retry) shift 2 ;;
        -*) shift ;;
        *) exit 2 ;;
    esac
done
file=${url##*/}
printf '%s\n' "$file" >> "$CURL_LOG"
cp "$CURL_FIXTURES/$file" "$output"
EOF
chmod +x "$scratch/bin/curl"
export PATH="$scratch/bin:$PATH" CURL_FIXTURES="$fixtures" CURL_LOG="$scratch/curl.log"

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

assert_missing() {
    [[ ! -e $1 && ! -L $1 ]] || fail "Expected no file at $1"
}

expect_sha_mismatch() {
    local output
    if output=$(bash "$1/scripts/setup_test_data.sh" job 2>&1); then
        fail 'Setup accepted a file with the wrong SHA-256'
    fi
    grep -qF 'SHA-256 mismatch' <<< "$output" || fail "$output"
}

check_fixtures() {
    local checkout=$1
    cmp "$fixtures/lineitem.parquet" "$checkout/$tpch/lineitem.parquet"
    cmp "$fixtures/title.parquet" "$checkout/$job/title.parquet"
    cmp "$checkout/scripts/tpch.sha256" "$checkout/$tpch/.verified.sha256"
    cmp "$checkout/scripts/job.sha256" "$checkout/$job/.verified.sha256"
}

CURL_FIXTURES="$scratch/corrupt" expect_sha_mismatch "$repo"
cmp <(printf 'title.parquet\n') "$CURL_LOG"
assert_missing "$repo/$job/title.parquet"
assert_missing "$repo/$job/.verified.sha256"
cache="$repo/.git/optd-test-data"
if [[ -d $cache ]]; then
    published=$(find "$cache" -name title.parquet -print)
    [[ -z $published ]] || fail "Corrupt fixture was published at $published"
fi

: > "$CURL_LOG"
bash "$repo/scripts/setup_test_data.sh"
check_fixtures "$repo"
cmp <(printf 'lineitem.parquet\ntitle.parquet\n') <(LC_ALL=C sort "$CURL_LOG")
: > "$CURL_LOG"
bash "$repo/scripts/setup_test_data.sh"
check_fixtures "$repo"
assert_missing "$linked/$data"

bash "$linked/scripts/setup_test_data.sh"
check_fixtures "$linked"

cp "$scratch/stale" "$repo/$job/title.parquet"
rm "$repo/$tpch/lineitem.parquet"
bash "$linked/scripts/setup_test_data.sh"
check_fixtures "$linked"
assert_missing "$repo/$tpch/lineitem.parquet"
expect_sha_mismatch "$repo"
cmp "$scratch/stale" "$repo/$job/title.parquet"

bash "$repo/scripts/setup_test_data.sh" tpch
cmp "$fixtures/lineitem.parquet" "$repo/$tpch/lineitem.parquet"
check_fixtures "$linked"
[[ ! -s $CURL_LOG ]] || fail 'Expected no downloads after the cache was populated'
reject_output() {
    if bash "$repo/scripts/setup_test_data.sh" job "$1"; then
        fail "Accepted unsafe output at $1"
    fi
}

mkdir "$scratch/target" "$scratch/output"
ln -s "$scratch/target" "$scratch/link"
reject_output "$scratch/link/"
reject_output "$scratch/link/."
assert_missing "$scratch/target/title.parquet"
ln -s "$scratch/target" "$scratch/output/.verified.sha256"
reject_output "$scratch/output"
assert_missing "$scratch/output/title.parquet"
unlink "$scratch/output/.verified.sha256"
mkdir "$scratch/output/.verified.sha256"
reject_output "$scratch/output"
assert_missing "$scratch/output/title.parquet"

touch -t 209901010000 "$linked/$job/title.parquet"
reject_output "$linked/$job"
echo 'setup_test_data.sh behavioral tests passed'

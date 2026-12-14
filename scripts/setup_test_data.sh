#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
data=optd/connectors/datafusion/data
common=$(git rev-parse --git-common-dir)
cache="$common/optd-test-data"
if command -v sha256sum >/dev/null; then
    hash=(sha256sum)
else
    hash=(shasum -a 256)
fi

fail() {
    echo "error: $*" >&2
    exit 1
}

verify() {
    local actual
    [[ -f $1 && ! -L $1 ]] || fail "Expected a regular file at $1. Move it aside and rerun setup."
    actual=$("${hash[@]}" < "$1")
    if [[ ${actual%% *} != "$2" ]]; then
        echo "error: SHA-256 mismatch for ${3:-$1} ($dataset revision $revision). Expected $2, got ${actual%% *}." >&2
        if [[ $# == 3 ]]; then
            fail "Discarding temporary file. Retry scripts/setup_test_data.sh $dataset."
        fi
        fail "Move the stale file aside and rerun scripts/setup_test_data.sh $dataset."
    fi
}

# Publish a complete file without clobbering a concurrent setup's result.
install_file() (
    local source=$1 dest=$2 digest=$3 tmp
    tmp=$(mktemp "$dest.XXXXXX")
    trap 'rm -f "$tmp"' EXIT
    if [[ $source == https://* ]]; then
        echo "Downloading $source"
        curl -fsSL --retry 3 --retry-all-errors "$source" -o "$tmp"
    else
        cp "$source" "$tmp"
    fi
    verify "$tmp" "$digest" "$source"
    if ! ln "$tmp" "$dest" 2>/dev/null; then
        verify "$dest" "$digest"
    fi
)

setup() (
    local dataset=$1 revision=$2 url=$3 output=$4
    local shared="$cache/$dataset/$revision" manifest="scripts/$dataset.sha256"
    local digest file local_file cached receipt tmp
    # A trailing slash or /. makes -L inspect the target instead of the link.
    while [[ $output != / && ( $output == */ || $output == */. ) ]]; do
        output=${output%.}
        output=${output%/}
        output=${output:-/}
    done
    [[ ! -L $output ]] || fail "Move the symlink $output aside (not its target) and rerun setup."
    receipt="$output/.verified.sha256"
    if [[ -L $receipt || ( -e $receipt && ! -f $receipt ) ]]; then
        fail "Move the invalid verification record $receipt aside and rerun setup."
    fi
    mkdir -p "$output" "$shared"
    # Check existing tables before filling any gaps.
    while read -r digest file; do
        local_file="$output/$file"
        if [[ -e $local_file || -L $local_file ]]; then
            verify "$local_file" "$digest"
        fi
    done < "$manifest"
    while read -r digest file; do
        local_file="$output/$file"
        cached="$shared/$file"
        if [[ -f $local_file ]]; then
            if [[ ! -e $cached && ! -L $cached ]]; then
                install_file "$local_file" "$cached" "$digest"
            fi
            continue
        fi
        if [[ -e $cached || -L $cached ]]; then
            verify "$cached" "$digest"
        else
            install_file "$url/$file" "$cached" "$digest"
        fi
        install_file "$cached" "$local_file" "$digest"
    done < "$manifest"
    # SLTs compare this small receipt instead of hashing Parquet for every query.
    tmp=$(mktemp "$output/.verified.XXXXXX")
    trap 'rm -f "$tmp"' EXIT
    cp "$manifest" "$tmp"
    while read -r digest file; do
        if [[ $output/$file -nt $tmp ]]; then
            fail "$output/$file has a future modification time. Check the system clock and file timestamp, then rerun setup."
        fi
    done < "$manifest"
    mv -f "$tmp" "$receipt"
    echo "Verified $dataset at $output (revision $revision)"
)

hf=https://huggingface.co/datasets/liangyc
case ${1-all} in
    all) [[ $# -le 1 ]] || fail 'Specify an output directory only for a single dataset.' ;;
    tpch|job) [[ $# -le 2 ]] || fail 'Expected at most one output directory.' ;;
    *) fail 'Usage: scripts/setup_test_data.sh [all | tpch [OUTPUT] | job [OUTPUT]]' ;;
esac
[[ ! -L $data ]] || fail "Move the symlink $data aside (not its target) and rerun setup."
if [[ ${1-all} != job ]]; then
    [[ ! -L $data/tpch ]] || fail "Move the symlink $data/tpch aside (not its target) and rerun setup."
    tpch=3d3bbd2ad937afea3add733e7e179faaf085425f
    setup tpch "$tpch" "$hf/tpch-sf-0_1/resolve/$tpch/data/sf-0_1" "${2:-$data/tpch/sf-0.1}"
fi
if [[ ${1-all} != tpch ]]; then
    job=51a5d2387a6a63ebbf80fde95d2db597edf345e5
    setup job "$job" "$hf/job/resolve/$job/data" "${2:-$data/job}"
fi

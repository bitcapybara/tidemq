#!/usr/bin/env bash
set -euo pipefail
umask 077

usage() { printf 'Usage: %s <generate|train|merge|use> <absolute-directory>\n' "$0" >&2; exit 2; }
[[ $# == 2 && $2 == /* ]] || usage
command_name=$1
dir=$2
case $command_name in generate|train|merge|use) ;; *) usage ;; esac
[[ -d $dir ]] || { printf 'PGO directory must already exist: %s\n' "$dir" >&2; exit 2; }
dir=$(cd -- "$dir" && pwd -P)
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)
cd -- "$repo"
host=$(rustc -vV | awk '/^host:/{print $2}')
rustc_version=$(rustc --version --verbose | awk '/^release:/{print $2}')
sysroot=$(rustc --print sysroot)
profdata=$sysroot/lib/rustlib/$host/bin/llvm-profdata
separator=$'\x1f'

verify_generate_toolchain() {
  [[ -f $dir/generate/host.txt && -f $dir/generate/rustc-version.txt ]] || {
    printf 'Generated PGO toolchain metadata is missing; run generate first\n' >&2
    exit 1
  }
  [[ $(cat "$dir/generate/host.txt") == "$host" && $(cat "$dir/generate/rustc-version.txt") == "$rustc_version" ]] || {
    printf 'Generated PGO toolchain differs from the current host or rustc\n' >&2
    exit 1
  }
}

check_cargo_target_dir() {
  if [[ $CARGO_TARGET_DIR == *[[:space:]]* ]]; then
    printf 'CARGO_TARGET_DIR must not contain whitespace because s2n-tls-sys splits include paths on spaces; set TIDEMQ_PERF_TARGET_DIR to a whitespace-free path\n' >&2
    exit 2
  fi
}

run_build() {
  local log_file=$1
  shift
  if "$@" > "$log_file" 2>&1; then
    return 0
  else
    local status=$?
    tail -n 60 "$log_file" >&2
    return "$status"
  fi
}

case $command_name in
  generate)
    [[ ! -e $dir/generate ]] || { printf 'PGO generate directory already exists\n' >&2; exit 1; }
    export CARGO_TARGET_DIR=$dir/generate/target
    check_cargo_target_dir
    mkdir -p "$dir/generate/raw"
    export CARGO_ENCODED_RUSTFLAGS="-Cprofile-generate=$dir/generate/raw${separator}-Cforce-frame-pointers=yes"
    run_build "$dir/generate/build.log" cargo build --locked --profile release-perf -p tidemq --bin tidemq --example single_node_bench
    cp "$CARGO_TARGET_DIR/release-perf/tidemq" "$dir/generate/tidemq"
    cp "$CARGO_TARGET_DIR/release-perf/examples/single_node_bench" "$dir/generate/single_node_bench"
    printf '%s\n' "$host" > "$dir/generate/host.txt"
    printf '%s\n' "$rustc_version" > "$dir/generate/rustc-version.txt"
    printf 'Instrumented binaries: %s/generate\nRun the three workload scenarios with LLVM_PROFILE_FILE=%s/generate/raw/%%m-%%p.profraw, then run train.\n' "$dir" "$dir" ;;
  train)
    [[ -d $dir/generate/raw ]] || { printf 'Run generate first\n' >&2; exit 1; }
    [[ -n $(find "$dir/generate/raw" -type f -name '*.profraw' -print -quit) ]] || { printf 'No .profraw training data found\n' >&2; exit 1; }
    verify_generate_toolchain
    printf 'Training data accepted for %s; merge it with pgo.sh merge %s\n' "$host" "$dir" ;;
  merge)
    verify_generate_toolchain
    [[ -x $profdata ]] || { printf 'llvm-profdata for rustc %s is missing; install llvm-tools-preview for this toolchain\n' "$rustc_version" >&2; exit 1; }
    [[ -d $dir/generate/raw ]] || { printf 'Run generate first\n' >&2; exit 1; }
    shopt -s nullglob
    samples=("$dir"/generate/raw/*.profraw)
    shopt -u nullglob
    (( ${#samples[@]} > 0 )) || { printf 'No .profraw training data found\n' >&2; exit 1; }
    "$profdata" merge -o "$dir/merged.profdata" "${samples[@]}"
    printf '%s\n' "$host" > "$dir/merged.host.txt"
    printf '%s\n' "$rustc_version" > "$dir/merged.rustc-version.txt"
    printf 'Merged %d profile files into %s/merged.profdata\n' "${#samples[@]}" "$dir" ;;
  use)
    [[ -f $dir/merged.profdata && -f $dir/merged.host.txt && -f $dir/merged.rustc-version.txt ]] || { printf 'Run merge first\n' >&2; exit 1; }
    [[ -x $profdata ]] || { printf 'llvm-profdata for rustc %s is missing\n' "$rustc_version" >&2; exit 1; }
    [[ $(cat "$dir/merged.host.txt") == "$host" && $(cat "$dir/merged.rustc-version.txt") == "$rustc_version" ]] || { printf 'Merged profile toolchain differs from current rustc\n' >&2; exit 1; }
    [[ ! -e $dir/use ]] || { printf 'PGO use directory already exists\n' >&2; exit 1; }
    export CARGO_TARGET_DIR=$dir/use/target
    check_cargo_target_dir
    mkdir -p "$dir/use"
    export CARGO_ENCODED_RUSTFLAGS="-Cprofile-use=$dir/merged.profdata${separator}-Cforce-frame-pointers=yes"
    run_build "$dir/use/build.log" cargo build --locked --profile release-perf -p tidemq --bin tidemq --example single_node_bench
    cp "$CARGO_TARGET_DIR/release-perf/tidemq" "$dir/use/tidemq"
    cp "$CARGO_TARGET_DIR/release-perf/examples/single_node_bench" "$dir/use/single_node_bench"
    printf 'Built PGO binaries in %s/use\n' "$dir" ;;
esac

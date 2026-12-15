#!/usr/bin/env bash
set -euo pipefail
umask 077

if [[ $# != 1 || -e $1 ]]; then
  printf 'Usage: %s new-binary-directory\n' "$0" >&2
  exit 2
fi
case ${PERF_PROFILE:-release} in
  release|release-perf) profile=${PERF_PROFILE:-release} ;;
  *) printf 'PERF_PROFILE must be release or release-perf\n' >&2; exit 2 ;;
esac
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)
original_pwd=$(pwd -P)
output_arg=$1
[[ $output_arg == /* ]] || output_arg=$original_pwd/$output_arg
output_parent=$(cd -- "$(dirname -- "$output_arg")" && pwd -P)
output=$output_parent/$(basename -- "$output_arg")
cd -- "$repo"
revision=${TIDEMQ_PERF_REVISION:-$(git rev-parse HEAD)}
[[ $revision =~ ^[0-9a-f]{40}$ ]] || { printf 'A full source revision is required\n' >&2; exit 2; }
export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-4}
export RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }-C force-frame-pointers=yes"
export CFLAGS="${CFLAGS:+$CFLAGS }-fno-omit-frame-pointer"
target_arg=${TIDEMQ_PERF_TARGET_DIR:-$output/target}
[[ $target_arg == /* ]] || target_arg=$original_pwd/$target_arg
if [[ -d $target_arg ]]; then
  target_dir=$(cd -- "$target_arg" && pwd -P)
elif [[ -d $(dirname -- "$target_arg") ]]; then
  target_dir=$(cd -- "$(dirname -- "$target_arg")" && pwd -P)/$(basename -- "$target_arg")
else
  target_dir=$target_arg
fi
if [[ $target_dir == *[[:space:]]* ]]; then
  printf 'CARGO_TARGET_DIR must not contain whitespace because s2n-tls-sys splits include paths on spaces; set TIDEMQ_PERF_TARGET_DIR to a whitespace-free path\n' >&2
  exit 2
fi
mkdir -- "$output"
export CARGO_TARGET_DIR=$target_dir
rustc --version --verbose > "$output/compiler.txt"
cargo --version > "$output/cargo.txt"
if cargo build --locked --profile "$profile" -p tidemq --bin tidemq --example single_node_bench > "$output/build.log" 2>&1; then
  :
else
  status=$?
  tail -n 60 "$output/build.log" >&2
  exit "$status"
fi
binary_dir=$target_dir/$profile
cp "$binary_dir/tidemq" "$output/tidemq"
cp "$binary_dir/examples/single_node_bench" "$output/single_node_bench"
if command -v shasum >/dev/null 2>&1; then
  sha256() { shasum -a 256 "$1" | awk '{print $1}'; }
elif command -v sha256sum >/dev/null 2>&1; then
  sha256() { sha256sum "$1" | awk '{print $1}'; }
else
  printf 'shasum or sha256sum is required\n' >&2
  exit 2
fi
rustc_version=$(rustc --version --verbose | awk '/^release:/{print $2}')
for binary in tidemq single_node_bench; do
  hash=$(sha256 "$output/$binary")
  allocator=system
  [[ $binary != tidemq ]] || allocator=mimalloc
  jq -n --arg revision "$revision" --arg binary "$binary" --arg sha256 "$hash" \
    --arg rustc "$rustc_version" --arg profile "$profile" --arg rustflags "$RUSTFLAGS" --arg allocator "$allocator" \
    --arg target_dir "$target_dir" --arg target "$(rustc -vV | awk '/^host:/{print $2}')" \
    '{revision:$revision,binary:$binary,sha256:$sha256,rustc:$rustc,profile:$profile,rustflags:$rustflags,allocator:$allocator,target:$target,target_dir:$target_dir}' \
    > "$output/$binary.build.json"
done
sha256 examples/single_node_bench.rs > "$output/single_node_bench.sha256"
for file in examples/single_node_bench/*.rs scripts/perf/*.sh; do
  printf '%s  %s\n' "$(sha256 "$file")" "$file"
done > "$output/tooling-sha256.txt"
printf 'Preserved %s binaries in %s\n' "$profile" "$output"

#!/usr/bin/env bash
set -euo pipefail
umask 077
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/tidemq perf build.XXXXXXXX")
build_target=
cleanup() {
  rm -rf "$tmp"
  [[ -z $build_target ]] || rm -rf "$build_target"
}
trap cleanup EXIT

if PERF_PROFILE=invalid bash "$repo/scripts/perf/build.sh" "$tmp/invalid" >"$tmp/invalid.log" 2>&1; then
  printf 'Invalid PERF_PROFILE was accepted\n' >&2
  exit 1
fi
mkdir -- "$tmp/no samples"
if bash "$repo/scripts/perf/pgo.sh" train "$tmp/no samples" >"$tmp/no-samples.log" 2>&1; then
  printf 'PGO training without profraw was accepted\n' >&2
  exit 1
fi
if bash "$repo/scripts/perf/pgo.sh" invalid-cmd "$tmp/no samples" >"$tmp/invalid-pgo.log" 2>&1; then
  printf 'PGO accepted an invalid command\n' >&2
  exit 1
fi
grep -Fq 'Usage:' "$tmp/invalid-pgo.log"
mkdir -p "$tmp/merge mismatch/generate/raw"
touch "$tmp/merge mismatch/generate/raw/sample.profraw"
rustc -vV | awk '/^host:/{print $2}' > "$tmp/merge mismatch/generate/host.txt"
printf 'mismatched-rustc-version\n' > "$tmp/merge mismatch/generate/rustc-version.txt"
if bash "$repo/scripts/perf/pgo.sh" merge "$tmp/merge mismatch" >"$tmp/merge-mismatch.log" 2>&1; then
  printf 'PGO merge accepted mismatched generate toolchain metadata\n' >&2
  exit 1
fi
grep -Fq 'Generated PGO toolchain differs from the current host or rustc' "$tmp/merge-mismatch.log"
mkdir -- "$tmp/cargo guard"
cat > "$tmp/cargo guard/cargo" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
: > "$TIDEMQ_PERF_CARGO_MARKER"
exit 99
EOF
chmod +x "$tmp/cargo guard/cargo"
if PATH="$tmp/cargo guard:$PATH" TIDEMQ_PERF_CARGO_MARKER="$tmp/cargo-invoked" \
  PERF_PROFILE=release bash "$repo/scripts/perf/build.sh" "$tmp/whitespace-rejected" \
  >"$tmp/whitespace-target.log" 2>&1; then
  printf 'Build accepted a whitespace-containing default target directory\n' >&2
  exit 1
fi
grep -Fq 'CARGO_TARGET_DIR must not contain whitespace' "$tmp/whitespace-target.log"
[[ ! -e "$tmp/whitespace-rejected" ]] || { printf 'Build left output behind after rejecting target directory\n' >&2; exit 1; }
[[ ! -e $tmp/cargo-invoked ]] || { printf 'Build invoked cargo before rejecting target directory\n' >&2; exit 1; }
mkdir -- "$tmp/pgo whitespace"
if PATH="$tmp/cargo guard:$PATH" TIDEMQ_PERF_CARGO_MARKER="$tmp/cargo-invoked" \
  bash "$repo/scripts/perf/pgo.sh" generate "$tmp/pgo whitespace" \
  >"$tmp/pgo-whitespace-target.log" 2>&1; then
  printf 'PGO generate accepted a whitespace-containing target directory\n' >&2
  exit 1
fi
grep -Fq 'CARGO_TARGET_DIR must not contain whitespace' "$tmp/pgo-whitespace-target.log"
[[ ! -e "$tmp/pgo whitespace/generate" ]] || { printf 'PGO generate left output behind after rejecting target directory\n' >&2; exit 1; }
[[ ! -e $tmp/cargo-invoked ]] || { printf 'PGO generate invoked cargo before rejecting target directory\n' >&2; exit 1; }
cat > "$tmp/failing loadgen" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
while (($#)); do
  if [[ $1 == --output-dir ]]; then
    exit 7
  fi
  shift
done
exit 8
EOF
chmod +x "$tmp/failing loadgen"
touch "$tmp/ca.pem" "$tmp/token-file"
if TIDEMQ_PERF_LOADGEN="$tmp/failing loadgen" bash "$repo/scripts/perf/sweep.sh" \
  127.0.0.1:7410 "$tmp/ca.pem" "$tmp/token-file" "$tmp/sweep output" \
  >"$tmp/sweep.log" 2>&1; then
  printf 'Sweep accepted failed cases\n' >&2
  exit 1
fi
failed_statuses=("$tmp/sweep output"/case-*/sweep-status.json)
# sweep.sh defines 5 partitions, 3 shard values, 4 connection values and 6 batches.
# Four partitions with the single supported shard/connection yield 4 * 1 * 1 * 6 failures.
expected_cases=$((5 * 3 * 4 * 6))
expected_failures=$((4 * 1 * 1 * 6))
[[ ${#failed_statuses[@]} == $expected_failures ]] || { printf 'Sweep did not record all failed cases\n' >&2; exit 1; }
for status_file in "${failed_statuses[@]}"; do
  jq -e '.status == "failed" and .exit_status == 7' "$status_file" >/dev/null
done
grep -Fq "Sweep recorded $expected_cases cases ($expected_failures failed)" "$tmp/sweep.log"
build_target=$(mktemp -d "${TMPDIR:-/tmp}/tidemq-perf-target.XXXXXXXX")
[[ $build_target != *[[:space:]]* ]] || { printf 'Temporary target directory contains whitespace\n' >&2; exit 1; }
PERF_PROFILE=release TIDEMQ_PERF_TARGET_DIR="$build_target" \
  bash "$repo/scripts/perf/build.sh" "$tmp/build output"
for binary in tidemq single_node_bench; do
  manifest=$tmp/build\ output/$binary.build.json
  jq --arg target_dir "$build_target" \
    '.rustc and .profile == "release" and (.rustflags | type == "string") and .allocator and .sha256 and .target_dir == $target_dir' \
    "$manifest" >/dev/null
done
printf 'Build script validation passed\n'

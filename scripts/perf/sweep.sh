#!/usr/bin/env bash
set -euo pipefail
umask 077

usage() { printf 'Usage: %s endpoint ca.pem token-file new-output-directory\n' "$0" >&2; exit 2; }
[[ $# == 4 && ! -e $4 ]] || usage
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)
endpoint=$1
ca=$2
token_file=$3
root=$4
mkdir -- "$root"
root=$(cd -- "$root" && pwd -P)
loadgen=${TIDEMQ_PERF_LOADGEN:-$repo/target/release/examples/single_node_bench}
[[ -x $loadgen && -f $ca && -f $token_file ]] || { printf 'Load generator and credential files must exist\n' >&2; exit 2; }
partitions=(1 4 8 16 32)
data_shards=(1 4 8)
connections=(1 2 4 8)
batches=(1 32 128 512 1024 4096)
index=0
failed_cases=0
for partition in "${partitions[@]}"; do
  for shard in "${data_shards[@]}"; do
    for connection in "${connections[@]}"; do
      for batch in "${batches[@]}"; do
        index=$((index + 1))
        name=$(printf 'case-%04d-p%s-s%s-k%s-b%s' "$index" "$partition" "$shard" "$connection" "$batch")
        output=$root/$name
        if (( partition > 16 || shard > 1 || connection > 1 )); then
          mkdir "$output"
          printf '{"status":"unsupported","topic_partitions":%s,"data_shards":%s,"connections_per_shard":%s,"producer_batch_size":%s,"reason":"Current server or SDK does not support this setting"}\n' \
            "$partition" "$shard" "$connection" "$batch" > "$output/result.json"
          continue
        fi
        if (( batch > 4096 )); then
          mkdir "$output"
          printf '{"status":"unsupported","producer_batch_size":%s}\n' "$batch" > "$output/result.json"
          continue
        fi
        if "$repo/scripts/perf/run.sh" --loadgen "$loadgen" "$endpoint" "$ca" "$token_file" "$output" \
          --mode full-chain --steady-seconds 60 --warmup-seconds 5 --message-bytes 1024 \
          --topic-partitions "$partition" --data-shards "$shard" --connections-per-shard "$connection" \
          --producer-batch-size "$batch"; then
          printf 'Completed %s\n' "$name"
        else
          status=$?
          mkdir -p "$output"
          printf '{"status":"failed","exit_status":%s}\n' "$status" > "$output/sweep-status.json"
          printf 'Failed %s with exit status %s\n' "$name" "$status" >&2
          failed_cases=$((failed_cases + 1))
        fi
      done
    done
  done
done
printf 'Sweep recorded %s cases (%s failed)\n' "$index" "$failed_cases"
if [ "$failed_cases" -gt 0 ]; then exit 1; fi

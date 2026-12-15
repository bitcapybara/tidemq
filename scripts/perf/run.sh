#!/usr/bin/env bash
set -euo pipefail
umask 077

usage() { printf 'Usage: %s service-binary loadgen-binary new-output-directory [traffic|idle|profile]\n       %s --local service-binary loadgen-binary new-output-directory [benchmark options...]\n       %s --loadgen loadgen-binary endpoint ca.pem token-file new-output-directory [benchmark options...]\n' "$0" "$0" "$0" >&2; exit 2; }
if [[ ${1:-} == --local ]]; then
  [[ $# -ge 4 ]] || usage
  service=$2
  loadgen=$3
  output_dir=$4
  shift 4
  [[ -x $service && -x $loadgen && ! -e $output_dir ]] || usage
  port=${TIDEMQ_PERF_PORT:-7410}
  [[ $port =~ ^[0-9]{1,5}$ ]] || { printf 'TIDEMQ_PERF_PORT must be an integer in 1024..55500\n' >&2; exit 2; }
  port=$((10#$port))
  (( port >= 1024 && port <= 55500 )) || { printf 'TIDEMQ_PERF_PORT must be an integer in 1024..55500\n' >&2; exit 2; }
  console_assets=${TIDEMQ_PERF_CONSOLE_ASSETS:-}
  if [[ -n $console_assets && ( ! -s $console_assets/index.html || ! -s $console_assets/.vite/manifest.json ) ]]; then
    printf 'Configured console assets must include non-empty index.html and .vite/manifest.json: %s\n' "$console_assets" >&2
    exit 2
  fi
  command -v curl >/dev/null && command -v perl >/dev/null
  mkdir -p -- "$output_dir"
  output_dir=$(cd -- "$output_dir" && pwd -P)
  private_directory=$(mktemp -d "${TMPDIR:-/tmp}/tidemq-perf.XXXXXXXX")
  fixture=$private_directory/core
  service_pid=
  ready=false
  cleanup_local() {
    local status=$?
    trap - EXIT INT TERM
    if [[ -n $service_pid ]] && kill -0 "$service_pid" 2>/dev/null; then
      kill -TERM "$service_pid" 2>/dev/null || true
      for ((attempt=0; attempt<50; attempt++)); do kill -0 "$service_pid" 2>/dev/null || break; sleep 0.1; done
      if kill -0 "$service_pid" 2>/dev/null; then kill -KILL "$service_pid" 2>/dev/null || true; fi
      wait "$service_pid" 2>/dev/null || true
    fi
    if [[ -f $private_directory/service.log ]]; then
      if [[ -s $fixture/access.token ]]; then
        perl -e '
          my ($token_path, $log_path) = @ARGV;
          open my $token_file, "<", $token_path or die "Cannot read access token";
          chomp(my $secret = <$token_file> // "");
          close $token_file or die "Cannot close access token";
          open my $log_file, "<", $log_path or die "Cannot read service log";
          while (my $line = <$log_file>) {
            $line =~ s/\Q$secret\E/[REDACTED]/g;
            print $line or die "Cannot write redacted service log";
          }
          close $log_file or die "Cannot close service log";
        ' "$fixture/access.token" "$private_directory/service.log" > "$output_dir/service.log"
      else
        cp "$private_directory/service.log" "$output_dir/service.log"
      fi
      if [[ $ready != true ]]; then tail -n 30 "$output_dir/service.log" >&2; fi
    fi
    rm -rf -- "$private_directory"
    exit "$status"
  }
  trap cleanup_local EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)
  bash "$repo/deploy/local/generate.sh" rf1 "$fixture"
  mkdir -p -- "$fixture/console"
  if [[ -n $console_assets ]]; then
    cp -R "$console_assets/." "$fixture/console/"
  else
    mkdir -p -- "$fixture/console/.vite" "$fixture/console/assets"
    printf '%s\n' '{"index.html":{"file":"assets/index.js","isEntry":true}}' > "$fixture/console/.vite/manifest.json"
    printf '%s\n' '// minimal console stub for local perf harness' > "$fixture/console/assets/index.js"
    printf '%s\n' '<!doctype html><html><script type="module" src="/assets/index.js"></script></html>' > "$fixture/console/index.html"
  fi
  management=$((port + 1000))
  console_port=$((port + 1033))
  perl -pi -e "s/127\\.0\\.0\\.1:7410/127.0.0.1:$port/g; s/127\\.0\\.0\\.1:8410/127.0.0.1:$management/g; s/127\\.0\\.0\\.1:8443/127.0.0.1:$console_port/g; s#https://localhost:8443#https://localhost:$console_port#g" "$fixture/node-1.toml"
  cp "$fixture/node-1.toml" "$output_dir/service-config.toml"
  "$service" serve --config "$fixture/node-1.toml" > "$private_directory/service.log" 2>&1 &
  service_pid=$!
  printf '%s\n' "$service_pid" > "$output_dir/service.pid"
  ready=false
  for ((attempt=0; attempt<200; attempt++)); do
    kill -0 "$service_pid" 2>/dev/null || { printf 'Local service exited during startup\n' >&2; exit 1; }
    if curl --fail --silent --max-time 1 "http://127.0.0.1:$management/readyz" >/dev/null; then ready=true; break; fi
    sleep 0.1
  done
  [[ $ready == true ]] || { printf 'Local service did not become ready\n' >&2; exit 1; }
  "$loadgen" --endpoint "127.0.0.1:$port" --ca "$fixture/ca.pem" \
    --token-file "$fixture/access.token" --output-dir "$output_dir/measurement" "$@"
  exit 0
fi
if [[ ${1:-} == --loadgen ]]; then
  [[ $# -ge 6 ]] || usage
  loadgen=$2
  endpoint=$3
  ca=$4
  token_file=$5
  output_dir=$6
  shift 6
  [[ -x $loadgen && ! -e $output_dir ]] || usage
  exec "$loadgen" --endpoint "$endpoint" --ca "$ca" --token-file "$token_file" --output-dir "$output_dir" "$@"
fi
[[ $# -ge 3 && $# -le 4 ]] || usage
[[ $(uname -s) == Linux ]] || { printf 'The managed-service harness requires Linux; use --loadgen with a running loopback service on macOS\n' >&2; exit 2; }
service=$(realpath -- "$1")
loadgen=$(realpath -- "$2")
[[ -x $service && -x $loadgen && ! -e $3 ]] || usage
mode=${4:-traffic}
case "$mode" in traffic|idle|profile) ;; *) usage ;; esac
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)
messages=${TIDEMQ_PERF_MESSAGES:-2048}
size=${TIDEMQ_PERF_MESSAGE_BYTES:-1024}
concurrency=${TIDEMQ_PERF_CONCURRENCY:-4}
ack_batch_size=${TIDEMQ_PERF_ACK_BATCH_SIZE:-1}
producer_batch_size=${TIDEMQ_PERF_PRODUCER_BATCH_SIZE:-1}
data_groups=${TIDEMQ_PERF_DATA_GROUPS:-1}
idle_seconds=${TIDEMQ_PERF_IDLE_SECONDS:-10}
request_seconds=${TIDEMQ_PERF_REQUEST_TIMEOUT_SECONDS:-10}
timeout_seconds=${TIDEMQ_PERF_TIMEOUT_SECONDS:-120}
port=${TIDEMQ_PERF_PORT:-17410}
console_assets=${TIDEMQ_PERF_CONSOLE_ASSETS:-}
service_cpus=${TIDEMQ_PERF_SERVICE_CPUS:-2-5}
client_cpus=${TIDEMQ_PERF_CLIENT_CPUS:-6-7}
for number in "$messages" "$size" "$concurrency" "$ack_batch_size" "$producer_batch_size" "$data_groups" "$idle_seconds" "$request_seconds" "$timeout_seconds" "$port"; do
  [[ $number =~ ^[1-9][0-9]{0,6}$ ]] || usage
done
(( messages <= 200000 && size >= 32 && size <= 65536 && concurrency <= 32 && concurrency <= messages && ack_batch_size <= 256 && producer_batch_size <= 4096 && data_groups <= 16 && messages * size <= 536870912 && idle_seconds <= 60 && port >= 1024 && port <= 55500 )) || usage
(( request_seconds <= 120 && timeout_seconds >= 15 && timeout_seconds <= 600 && request_seconds < timeout_seconds && idle_seconds < timeout_seconds )) || usage
[[ $service_cpus =~ ^[0-9,-]+$ && $client_cpus =~ ^[0-9,-]+$ ]] || usage
for command in flock curl jq taskset perf perl openssl sha256sum timeout; do command -v "$command" >/dev/null; done
# All shared-host service execution and cleanup stay within the same lab lease.
exec 9>/var/lock/tidemq-lab.lock
flock -n 9 || { printf 'Lab lease is busy; no service was started\n' >&2; exit 75; }
mkdir -- "$3"
output=$(cd -- "$3" && pwd -P)
private_directory=$(mktemp -d "$(dirname -- "$output")/.tidemq-perf.XXXXXXXX")
fixture=$private_directory/core
raw_logs=$private_directory/logs
service_pid= client_pid= monitor_pid= profile_pid=
cleanup() {
  local status=$? pid log cleanup_failed=0 redaction_complete=false private_fixture_removed=false
  trap - EXIT INT TERM
  for pid in "$client_pid" "$profile_pid" "$monitor_pid"; do
    if [[ -n $pid ]] && kill -0 "$pid" 2>/dev/null; then kill -TERM "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  done
  if [[ -n $service_pid ]] && kill -0 "$service_pid" 2>/dev/null; then
    kill -TERM "$service_pid" 2>/dev/null || true
    for ((attempt=0; attempt<50; attempt++)); do kill -0 "$service_pid" 2>/dev/null || break; sleep 0.1; done
    if kill -0 "$service_pid" 2>/dev/null; then kill -KILL "$service_pid" 2>/dev/null || true; fi
    wait "$service_pid" 2>/dev/null || true
  fi
  # Raw logs stay outside the evidence directory until every file is sanitized.
  if [[ -f $fixture/access.token ]] && perl -e '
    my $token_path = shift @ARGV;
    open my $token_file, "<", $token_path or die "Cannot read redaction material";
    chomp(my $secret = <$token_file> // "");
    close $token_file or die "Cannot close redaction material";
    $secret =~ /\A[0-9a-f]{64}\z/ or die "Invalid redaction material";
    @ARGV or die "No private logs to sanitize";
    for my $path (@ARGV) {
      open my $input, "<", $path or die "Cannot read private log";
      open my $sanitized, ">", "$path.sanitized" or die "Cannot create sanitized log";
      while (my $line = <$input>) {
        $line =~ s/\Q$secret\E/[REDACTED]/g;
        print {$sanitized} $line or die "Cannot write sanitized log";
      }
      eof($input) or die "Cannot finish reading private log";
      close $input or die "Cannot close private log";
      close $sanitized or die "Cannot close sanitized log";
    }
  ' "$fixture/access.token" "$raw_logs"/*.log 2> "$private_directory/redaction-error.log"; then
    redaction_complete=true
    for log in "$raw_logs"/*.log; do
      cp -- "$log.sanitized" "$output/${log##*/}" || cleanup_failed=1
    done
  else
    cleanup_failed=1
  fi
  if rm -rf -- "$private_directory" && [[ ! -e $private_directory ]]; then
    private_fixture_removed=true
  else
    cleanup_failed=1
  fi
  if (( status == 0 && cleanup_failed != 0 )); then status=1; fi
  jq -n --argjson exit_status "$status" --arg service_pid "$service_pid" \
    --argjson redaction_complete "$redaction_complete" --argjson private_fixture_removed "$private_fixture_removed" \
    '{exit_status:$exit_status,owned_service_pid:$service_pid,redaction_complete:$redaction_complete,private_fixture_removed:$private_fixture_removed,lease_held_through_cleanup:true}' > "$output/cleanup.json"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir -- "$raw_logs"
ulimit -f 524288
bash "$repo/deploy/local/generate.sh" rf1 "$fixture" > "$raw_logs/generate.log" 2>&1
if [[ ! -s $fixture/console/index.html || ! -s $fixture/console/.vite/manifest.json ]]; then
  if [[ -n $console_assets ]]; then
    [[ -s $console_assets/index.html && -s $console_assets/.vite/manifest.json ]] || {
      printf 'Configured console assets are incomplete: %s\n' "$console_assets" >&2
      exit 2
    }
    mkdir -- "$fixture/console"
    cp -R -- "$console_assets/." "$fixture/console/"
  else
    bash "$repo/scripts/build-console.sh" "$fixture/console" > "$raw_logs/console-build.log" 2>&1
  fi
fi
management=$((port + 1000))
internal=$((port + 1))
sed -i -e "s/127.0.0.1:7410/127.0.0.1:$port/g" -e "s/127.0.0.1:7411/127.0.0.1:$internal/g" \
  -e "s/127.0.0.1:8410/127.0.0.1:$management/g" "$fixture/node-1.toml"
if (( producer_batch_size > 1024 )); then
  cat >> "$fixture/node-1.toml" <<'EOF'

[protocol]
max_frame_bytes = 4194304
max_batch_messages = 4096
max_payload_fields = 4112
EOF
fi
group=3
while (( group <= data_groups + 1 )); do
  cat >> "$fixture/node-1.toml" <<EOF

[[runtime.groups]]
group_id = $group
EOF
  group=$((group + 1))
done
cp -- "$fixture/node-1.toml" "$output/service-config.toml"
sha256sum "$service" "$loadgen" "$fixture/node-1.toml" > "$output/binaries-config.sha256"
for binary in "$service" "$loadgen"; do
  [[ -f $binary.build.json ]] || { printf 'Missing build metadata: %s.build.json\n' "$binary" >&2; exit 2; }
  [[ $(jq -er .sha256 "$binary.build.json") == "$(sha256sum "$binary" | cut -d ' ' -f 1)" ]] || { printf 'Binary hash differs from its build metadata\n' >&2; exit 1; }
  cp -- "$binary.build.json" "$output/$(basename -- "$binary").build.json"
done
cp -- "$repo/scripts/perf/run.sh" "$output/harness.sh"
sha256sum "$repo/scripts/perf/run.sh" "$repo/deploy/local/generate.sh" > "$output/harness.sha256"
cp -- "$(dirname -- "$loadgen")/tooling-sha256.txt" "$output/loadgen-tooling.sha256"
uname -a > "$output/kernel.txt"
lscpu > "$output/cpu.txt"
lscpu -e=CPU,CORE,SOCKET,ONLINE > "$output/cpu-topology.txt"
cat /proc/loadavg > "$output/host-load.before.txt"
perf --version > "$output/perf-version.txt"
jq -n --arg mode "$mode" --arg service_cpus "$service_cpus" --arg client_cpus "$client_cpus" \
  --argjson messages "$messages" --argjson payload "$size" --argjson concurrency "$concurrency" --argjson ack_batch_size "$ack_batch_size" --argjson producer_batch_size "$producer_batch_size" --argjson data_groups "$data_groups" --argjson port "$port" \
  --argjson request_seconds "$request_seconds" --argjson timeout_seconds "$timeout_seconds" \
  '{mode:$mode,profiled:($mode=="profile"),replication_factor:1,data_groups:$data_groups,service_cpus:$service_cpus,client_cpus:$client_cpus,messages:$messages,payload_bytes:$payload,payload_bytes_unit:"bytes",throughput_unit:"bytes_per_second",wire_bytes_measured:false,replication_bytes_measured:false,concurrency:$concurrency,ack_batch_size:$ack_batch_size,producer_batch_size:$producer_batch_size,gateway_port:$port,fixture:"deploy/local/generate.sh rf1",profile_event:"cpu-clock",profile_call_graph:"fp",profile_hz:499,profile_max_seconds:15,request_timeout_seconds:$request_seconds,measurement_timeout_seconds:$timeout_seconds}' > "$output/metadata.json"
# Only this shell owns the lease; child timers must not retain it after cleanup.
taskset -c "$service_cpus" "$service" serve --config "$fixture/node-1.toml" 9>&- > "$raw_logs/service.log" 2>&1 &
service_pid=$!
printf '%s\n' "$service_pid" > "$output/service.pid"
for ((attempt=0; attempt<200; attempt++)); do
  kill -0 "$service_pid" 2>/dev/null || { printf 'Owned service exited during startup\n' >&2; exit 1; }
  if curl --fail --silent --max-time 1 "http://127.0.0.1:$management/readyz" > "$output/ready.json"; then break; fi
  sleep 0.1
done
curl --fail --silent --max-time 2 "http://127.0.0.1:$management/readyz" > "$output/ready.json"
args=(--endpoint "127.0.0.1:$port" --ca "$fixture/ca.pem" --token-file "$fixture/access.token" --request-timeout-seconds "$request_seconds" --timeout-seconds "$timeout_seconds")
taskset -c "$client_cpus" "$loadgen" "${args[@]}" --output-dir "$output/warmup" --messages 32 --concurrency "$concurrency" --ack-batch-size "$ack_batch_size" --producer-batch-size "$producer_batch_size" --topic-partitions "$data_groups" 9>&- > "$raw_logs/warmup.log" 2>&1
extra=()
[[ $mode != profile ]] || extra+=(--profiled)
case_name=traffic
[[ $mode != idle ]] || case_name=idle
taskset -c "$client_cpus" "$loadgen" "${args[@]}" --output-dir "$output/measurement" \
  --case "$case_name" --messages "$messages" --message-bytes "$size" --concurrency "$concurrency" \
  --ack-batch-size "$ack_batch_size" --producer-batch-size "$producer_batch_size" --topic-partitions "$data_groups" --idle-seconds "$idle_seconds" --wait-for-start "${extra[@]}" 9>&- > "$raw_logs/loadgen.log" 2>&1 &
client_pid=$!
wait_marker() {
  local name=$1
  for ((attempt=0; attempt<timeout_seconds*10+50; attempt++)); do
    [[ ! -f $output/measurement/$name ]] || return 0
    kill -0 "$client_pid" 2>/dev/null || return 1
    sleep 0.1
  done
  printf 'Load generator marker timed out: %s\n' "$name" >&2
  return 1
}
snapshot() {
  local phase=$1
  date -u +%Y-%m-%dT%H:%M:%S.%NZ > "$output/time.$phase.txt"
  cat "/proc/$service_pid/stat" > "$output/service-stat.$phase.txt"
  cat "/proc/$service_pid/status" > "$output/service-status.$phase.txt"
  curl --fail --silent --max-time 5 "http://127.0.0.1:$management/metrics" > "$output/metrics.$phase.prom"
  curl --fail --silent --max-time 5 "http://127.0.0.1:$management/diagnostics" > "$output/diagnostics.$phase.json"
}
wait_marker ready.json
if [[ $mode == profile ]]; then
  pin=41fee1f99f9276008b7cd112fca19dc3ea84ac32
  git init -q "$output/FlameGraph"
  timeout 45 git -C "$output/FlameGraph" fetch -q --depth=1 https://github.com/brendangregg/FlameGraph.git "$pin"
  git -C "$output/FlameGraph" checkout -q --detach FETCH_HEAD
  git -C "$output/FlameGraph" rev-parse HEAD > "$output/flamegraph-commit.txt"
  [[ $(cat "$output/flamegraph-commit.txt") == "$pin" ]]
  perf record -e cpu-clock -F 499 --call-graph fp -p "$service_pid" \
    -o "$output/perf.data" -- sleep 15 9>&- > "$raw_logs/perf-record.log" 2>&1 &
  profile_pid=$!
  sleep 0.3
  kill -0 "$profile_pid"
fi
snapshot before
(
  while kill -0 "$service_pid" 2>/dev/null; do
    ps -p "$service_pid" -o pid=,pcpu=,rss=,nlwp=,etimes=
    sleep 0.2
  done
) 9>&- > "$output/service-samples.txt" &
monitor_pid=$!
touch "$output/measurement/start"
measurement_status=0
wait_marker finished.json || measurement_status=1
snapshot after
cat /proc/loadavg > "$output/host-load.after.txt"
if [[ -n $profile_pid ]]; then
  profile_stop_requested=false
  if kill -0 "$profile_pid" 2>/dev/null; then
    kill -INT "$profile_pid" 2>/dev/null || true
    profile_stop_requested=true
  fi
  profile_status=0
  wait "$profile_pid" || profile_status=$?
  profile_pid=
  printf '{"exit_status":%d,"stop_signal":"SIGINT","stop_requested":%s,"maximum_seconds":15}\n' "$profile_status" "$profile_stop_requested" > "$output/profile-status.json"
  # perf forwards termination to its sleep child and can return the child's signal status.
  if [[ $profile_status != 0 && ( $profile_stop_requested != true || ( $profile_status != 130 && $profile_status != 143 ) ) ]]; then measurement_status=1; fi
fi
touch "$output/measurement/collected"
wait "$client_pid" || measurement_status=1
client_pid=
kill -TERM "$monitor_pid" 2>/dev/null || true
wait "$monitor_pid" 2>/dev/null || true
monitor_pid=
ticks=$(getconf CLK_TCK)
awk -v ticks="$ticks" 'NR==1 {user_ticks=$14;system_ticks=$15;next} {printf "{\"user_seconds\":%.6f,\"system_seconds\":%.6f,\"clock_ticks_per_second\":%d}\n",($14-user_ticks)/ticks,($15-system_ticks)/ticks,ticks}' \
  "$output/service-stat.before.txt" "$output/service-stat.after.txt" > "$output/service-cpu.json"
awk '!/^#/ && NF >= 2 {if (NR == FNR) before[$1]=$2; else printf "%s\t%.9g\n",$1,$2-before[$1]}' \
  "$output/metrics.before.prom" "$output/metrics.after.prom" > "$output/metrics.delta.tsv"
if [[ $mode == profile ]]; then
  perf script -i "$output/perf.data" > "$output/perf.script" 2> "$raw_logs/perf-script.log"
  awk '/^\t/ {frames=1} END {exit !frames}' "$output/perf.script" || { printf 'No service stack frames were resolved\n' >&2; exit 1; }
  perf report --stdio --no-children -i "$output/perf.data" > "$output/perf-report.txt" 2> "$raw_logs/perf-report.log"
  perl "$output/FlameGraph/stackcollapse-perf.pl" "$output/perf.script" > "$output/perf.folded"
  [[ -s $output/perf.folded ]] || { printf 'No service stack samples were collected\n' >&2; exit 1; }
  validation=$(jq -er .status "$output/measurement/report.json")
  perl "$output/FlameGraph/flamegraph.pl" --title "TideMQ service CPU (profiled; SDK validation $validation)" "$output/perf.folded" > "$output/service-flamegraph.svg"
fi
(( measurement_status == 0 ))
jq -e '.status == "passed" and .close_complete == true' "$output/measurement/report.json" >/dev/null
printf 'Completed %s; evidence: %s\n' "$mode" "$output"

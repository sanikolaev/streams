#!/usr/bin/env bash
set -euo pipefail

# A separate Manticore-only fixture: no Kafka/scaler, no production pipeline changes.
mode=${1:?Specify single, last, singleton, native-healthy or native-unsafe}
case "$mode" in
  single) fixture=replica-recovery-single; pipeline=recoverysingle ;;
  last) fixture=replica-recovery-last; pipeline=recoverylast ;;
  singleton) fixture=replica-recovery-singleton; pipeline=recoverysingleton ;;
  native-healthy) fixture=replica-retention-native-healthy; pipeline=nativehealthy ;;
  native-unsafe) fixture=replica-retention-native-unsafe; pipeline=nativeunsafe ;;
  *) echo "Unknown recovery scenario: $mode" >&2; exit 2 ;;
esac
cluster=${pipeline}_cluster
rule_id=987654321
replicas=3
if [[ $mode == singleton ]]; then replicas=1; fi
k() { kubectl -n "$APP_NAMESPACE" "$@"; }
node() { local ordinal=$1; shift; k exec "$fixture-$ordinal" -c manticore -- "$@"; }
sql() { local ordinal=$1; shift; node "$ordinal" sh -ec 'mysql -h0 -P"$MANTICORE_PORT" --connect-timeout=3 -B -N -e "$1"' sh "$1"; }
status() { sql "$1" "SHOW STATUS LIKE 'cluster_${cluster}_$2'" | awk -v key="cluster_${cluster}_$2" '{gsub(/[|\t]/, " ")} $1 == key {print $2}'; }
wait_cluster() {
  local ordinal=$1 size=$2 end=$((SECONDS + 120))
  until [[ $(status "$ordinal" status 2>/dev/null || true) == primary && $(status "$ordinal" node_state 2>/dev/null || true) == synced && $(status "$ordinal" size 2>/dev/null || true) == "$size" ]]; do
    if (( SECONDS >= end )); then
      echo "Node $ordinal did not become primary/synced with $size members" >&2
      return 1
    fi
    sleep 2
  done
}
cleanup() {
  local result=$?
  if (( result != 0 )); then
    k get pods -l "name=$fixture" -o wide || true
    for ordinal in 0 1 2; do k logs "$fixture-$ordinal" -c manticore --tail=80 || true; done
  fi
  k delete statefulset "$fixture" --ignore-not-found --wait=true --timeout=90s || true
  k delete service "$fixture" --ignore-not-found || true
  k delete pvc -l "recovery-fixture=$fixture" --ignore-not-found --wait=false || true
}
if [[ -n $(k get statefulset "$fixture" --ignore-not-found -o name) || -n $(k get service "$fixture" --ignore-not-found -o name) || -n $(k get pvc -l "recovery-fixture=$fixture" -o name) ]]; then
  echo "Fixture $fixture already exists; refusing to modify it" >&2
  exit 1
fi
trap cleanup EXIT

# Reuse the image, config and volumes of the pipeline created by the existing E2E.
# Give the fixture a proper headless discovery service, independent of the client Service test.
k apply -f - <<YAML
apiVersion: v1
kind: Service
metadata:
  name: $fixture
spec:
  clusterIP: None
  publishNotReadyAddresses: true
  selector:
    name: $fixture
  ports:
    - name: sql
      port: 9306
    - name: binary
      port: 9312
YAML
k get statefulset "$PIPELINE" -o json | jq --arg name "$fixture" --arg namespace "$APP_NAMESPACE" --arg pipeline "$pipeline" --argjson replicas "$replicas" '
  .spec as $spec | {
    apiVersion: "apps/v1", kind: "StatefulSet", metadata: {name: $name},
    spec: ($spec | .replicas = $replicas | .serviceName = $name |
      .selector = {matchLabels: {name: $name}} |
      .template.metadata = {labels: (.template.metadata.labels | .name = $name | .["app.kubernetes.io/pipeline"] = $pipeline)} |
      .template.spec.containers = [.template.spec.containers[] | select(.name | endswith("-manticore")) |
        .name = "manticore" | del(.livenessProbe, .startupProbe) |
        .env |= map(if .name == "PIPELINE" then .value = $pipeline
                    elif .name == "MANTICORE_SERVICE_PATH" then .value = ("." + $name + "." + $namespace + ".svc.cluster.local")
                    elif .name == "TELEGRAM_TOKEN" or .name == "TELEGRAM_CHAT_ID" then .value = ""
                    else . end)] |
      .volumeClaimTemplates |= map(.metadata = {name: .metadata.name, labels: {"recovery-fixture": $name}} | del(.status)))
  }' | k apply -f -
if [[ $mode == native-* ]]; then
  k patch statefulset "$fixture" --type=merge -p '{"spec":{"persistentVolumeClaimRetentionPolicy":{"whenDeleted":"Retain","whenScaled":"Delete"}}}'
fi
k rollout status "statefulset/$fixture" --timeout=360s
if [[ $mode == singleton ]]; then
  # A genuinely single-replica deployment should still recover automatically
  # if its only PVC is present but Galera left the unsafe flag after a crash.
  wait_cluster 0 1
  sql 0 "INSERT INTO $cluster:pq (id, query, filters, tags) VALUES ($rule_id, 'singleton', '', '')"
  sql 0 "SELECT id FROM pq WHERE id = $rule_id" | grep -qw "$rule_id"
  node 0 supervisorctl stop quorum_recover
  node 0 supervisorctl stop searchd
  node 0 grep -Eq '^safe_to_bootstrap:[[:space:]]*1[[:space:]]*$' /var/lib/manticore/grastate.dat
  # Simulate the flag left by a crash while keeping a deterministic on-disk rule.
  node 0 sed -i -E 's/^safe_to_bootstrap:[[:space:]]*1[[:space:]]*$/safe_to_bootstrap: 0/' /var/lib/manticore/grastate.dat
  node 0 grep -Eq '^safe_to_bootstrap:[[:space:]]*0[[:space:]]*$' /var/lib/manticore/grastate.dat
  k wait --for=condition=Ready=false "pod/$fixture-0" --timeout=90s
  output=$(node 0 timeout -k 5s 90s /usr/bin/php /etc/manticoresearch/replica.php 2>&1) || { printf '%s\n' "$output"; exit 1; }
  printf '%s\n' "$output"
  grep -Fq 'The only data replica of the cluster: start the cluster from local data (safe_to_bootstrap: 1)' <<< "$output"
  wait_cluster 0 1
  sql 0 "SELECT id FROM pq WHERE id = $rule_id" | grep -qw "$rule_id"
  sql 0 "INSERT INTO $cluster:pq (id, query, filters, tags) VALUES (987654322, 'afterrecovery', '', '')"
  sql 0 'SELECT id FROM pq WHERE id = 987654322' | grep -qw 987654322
  echo 'PASS (singleton): only replica with the only data PVC recovered automatically'
  exit 0
fi
for ordinal in 0 1 2; do wait_cluster "$ordinal" 3; done

native_scale_to_one() {
  local ordinal end
  k scale "statefulset/$fixture" --replicas=1
  for ordinal in 1 2; do
    end=$((SECONDS + 180))
    until [[ -z $(k get pod "$fixture-$ordinal" --ignore-not-found -o name) && -z $(k get pvc "data-$fixture-$ordinal" --ignore-not-found -o name) ]]; do
      (( SECONDS < end )) || { echo "native scale-down did not remove ordinal $ordinal" >&2; exit 1; }
      sleep 2
    done
  done
}

bootstrap_singleton() {
  local output
  output=$(node 0 timeout -k 5s 90s /usr/bin/php /etc/manticoresearch/replica.php 2>&1) || { printf '%s\n' "$output"; exit 1; }
  printf '%s\n' "$output"
  grep -Fq 'The only data replica of the cluster: start the cluster from local data (safe_to_bootstrap: 1)' <<< "$output"
  wait_cluster 0 1
}

if [[ $mode == native-healthy ]]; then
  original=$(k get pvc "data-$fixture-0" -o jsonpath='{.metadata.uid}')
  sql 0 "INSERT INTO $cluster:pq (id, query, filters, tags) VALUES ($rule_id, 'nativehealthy', '', '')"
  for ordinal in 0 1 2; do sql "$ordinal" "SELECT id FROM pq WHERE id = $rule_id" | grep -qw "$rule_id"; done
  native_scale_to_one
  wait_cluster 0 1
  test "$(k get pvc "data-$fixture-0" -o jsonpath='{.metadata.uid}')" = "$original"
  sql 0 "SELECT id FROM pq WHERE id = $rule_id" | grep -qw "$rule_id"
  node 0 supervisorctl stop quorum_recover
  node 0 supervisorctl stop searchd
  node 0 grep -Eq '^safe_to_bootstrap:[[:space:]]*1[[:space:]]*$' /var/lib/manticore/grastate.dat
  node 0 sed -i -E 's/^safe_to_bootstrap:[[:space:]]*1[[:space:]]*$/safe_to_bootstrap: 0/' /var/lib/manticore/grastate.dat
  node 0 grep -Eq '^safe_to_bootstrap:[[:space:]]*0[[:space:]]*$' /var/lib/manticore/grastate.dat
  k wait --for=condition=Ready=false "pod/$fixture-0" --timeout=90s
  bootstrap_singleton
  sql 0 "SELECT id FROM pq WHERE id = $rule_id" | grep -qw "$rule_id"
  echo 'PASS (native-healthy): 3->1 deleted only excess PVCs, then singleton recovered its rule automatically'
  exit 0
fi

# Stop only pod-0's searchd; keep its local data and leave two healthy peers.
node 0 supervisorctl stop quorum_recover
node 0 supervisorctl stop searchd
node 0 grep -Eq '^safe_to_bootstrap:[[:space:]]*0[[:space:]]*$' /var/lib/manticore/grastate.dat
wait_cluster 1 2
wait_cluster 2 2
sql 1 "INSERT INTO $cluster:pq (id, query, filters, tags) VALUES ($rule_id, 'recoverytest', '', '')"
sql 2 "SELECT id FROM pq WHERE id = $rule_id" | grep -qw "$rule_id"
echo "Peers are primary and contain new rule $rule_id; pod-0 is stopped and stale"

# The last stopped node owns the newer rule; do not change Galera state files.
for ordinal in 1 2; do
  node "$ordinal" supervisorctl stop quorum_recover
done
node 1 supervisorctl stop searchd
wait_cluster 2 1
sql 2 "SELECT id FROM pq WHERE id = $rule_id" | grep -qw "$rule_id"
node 2 supervisorctl stop searchd
for ordinal in 0 1 2; do
  k wait --for=condition=Ready=false "pod/$fixture-$ordinal" --timeout=90s
done
node 0 grep -Eq '^safe_to_bootstrap:[[:space:]]*0[[:space:]]*$' /var/lib/manticore/grastate.dat
node 2 grep -Eq '^safe_to_bootstrap:[[:space:]]*1[[:space:]]*$' /var/lib/manticore/grastate.dat
echo 'All searchd processes stopped; pod-0 is stale and pod-2 is safe to bootstrap'

if [[ $mode == native-unsafe ]]; then
  # The setup proved pod-0 is stale, pod-2 holds the newest data and is the
  # safe bootstrap node. Native retention does not know about Galera state.
  original=$(k get pvc "data-$fixture-0" -o jsonpath='{.metadata.uid}')
  native_scale_to_one
  test "$(k get pvc "data-$fixture-0" -o jsonpath='{.metadata.uid}')" = "$original"
  bootstrap_singleton
  rows=$(sql 0 "SELECT id FROM pq WHERE id = $rule_id")
  if grep -qw "$rule_id" <<< "$rows"; then
    echo 'UNEXPECTED: older ordinal somehow has the newer rule' >&2; exit 1
  fi
  echo 'CONFIRMED DATA LOSS (native-unsafe): last safe ordinal PVC was deleted; stale ordinal 0 became primary without the newer rule'
  exit 0
fi

if [[ $mode == last ]]; then
  # Exercise the actual startup path of a non-zero ordinal without a manual
  # flag override. Start the other replicas and verify data and new writes.
  node 2 timeout -k 5s 90s /usr/bin/php /etc/manticoresearch/replica.php
  wait_cluster 2 1
  sql 2 "SELECT id FROM pq WHERE id = $rule_id" | grep -qw "$rule_id"
  node 0 timeout -k 5s 90s /usr/bin/php /etc/manticoresearch/replica.php
  node 1 timeout -k 5s 90s /usr/bin/php /etc/manticoresearch/replica.php
  for ordinal in 0 1 2; do
    wait_cluster "$ordinal" 3
    sql "$ordinal" "SELECT id FROM pq WHERE id = $rule_id" | grep -qw "$rule_id"
  done
  sql 2 "INSERT INTO $cluster:pq (id, query, filters, tags) VALUES (987654322, 'afterrecovery', '', '')"
  for ordinal in 0 1 2; do
    sql "$ordinal" 'SELECT id FROM pq WHERE id = 987654322' | grep -qw 987654322
  done
  echo 'PASS (last): the safe non-zero ordinal bootstrapped and all three nodes recovered the rule and replicated a new write'
  exit 0
fi

# StatefulSet PVC retention is the key: pod absence does not establish that
# other replicas have no data. Verify the identities of all three PVCs.
declare -A pvcs
for ordinal in 0 1 2; do
  claim="data-$fixture-$ordinal"
  pvcs[$ordinal]=$(k get pvc "$claim" -o jsonpath='{.metadata.uid}')
  test -n "${pvcs[$ordinal]}"
done
k scale "statefulset/$fixture" --replicas=0
# OrderedReady refuses to scale down unhealthy pods. All searchd processes
# have already been stopped gracefully and Galera flags checked above, so
# explicitly delete the fixture pods with normal graceful termination.
# Keep the StatefulSet at zero to prevent it from recreating them.
k delete pod -l "name=$fixture" --ignore-not-found --wait=true --timeout=120s
end=$((SECONDS + 180))
while [[ $(k get pods -l "name=$fixture" -o json | jq -r '.items | length') != 0 ]]; do
  if (( SECONDS >= end )); then
    echo 'TEST SETUP FAILED: not all pods were deleted' >&2
    exit 1
  fi
  sleep 2
done
for ordinal in 0 1 2; do
  test "$(k get pvc "data-$fixture-$ordinal" -o jsonpath='{.metadata.uid}')" = "${pvcs[$ordinal]}"
done
echo 'All pods deleted; all three original PVCs retained'
k scale "statefulset/$fixture" --replicas=1
end=$((SECONDS + 180))
while :; do
  logs=$(k logs "$fixture-0" -c manticore 2>/dev/null || true)
  if grep -Fq 'Has cluster' <<< "$logs"; then break; fi
  if (( SECONDS >= end )); then
    echo 'TEST SETUP FAILED: pod-0 never entered the existing-cluster startup path' >&2
    exit 1
  fi
  sleep 2
done
test "$(k get pods -l "name=$fixture" -o json | jq -r '[.items[].metadata.name] | join(",")')" = "$fixture-0"
for ordinal in 0 1 2; do
  test "$(k get pvc "data-$fixture-$ordinal" -o jsonpath='{.metadata.uid}')" = "${pvcs[$ordinal]}"
done
echo 'Only pod-0 exists; PVCs with newer state still exist'

# Observe real startup, not just the readiness probe. A safe refusal is
# acceptable on master and on the PR. A stale Primary is not.
end=$((SECONDS + 60))
while :; do
  if state=$(status 0 status 2>/dev/null); then
    if [[ $state == primary && $(status 0 node_state 2>/dev/null || true) == synced ]]; then
      rows=$(sql 0 "SELECT id FROM pq WHERE id = $rule_id")
      printf 'pod-0: primary/synced; rule lookup: %s\n' "$rows"
      if ! grep -qw "$rule_id" <<< "$rows"; then
        echo 'FAIL (single): pod-0 started a primary cluster without the newer rule, despite retained peer PVCs' >&2
        exit 1
      fi
      echo 'PASS (single): recovered the newer rule'
      exit 0
    fi
  fi
  if (( SECONDS >= end )); then break; fi
  sleep 2
done

# Avoid declaring success merely because an infrastructure error hid the
# result. Establish either a non-primary SQL status or an explicit safe wait.
logs=$(k logs "$fixture-0" -c manticore)
printf '%s\n' "$logs"
if grep -Eq 'The only (pod|data replica) of the cluster: start the cluster from local data \(safe_to_bootstrap: 1\)' <<< "$logs"; then
  echo 'FAIL (single): pod-0 overrode the bootstrap guard despite retained peer PVCs' >&2
  exit 1
fi
if state=$(status 0 status); then
  printf 'pod-0 cluster status: %s\n' "$state"
  if [[ $state == primary ]]; then
    rows=$(sql 0 "SELECT id FROM pq WHERE id = $rule_id")
    if ! grep -qw "$rule_id" <<< "$rows"; then
      echo 'FAIL (single): pod-0 became primary without the newer rule' >&2
      exit 1
    fi
  fi
elif ! grep -Fq "don't start the cluster from local data" <<< "$logs"; then
  echo 'TEST FAILED: no SQL status or explicit safe refusal' >&2
  exit 1
fi
echo 'PASS (single): no stale primary observed with other PVCs retained'

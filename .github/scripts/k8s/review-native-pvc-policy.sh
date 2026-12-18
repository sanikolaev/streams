#!/usr/bin/env bash
set -euo pipefail

# Isolated, disposable Kubernetes fixture; never touches the Streams namespace.
ns="streams-native-pvc-${GITHUB_RUN_ID:-$$}"
if kubectl get namespace "$ns" >/dev/null 2>&1; then
  echo "Refusing to use existing namespace $ns" >&2
  exit 1
fi
kubectl create namespace "$ns"
k() { kubectl -n "$ns" "$@"; }
cleanup() {
  local result=$?
  if (( result != 0 )); then
    k get sts,pods,pvc -o wide || true
    k get events --sort-by=.lastTimestamp || true
  fi
  kubectl delete namespace "$ns" --wait=false || true
}
trap cleanup EXIT

cat > /tmp/streams-native-pvc-fixture.yaml <<'YAML'
apiVersion: v1
kind: Service
metadata:
  name: retention
spec:
  clusterIP: None
  selector:
    app: retention
  ports:
    - port: 8080
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: retention
spec:
  serviceName: retention
  replicas: 3
  podManagementPolicy: Parallel
  persistentVolumeClaimRetentionPolicy:
    whenDeleted: Retain
    whenScaled: Delete
  selector:
    matchLabels:
      app: retention
  template:
    metadata:
      labels:
        app: retention
    spec:
      terminationGracePeriodSeconds: 20
      containers:
        - name: fixture
          image: busybox:1.36.1
          command: ["sh", "-c", "trap 'exit 0' TERM INT; while :; do sleep 1; done"]
          lifecycle:
            preStop:
              exec:
                command: ["sh", "-c", "sleep 8"]
          volumeMounts:
            - name: data
              mountPath: /data
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: ["ReadWriteOnce"]
        resources:
          requests:
            storage: 16Mi
YAML
k apply -f /tmp/streams-native-pvc-fixture.yaml
uid() { k get pvc "data-retention-$1" --ignore-not-found -o jsonpath='{.metadata.uid}'; }
pod_uid() { k get pod "retention-$1" --ignore-not-found -o jsonpath='{.metadata.uid}'; }
absent() { [[ -z $(k get "$1" "$2" --ignore-not-found -o name) ]]; }
terminating() { [[ -n $(k get pod "retention-$1" --ignore-not-found -o jsonpath='{.metadata.deletionTimestamp}') ]]; }
ready_replaced() {
  local ordinal=$1 old=$2 json
  json=$(k get pod "retention-$ordinal" --ignore-not-found -o json)
  [[ -n "$json" ]] && jq -e --arg old "$old" '.metadata.uid != $old and (.metadata.deletionTimestamp == null) and any(.status.conditions[]?; .type == "Ready" and .status == "True")' <<< "$json" >/dev/null
}
wait_for() {
  local description=$1 end=$((SECONDS + $2)); shift 2
  until "$@"; do
    if (( SECONDS >= end )); then echo "TIMEOUT: $description" >&2; return 1; fi
    sleep 1
  done
}
rollout() { k rollout status sts/retention --timeout=240s; }
marker() { k exec "retention-$1" -- cat /data/marker; }
write_marker() { k exec "retention-$1" -- sh -c 'printf %s "$1" > /data/marker' sh "$2"; }
rollout
declare -A original
for i in 0 1 2; do
  original[$i]=$(uid "$i"); test -n "${original[$i]}"
  write_marker "$i" "original-$i"
done
echo "SETUP: three bound claims with distinct data"

k scale sts/retention --replicas=2
wait_for "scale-down pod gone" 150 absent pod retention-2
wait_for "scale-down claim gone" 150 absent pvc data-retention-2
for i in 0 1; do test "$(uid "$i")" = "${original[$i]}"; test "$(marker "$i")" = "original-$i"; done
echo "PASS: healthy scale-down removes only the excess claim"

k scale sts/retention --replicas=3
wait_for "new replica ready" 180 ready_replaced 2 ""
first=$(uid 2); test -n "$first"; test "$first" != "${original[2]}"
k exec retention-2 -- test ! -e /data/marker
write_marker 2 rapid-old
old_pod=$(pod_uid 2)
k scale sts/retention --replicas=2
wait_for "pod enters graceful termination" 60 terminating 2
k scale sts/retention --replicas=3
wait_for "replacement pod ready after immediate scale-up" 200 ready_replaced 2 "$old_pod"
second=$(uid 2); test -n "$second"
if [[ "$second" == "$first" ]]; then
  test "$(marker 2)" = rapid-old
  echo "OBSERVATION: rapid scale-up cancelled the claim retirement; old claim and data reused"
else
  k exec retention-2 -- test ! -e /data/marker
  echo "OBSERVATION: rapid scale-up waited for old claim removal; new claim allocated"
fi
# The recreated pod must not mount a claim marked for deletion or owned by the
# removed pod. Check again after GC/controller reconciliation; never accept
# just 'pod Ready' as evidence that its storage will survive.
for attempt in $(seq 1 15); do
  test "$(uid 2)" = "$second"
  k get pvc data-retention-2 -o json | jq -e --arg old "$old_pod" '.metadata.deletionTimestamp == null and all(.metadata.ownerReferences[]?; .uid != $old)' >/dev/null
  sleep 1
done
for i in 0 1; do test "$(uid "$i")" = "${original[$i]}"; test "$(marker "$i")" = "original-$i"; done
echo "PASS: rapid scale-down/up leaves a usable claim and no stale ownerRef/deletionTimestamp; old=$first resulting=$second"

write_marker 2 restarted
old_pod=$(pod_uid 2)
k delete pod retention-2 --wait=true --timeout=90s
wait_for "ordinary restarted pod ready" 160 ready_replaced 2 "$old_pod"
test "$(uid 2)" = "$second"; test "$(marker 2)" = restarted
echo "PASS: ordinary pod restart preserves its PVC and data"

k patch sts retention --type=merge -p '{"spec":{"template":{"metadata":{"annotations":{"test-rollout":"1"}}}}}'
rollout
for i in 0 1; do test "$(uid "$i")" = "${original[$i]}"; test "$(marker "$i")" = "original-$i"; done
test "$(uid 2)" = "$second"; test "$(marker 2)" = restarted
echo "PASS: rolling update preserves all claims"

# Exercise orphan/recreate with a rejected replacement manifest. This models
# the K8s resource lifecycle (the real UI rollback has its own regression).
k get sts retention -o json | jq 'del(.metadata.uid,.metadata.resourceVersion,.metadata.generation,.metadata.creationTimestamp,.metadata.managedFields,.status)' > /tmp/native-pvc-previous.json
k delete sts retention --cascade=orphan --wait=true --timeout=120s
if jq '.spec.serviceName="" | .spec.selector.matchLabels.app="not-the-pod-label"' /tmp/native-pvc-previous.json | k create -f -; then
  echo "TEST SETUP: invalid replacement unexpectedly accepted" >&2; exit 1
fi
k create -f /tmp/native-pvc-previous.json
rollout
for i in 0 1; do test "$(uid "$i")" = "${original[$i]}"; test "$(marker "$i")" = "original-$i"; done
test "$(uid 2)" = "$second"; test "$(marker 2)" = restarted
echo "PASS: orphan/recreate after rejected replacement preserves all claims"

# Existing unused claims created under Retain may predate enabling Delete.
k patch sts retention --type=merge -p '{"spec":{"persistentVolumeClaimRetentionPolicy":{"whenScaled":"Retain"}}}'
k scale sts/retention --replicas=2
wait_for "retained pod gone under Retain" 150 absent pod retention-2
test "$(uid 2)" = "$second"
k patch sts retention --type=merge -p '{"spec":{"persistentVolumeClaimRetentionPolicy":{"whenScaled":"Delete"}}}'
sleep 15
if [[ $(uid 2) == "$second" ]]; then
  echo "OBSERVATION: switching to Delete did not clean the already-unused PVC"
else
  echo "OBSERVATION: previously unused PVC changed/removed after policy switch"
fi
# Bring it back so the final scenario checks all three original active claims.
k scale sts/retention --replicas=3
wait_for "third replica ready again" 180 ready_replaced 2 ""
for i in 0 1 2; do test -n "$(uid "$i")"; done

# Destructive negative control in the disposable fixture, not a recommended
# operation: native policy has no exception for the last data replica.
k scale sts/retention --replicas=0
for i in 0 1 2; do
  wait_for "scale-to-zero pod $i gone" 150 absent pod "retention-$i"
  wait_for "scale-to-zero PVC $i gone" 150 absent pvc "data-retention-$i"
done
echo "CONFIRMED HAZARD: scale-to-zero deleted every data claim, including ordinal 0"

#!/usr/bin/env bash
set -euo pipefail

# Disposable CI-only namespace/test cluster. No production resource is modified.
ns="streams-fencing-${GITHUB_RUN_ID:-$$}"
policy="streams-fencing-${GITHUB_RUN_ID:-$$}"
kubectl get namespace "$ns" >/dev/null 2>&1 && { echo "Namespace already exists" >&2; exit 1; }
kubectl create namespace "$ns"
kubectl label namespace "$ns" streams-pvc-fencing="$policy"
k() { kubectl -n "$ns" "$@"; }
cleanup() {
  local result=$?
  if (( result != 0 )); then
    k get sts,pod,pvc -o wide || true
    k get events --sort-by=.lastTimestamp || true
    kubectl get validatingadmissionpolicy "$policy-pvc" "$policy-sts" -o yaml || true
  fi
  kubectl delete validatingadmissionpolicybinding "$policy-pvc" "$policy-sts" --ignore-not-found --wait=false || true
  kubectl delete validatingadmissionpolicy "$policy-pvc" "$policy-sts" --ignore-not-found --wait=false || true
  kubectl delete namespace "$ns" --wait=false || true
}
trap cleanup EXIT

# A deliberately strict admission gate: denying a claim deletion is much safer
# than adding a finalizer (which allows irreversible deletionTimestamp).
cat <<YAML | kubectl apply -f -
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: $policy-pvc
spec:
  failurePolicy: Fail
  matchConstraints:
    namespaceSelector:
      matchLabels:
        streams-pvc-fencing: $policy
    resourceRules:
      - apiGroups: [""]
        apiVersions: ["v1"]
        operations: ["DELETE"]
        resources: ["persistentvolumeclaims"]
  validations:
    - expression: "false"
      message: "experiment: retired PVC not approved"
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: $policy-pvc
spec:
  policyName: $policy-pvc
  validationActions: [Deny]
YAML

cat <<'YAML' | k apply -f -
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
  replicas: 2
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
      terminationGracePeriodSeconds: 15
      containers:
        - name: fixture
          image: busybox:1.36.1
          command: ["sh", "-c", "trap 'exit 0' TERM; while :; do sleep 1; done"]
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
k rollout status sts/retention --timeout=180s
claim=data-retention-1
old_uid=$(k get pvc "$claim" -o jsonpath='{.metadata.uid}')
k exec retention-1 -- sh -c 'echo original-data > /data/marker'
wait_for() {
  local description=$1 end=$((SECONDS + $2)); shift 2
  until "$@"; do
    if (( SECONDS >= end )); then echo "TIMEOUT: $description" >&2; return 1; fi
    sleep 1
  done
}
denied() {
  local expected=$1; shift
  local output
  if output=$("$@" 2>&1); then return 1; fi
  grep -Fq "$expected" <<< "$output" || { printf '%s\n' "$output" >&2; return 1; }
}
pvc_gate_active() { denied 'experiment: retired PVC not approved' k delete pvc "$claim" --dry-run=server; }
wait_for "PVC admission installed" 60 pvc_gate_active
k scale sts/retention --replicas=1
absent() { [[ -z $(k get "$1" "$2" --ignore-not-found -o name) ]]; }
wait_for "retired pod gone" 90 absent pod retention-1
test "$(k get pvc "$claim" -o jsonpath='{.metadata.uid}')" = "$old_uid"
test -z "$(k get pvc "$claim" -o jsonpath='{.metadata.deletionTimestamp}')"
k get pvc "$claim" -o json | jq -e 'any(.metadata.ownerReferences[]?; .kind == "Pod" and .name == "retention-1")'
echo "PASS: admission prevents irreversible PVC deletion after native scale-down"

k scale sts/retention --replicas=2
# The v1.32 StatefulSet controller refuses to create a pod with stale Pod ownership.
# Require the controller to observe the new desired generation, then sample for 15s.
observed() {
  k get sts retention -o json | jq -e '.status.observedGeneration == .metadata.generation' >/dev/null
}
wait_for "controller observed scale-up" 60 observed
for i in {1..15}; do
  absent pod retention-1
  test "$(k get pvc "$claim" -o jsonpath='{.metadata.uid}')" = "$old_uid"
  sleep 1
done
echo "PASS (negative control): native Delete plus a denied PVC deletion blocks scale-up"

k patch sts retention --type=merge -p '{"spec":{"persistentVolumeClaimRetentionPolicy":{"whenDeleted":"Retain","whenScaled":"Retain"}}}'
k rollout status sts/retention --timeout=180s
test "$(k get pvc "$claim" -o jsonpath='{.metadata.uid}')" = "$old_uid"
test "$(k exec retention-1 -- cat /data/marker)" = original-data
echo "PASS: switching to Retain restores the original data without deletion"

# A separate proof of API-level fencing. For a production design, lock/unlock
# permissions must be restricted to a dedicated cleanup identity. This experiment
# checks full-object updates and the scale subresource, not arbitrary pod creation.
cat <<YAML | kubectl apply -f -
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: $policy-sts
spec:
  failurePolicy: Fail
  matchConstraints:
    namespaceSelector:
      matchLabels:
        streams-pvc-fencing: $policy
    resourceRules:
      - apiGroups: ["apps"]
        apiVersions: ["v1"]
        operations: ["UPDATE"]
        resources: ["statefulsets", "statefulsets/scale"]
  validations:
    - expression: "!has(request.subResource) || request.subResource != 'scale'"
      message: "experiment: scale subresource disabled"
    - expression: "(has(request.subResource) && request.subResource == 'scale') || !has(oldObject.metadata.annotations) || !('streams.test/cleanup-lock' in oldObject.metadata.annotations) || object.spec.replicas == oldObject.spec.replicas"
      message: "experiment: replicas frozen while cleanup lock exists"
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: $policy-sts
spec:
  policyName: $policy-sts
  validationActions: [Deny]
YAML
scale_gate_active() { denied 'experiment: scale subresource disabled' k scale sts/retention --replicas=1 --dry-run=server; }
wait_for "scale admission installed" 60 scale_gate_active
k patch sts retention --type=merge -p '{"spec":{"replicas":1}}'
wait_for "retained pod gone" 90 absent pod retention-1
wait_for "controller observed retained scale-down" 60 observed
snapshot=$(k get sts retention -o json)
rv=$(jq -r '.metadata.resourceVersion' <<< "$snapshot")
lock_patch=$(jq -nc --arg rv "$rv" '[{"op":"test","path":"/metadata/resourceVersion","value":$rv},{"op":"add","path":"/metadata/annotations/streams.test~1cleanup-lock","value":"proof"}]')
# kubectl's apply created the annotations map. Fail on a stale snapshot, rather than retrying blindly.
k patch sts retention --type=json -p "$lock_patch"
denied 'experiment: replicas frozen while cleanup lock exists' k patch sts retention --type=merge -p '{"spec":{"replicas":2}}'
denied 'experiment: scale subresource disabled' k scale sts/retention --replicas=2
denied 'experiment: replicas frozen while cleanup lock exists' k patch sts retention --type=merge -p '{"metadata":{"annotations":{"streams.test/cleanup-lock":null}},"spec":{"replicas":2}}'
test "$(k get sts retention -o jsonpath='{.spec.replicas}')" = 1
echo "PASS: cleanup lock fences both full-object and scale-subresource replica changes"
k annotate sts retention streams.test/cleanup-lock-
k patch sts retention --type=merge -p '{"spec":{"replicas":2}}'
k rollout status sts/retention --timeout=180s
test "$(k get pvc "$claim" -o jsonpath='{.metadata.uid}')" = "$old_uid"
test "$(k exec retention-1 -- cat /data/marker)" = original-data
echo "PASS: unlocking makes normal scale-up possible with retained data"

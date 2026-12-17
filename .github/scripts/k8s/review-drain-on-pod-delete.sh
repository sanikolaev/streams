#!/usr/bin/env bash
set -euo pipefail

# Disposable pod with the *real* worker and Manticore containers/hooks from
# the tested pipeline. A native sidecar proxies PQ and delays one request for
# 10s, deterministically keeping a batch in flight during graceful deletion.
fixture=pr12-review-drain
pod=$fixture-0
pipeline=reviewdrain
input=$fixture-in
output=$fixture-out
group=$fixture-group
k() { kubectl -n "$APP_NAMESPACE" "$@"; }
kafka() { local tool=$1; shift; kubectl -n "$KAFKA_NAMESPACE" exec "$KAFKA_POD" -c kafka -- "/opt/bitnami/kafka/bin/$tool" --bootstrap-server localhost:9092 "$@"; }
node() { k exec "$pod" -c manticore -- "$@"; }
sql() { node sh -ec 'mysql -h0 -P"$MANTICORE_PORT" -B -N -e "$1"' sh "$1"; }
offset() { kafka kafka-consumer-groups.sh --describe --group "$group" 2>/dev/null | awk -v t="$input" '$2 == t && $3 == 0 {print $4}'; }
end_offset() { kafka kafka-get-offsets.sh --topic "$output" | awk -F: -v t="$output" '$1 == t && $2 == 0 {print $3}'; }
produce() { printf '%s\n' "$1" | kubectl -n "$KAFKA_NAMESPACE" exec -i "$KAFKA_POD" -c kafka -- /opt/bitnami/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic "$input"; }

# Refuse to operate on any pre-existing resources/topics (even in CI).
test -n "$PIPELINE"
test -z "$(k get pod "$pod" --ignore-not-found -o name)"
test -z "$(k get configmap "$fixture" --ignore-not-found -o name)"
existing=$(kafka kafka-topics.sh --list)
if grep -Fxq "$input" <<<"$existing" || grep -Fxq "$output" <<<"$existing"; then
  echo 'TEST SETUP: review topics already exist; refusing to reuse them' >&2; exit 1
fi
cleanup() {
  rc=$?
  if (( rc != 0 )); then
    k get pod "$pod" -o wide || true
    for container in manticore worker pq-proxy; do k logs "$pod" -c "$container" --tail=100 || true; done
    kafka kafka-consumer-groups.sh --describe --group "$group" || true
  fi
  k delete pod "$pod" --ignore-not-found --wait=true --timeout=90s || true
  k delete configmap "$fixture" --ignore-not-found || true
  # The fixture topics and group are unique to the disposable CI broker. No
  # admin offset resets or operations on the normal integration-test topics.
}
trap cleanup EXIT
kafka kafka-topics.sh --create --topic "$input" --partitions=1 --replication-factor=1
kafka kafka-topics.sh --create --topic "$output" --partitions=1 --replication-factor=1

work=$(mktemp -d)
cat >"$work/router.php" <<'PHP'
<?php
$body = file_get_contents('php://input');
if (str_starts_with($body, 'CALL PQ') && str_contains($body, 'drainmarker')) {
    file_put_contents('/tmp/review-drain-entered', (string)time());
    error_log('Delayed real CALL PQ entered');
    sleep(10);
}
$curl = curl_init('http://127.0.0.1:9308'.$_SERVER['REQUEST_URI']);
curl_setopt_array($curl, [CURLOPT_POST => true, CURLOPT_POSTFIELDS => $body,
    CURLOPT_HTTPHEADER => ['Content-Type: text/plain'], CURLOPT_RETURNTRANSFER => true,
    CURLOPT_CONNECTTIMEOUT => 1, CURLOPT_TIMEOUT => 5]);
$reply = curl_exec($curl);
if ($reply === false) {
    error_log('PQ backend unavailable: '.curl_error($curl));
    http_response_code(503);
    echo 'PQ backend unavailable';
} else {
    http_response_code(curl_getinfo($curl, CURLINFO_HTTP_CODE));
    header('Content-Type: application/json');
    echo $reply;
}
PHP
k create configmap "$fixture" --from-file="$work/router.php"
rm -rf "$work"

# Keep the generated pipeline's real manticore/worker lifecycle hooks,
# images and security context. Use fresh emptyDir data, one replica, and
# distinct Kafka topics. The proxy is a native sidecar (K8s 1.32), so its
# termination does not create an artificial failure of its own.
k get statefulset "$PIPELINE" -o json | jq \
  --arg pod "$pod" --arg fixture "$fixture" --arg pipeline "$pipeline" \
  --arg input "$input" --arg output "$output" --arg group "$group" --arg namespace "$APP_NAMESPACE" '
  .spec.template as $template |
  ($template.spec.containers[] | select(.name | endswith("-manticore"))) as $manticore |
  def override($values): (. as $old | [$old[] | select(.name as $n | ($values | has($n)) | not)] + ($values | to_entries | map({name: .key, value: .value})));
  {apiVersion: "v1", kind: "Pod", metadata: {name: $pod,
    labels: ($template.metadata.labels | .name = $fixture | .label = $pipeline | .["app.kubernetes.io/pipeline"] = $pipeline)},
   spec: ($template.spec | .restartPolicy = "Never" | .terminationGracePeriodSeconds = 30 |
     .volumes += [{name: "data", emptyDir: {}}, {name: "review-proxy", configMap: {name: $fixture}}] |
     .containers = [
       ($manticore | .name = "manticore" | .env |= override({PIPELINE: $pipeline, MANTICORE_SERVICE_PATH: ("."+$fixture+"."+$namespace+".svc.cluster.local"), MANTICORE_RULES: "text=title", TELEGRAM_TOKEN: "", TELEGRAM_CHAT_ID: ""})),
       ($template.spec.containers[] | select(.name | endswith("-worker")) | .name = "worker" |
         .env |= override({LABEL: $pipeline, KAFKA_INPUT_TOPIC: $input, KAFKA_OUTPUT_TOPIC: $output,
          KAFKA_GROUP_NAME: $group, TRANSFORM_RULES: "title=>title", MANTICORE_FIELDS: "text=title", OUTPUT_DOCS: "1000",
          MANTICORE_HOST: "localhost:9306", MANTICORE_HTTP_PORT: "19308", MAX_BATCH_SIZE: "2", KAFKA_MAX_POLL_RECORDS: "1",
          INACTIVITY_THRESHOLD: "3600", MIN_THREADS: "1", MAX_THREADS: "1", SUSPEND: "0", JSLT_CONFIG: "", SCALER_HOST: "127.0.0.1:1"}))
     ] |
     .initContainers = ((.initContainers // []) + [{name: "pq-proxy", image: $manticore.image, imagePullPolicy: $manticore.imagePullPolicy,
       restartPolicy: "Always", command: ["php", "-S", "0.0.0.0:19308", "/review-proxy/router.php"],
       volumeMounts: [{name: "review-proxy", mountPath: "/review-proxy", readOnly: true}]}]))}' | k create -f -
k wait --for=condition=Ready "pod/$pod" --timeout=300s
# The Java readiness probe only detects a running JVM. Wait for real Kafka
# partition assignment before publishing the first control message.
deadline=$((SECONDS + 90))
until kafka kafka-consumer-groups.sh --describe --group "$group" --members --verbose 2>/dev/null | grep -Eq "$input(:0|\\(0\\))"; do
  (( SECONDS < deadline )) || { echo "TEST SETUP: Java worker did not acquire the input partition" >&2; exit 1; }
  sleep 1
done
sleep 3
sql "INSERT INTO ${pipeline}_cluster:pq (id, query, filters, tags) VALUES (1, 'controlmarker | drainmarker', '', '')"

# Verify the actual worker, rule, and proxy with a completed control batch.
produce '{"id":"control","title":"controlmarker"}'
deadline=$((SECONDS + 120))
until [[ $(offset || true) == 1 && $(end_offset || true) == 1 ]]; do
  (( SECONDS < deadline )) || { echo 'TEST SETUP: control batch did not produce and commit exactly one record' >&2; exit 1; }
  sleep 1
done
echo 'Control batch delivered and committed; injecting a delayed PQ request'

produce '{"id":"drain","title":"drainmarker"}' &
producer=$!
deadline=$((SECONDS + 90))
entered=''
until [[ $entered =~ ^[0-9]+$ ]]; do
  entered=$(k exec "$pod" -c pq-proxy -- cat /tmp/review-drain-entered 2>/dev/null || true)
  (( SECONDS < deadline )) || { echo 'TEST SETUP: never entered delayed PQ' >&2; exit 1; }
  [[ $entered =~ ^[0-9]+$ ]] || sleep 0.2
done
# Check that we are deleting during the request, not after the delay.
now=$(date +%s)
(( now - entered < 5 )) || { echo "TEST SETUP: detected delayed PQ too late ($entered -> $now)" >&2; exit 1; }
k delete pod "$pod" --wait=false
wait "$producer"
k wait --for=delete "pod/$pod" --timeout=90s
# There is no replacement pod, so a replay cannot hide the interrupted batch.
committed=$(offset || true)
produced=$(end_offset)
echo "After graceful pod deletion: committed=$committed output=$produced; expected 2/2"
if [[ $committed != 2 || $produced != 2 ]]; then
  echo 'REGRESSION: batch was in flight before the 30-second pod termination grace expired, but was not delivered and committed before the pod stopped' >&2
  exit 1
fi
echo 'PASS: the worker drained the batch before Manticore was terminated'

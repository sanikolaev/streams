<?php
// Run the real Scaler::scaleDown, replacing only the Kubernetes API and DB.
// No real PVCs are touched. The simulated API accepts a scale-down, then a
// concurrent operator scales back up before the scaler issues its DELETE.
require __DIR__.'/../docker/scaler/curl.php';
require __DIR__.'/../docker/scaler/response.php';
require __DIR__.'/../docker/scaler/decision.php';
require __DIR__.'/../docker/scaler/scaler.php';

final class ConcurrentScaleApi extends Curl
{
    public int $desired = 2;
    public bool $patchSeen = false;
    public array $deleted = [];

    public function __construct() {}

    public function get($url)
    {
        return ['status' => self::STATUS_SUCCESS, 'result' => [
            'metadata' => ['resourceVersion' => $this->patchSeen ? '103' : '101', 'generation' => 3],
            'spec' => ['replicas' => $this->desired],
            'status' => ['readyReplicas' => 2, 'observedGeneration' => 3,
                'currentRevision' => 'r1', 'updateRevision' => 'r1', 'updatedReplicas' => 2],
        ]];
    }

    public function replaceRequest($url, $content)
    {
        $patch = json_decode($content, true, 512, JSON_THROW_ON_ERROR);
        if (!in_array(['op' => 'replace', 'path' => '/spec/replicas', 'value' => 1], $patch, true)) {
            throw new RuntimeException('TEST SETUP: unexpected scaling patch: '.$content);
        }
        $this->patchSeen = true;
        $this->desired = 1;
        $response = ['status' => self::STATUS_SUCCESS, 'result' => ['spec' => ['replicas' => 1]]];
        // Independent API writer wins before the PVC cleanup request.
        $this->desired = 2;
        return $response;
    }

    public function delete($url)
    {
        $this->deleted[] = ['url' => $url, 'desired' => $this->desired];
        return ['status' => self::STATUS_SUCCESS];
    }
}

$api = new ConcurrentScaleApi();
$reflection = new ReflectionClass(Scaler::class);
$scaler = $reflection->newInstanceWithoutConstructor();
foreach ([
    'curl' => $api, 'response' => new Response(), 'threads' => 2,
    'namespace' => 'review', 'releaseName' => 'ms', 'label' => 'm1',
    'resourceVersion' => '101', 'annotations' => null, 'nextScaling' => 0,
    'minThreads' => 1, 'maxThreads' => 3,
] as $key => $value) {
    $reflection->getProperty($key)->setValue($scaler, $value);
}
putenv('SKIP_SCALING=0');
$reflection->getMethod('scaleDown')->invoke($scaler);
if (!$api->patchSeen || $api->desired !== 2) {
    throw new RuntimeException('TEST SETUP: failed to simulate successful scale-down followed by scale-up');
}
foreach ($api->deleted as $deletion) {
    if (str_ends_with($deletion['url'], '/data-ms-m1-pipeline-1') && $deletion['desired'] === 2) {
        fwrite(STDERR, 'REGRESSION: deleted data PVC for replica 1 after it was wanted again (desired=2): '.json_encode($deletion).PHP_EOL);
        exit(1);
    }
}
echo "PASS: no deleted PVC belongs to an intended replica\n";

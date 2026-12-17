<?php
// Test the actual immutable-field migration with a simulated Kubernetes API.
// A permanent validation rejection affects only the new manifest; restoring
// the previously valid controller must remain possible.
require __DIR__.'/../ui/app/Services/Curl/CurlService.php';
require __DIR__.'/../ui/app/Services/Curl/KubeService.php';
require __DIR__.'/../ui/app/Services/StreamsService.php';

use App\Services\Curl\CurlService;
use App\Services\Curl\KubeService;
use App\Services\StreamsService;

function fixture(string $service): array
{
    return ['apiVersion' => 'apps/v1', 'kind' => 'StatefulSet',
        'metadata' => ['name' => 'ms-m1-pipeline', 'namespace' => 'review'],
        'spec' => ['serviceName' => $service, 'replicas' => 2,
            'selector' => ['matchLabels' => ['name' => 'fixture']],
            'template' => ['metadata' => ['labels' => ['name' => 'fixture']],
                'spec' => ['containers' => [['name' => 'manticore', 'image' => 'fixture:old']]]]]];
}

final class RecreateApi extends KubeService
{
    public ?array $controller;
    public int $rejections = 0;
    private string $errorText = '';

    public function __construct() {
        $this->controller = fixture('old-service');
        $this->controller['metadata'] += ['uid' => 'old-uid', 'resourceVersion' => '8', 'generation' => 2];
        $this->controller['status'] = ['readyReplicas' => 2];
    }

    public function get($url)
    {
        return $this->controller === null
            ? ['status' => self::STATUS_ERROR, 'message' => 'Request error. Status = 404']
            : ['status' => self::STATUS_SUCCESS, 'result' => $this->controller];
    }

    public function removeWithPreconditions(string $url, string $uid, string $resourceVersion): array
    {
        if ($uid !== 'old-uid' || $resourceVersion !== '8') {
            throw new RuntimeException('TEST SETUP: expected versioned non-cascading deletion');
        }
        $this->controller = null;
        return ['status' => self::STATUS_SUCCESS];
    }

    public function sendFile($url, $content)
    {
        $manifest = json_decode($content, true, 512, JSON_THROW_ON_ERROR);
        if (($manifest['spec']['serviceName'] ?? '') === 'new-service') {
            $this->rejections++;
            $this->errorText = 'Request error. Status = 422: new manifest rejected';
            return ['status' => self::STATUS_ERROR, 'message' => $this->errorText];
        }
        if (isset($manifest['metadata']['uid']) || isset($manifest['metadata']['resourceVersion']) || isset($manifest['status'])) {
            throw new RuntimeException('Rollback resubmitted server-generated metadata');
        }
        $this->controller = $manifest;
        return ['status' => self::STATUS_SUCCESS];
    }

    public function getError() { return $this->errorText; }
}

$api = new RecreateApi();
$service = new class($api) extends StreamsService {
    public function __construct(KubeService $api) { $this->kubeService = $api; }
    protected function sleep(int $seconds): void {}
    // JSON is also valid Kubernetes input; avoid loading Laravel or Symfony
    // just to encode the manifest. The production migration is not mocked.
    protected function emitYaml($data): string { return json_encode($data, JSON_THROW_ON_ERROR); }
    public function migrate(array $yaml): bool
    {
        return $this->replaceResource('https://kubernetes.default.svc/apis/apps/v1/namespaces/review/statefulsets', $yaml);
    }
};
$result = $service->migrate(fixture('new-service'));
if (!$api->rejections) {
    throw new RuntimeException('TEST SETUP: Kubernetes did not reject the replacement');
}
if ($api->controller === null) {
    fwrite(STDERR, 'REGRESSION: after 422 rejection no StatefulSet controller exists; existing pods are orphaned.'.PHP_EOL);
    exit(1);
}
if ($result || $api->controller['spec']['serviceName'] !== 'old-service') {
    throw new RuntimeException('Expected a reported migration error and the previous controller to remain present');
}
echo "PASS: rejected migration preserved or restored the previous controller\n";

<?php
// Run against the exact auto-replication vendor code shipped in the built
// Manticore image. No Galera commands or network requests are issued here.
// The local pod is non-primary/NotReady. Another pod has a live primary
// searchd but is NotReady because its worker is not ready. Absence from the
// ready-pod list must not authorize pc.bootstrap.
require '/etc/manticoresearch/vendor/autoload.php';

use Core\K8s\ApiClient;
use Core\K8s\Resources;
use Core\Manticore\ManticoreConnector;
use Core\Manticore\ManticoreJson;
use Core\Notifications\NotificationStub;

final class FixturePodApi extends ApiClient
{
    public bool $peerReady = false;
    public function __construct() {}

    public function getManticorePods(array $labels = null)
    {
        $pod = static function (string $name, string $ip, bool $ready, bool $manticoreReady): array {
            return ['metadata' => ['name' => $name], 'status' => [
                'phase' => 'Running', 'podIP' => $ip,
                'conditions' => [['type' => 'Ready', 'status' => $ready ? 'True' : 'False']],
                'containerStatuses' => [['name' => 'manticore', 'ready' => $manticoreReady],
                    ['name' => 'worker', 'ready' => $ready]],
            ]];
        };
        return ['items' => [$pod(gethostname(), '10.1.1.10', false, false),
            $pod('primary-peer', '10.1.1.11', $this->peerReady, true)]];
    }
}

final class KnownPrimaryConnection extends ManticoreConnector
{
    public function __construct() {}
    public function isClusterPrimary(): bool { return true; }
}

final class QuorumDecisionFixture extends ManticoreJson
{
    public array $probed = [];
    public function __construct() { $this->clusterName = 'review_cluster'; }
    protected function getManticoreConnection($hostname, $port, $shortClusterName, $attempts): ManticoreConnector
    {
        $this->probed[] = $hostname;
        if ($hostname !== '10.1.1.11') {
            throw new RuntimeException('TEST SETUP: unexpected peer '.$hostname);
        }
        return new KnownPrimaryConnection();
    }
}

$api = new FixturePodApi();
$json = new QuorumDecisionFixture();
$api->peerReady = true;
$readyResources = new Resources($api, [], new NotificationStub());
if ($json->isAllNodesNonPrimary($readyResources, 9306) || $json->probed !== ['10.1.1.11']) {
    throw new RuntimeException('TEST SETUP: positive primary detection failed for the Ready control peer');
}
$api->peerReady = false;
$json->probed = [];
$resources = new Resources($api, [], new NotificationStub());
if ($json->isAllNodesNonPrimary($resources, 9306)) {
    fwrite(STDERR, 'REGRESSION: quorum.php would authorize pc.bootstrap despite a live primary peer; probed='.json_encode($json->probed).PHP_EOL);
    exit(1);
}
echo "PASS: NotReady primary peer does not authorize forced bootstrap\n";

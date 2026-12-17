<?php
// Run against the exact auto-replication vendor code shipped in the built
// Manticore image. No Galera commands or network requests are issued here.
// The local pod is non-primary/NotReady. Another pod has a live primary
// searchd but is NotReady because its worker is not ready. Absence from the
// ready-pod list must not authorize pc.bootstrap.
require '/etc/manticoresearch/vendor/autoload.php';
require '/etc/manticoresearch/quorum_recovery.php';

use Core\K8s\ApiClient;
use Core\Manticore\ManticoreConnector;

final class FixturePodApi extends ApiClient
{
    public bool $peerReady = false;
    public bool $peerPresent = true;
    public string $peerIp = '10.1.1.11';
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
        $items = [$pod(gethostname(), '10.1.1.10', false, false)];
        if ($this->peerPresent) {
            $items[] = $pod('primary-peer', $this->peerIp, $this->peerReady, true);
        }
        return ['items' => $items];
    }
}

final class KnownPrimaryConnection extends QuorumPeerConnector
{
    public function __construct(private string $state) { $this->clusterName = 'review_cluster'; }
    public function getStatus($log = true): void {
        $this->searchdStatus = ['cluster_name' => 'review_cluster', 'cluster_review_cluster_status' => $this->state];
    }
}

final class QuorumDecisionFixture extends QuorumRecovery
{
    public array $probed = [];
    public string $peerState = 'primary';
    public bool $unreachable = false;
    public function __construct() { $this->clusterName = 'review_cluster'; }
    protected function getManticoreConnection($hostname, $port, $shortClusterName, $attempts): ManticoreConnector
    {
        $this->probed[] = $hostname;
        if ($hostname !== '10.1.1.11') {
            throw new RuntimeException('TEST SETUP: unexpected peer '.$hostname);
        }
        if ($this->unreachable) { throw new RuntimeException('peer not reachable'); }
        return new KnownPrimaryConnection($this->peerState);
    }
}

$api = new FixturePodApi();
$json = new QuorumDecisionFixture();
$api->peerReady = true;
if ($json->allPeersNonPrimary($api, [], 9306) || $json->probed !== ['10.1.1.11']) {
    throw new RuntimeException('TEST SETUP: positive primary detection failed for the Ready control peer');
}
$api->peerReady = false;
$json->probed = [];
if ($json->allPeersNonPrimary($api, [], 9306) || $json->probed !== ['10.1.1.11']) {
    fwrite(STDERR, 'REGRESSION: quorum.php would authorize pc.bootstrap despite a live primary peer; probed='.json_encode($json->probed).PHP_EOL);
    exit(1);
}
echo "PASS: NotReady primary peer does not authorize forced bootstrap\n";

$json->peerState = 'non-primary';
if (!$json->allPeersNonPrimary($api, [], 9306)) { throw new RuntimeException('All reachable peers confirmed non-primary should permit recovery'); }
$json->peerState = '';
if ($json->allPeersNonPrimary($api, [], 9306)) { throw new RuntimeException('Missing status authorized recovery'); }
$json->peerState = 'non-primary';
$json->unreachable = true;
if ($json->allPeersNonPrimary($api, [], 9306)) { throw new RuntimeException('Unreachable peer authorized recovery'); }
$json->unreachable = false;
$api->peerIp = '';
if ($json->allPeersNonPrimary($api, [], 9306)) { throw new RuntimeException('Peer without IP authorized recovery'); }
$api->peerPresent = false;
if ($json->allPeersNonPrimary($api, [], 9306)) { throw new RuntimeException('Empty peer list authorized recovery'); }
echo "PASS: quorum decision fails closed for incomplete observations\n";

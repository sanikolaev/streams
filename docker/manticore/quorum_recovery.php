<?php

use Core\K8s\ApiClient;
use Core\Manticore\ManticoreStreamsJson;
use Core\Manticore\ManticoreConnector;

class QuorumPeerConnector extends ManticoreConnector
{
    public function isConfirmedNonPrimary(): bool
    {
        $this->getStatus(false);
        $state = $this->searchdStatus['cluster_'.$this->clusterName.'_status'] ?? '';
        return ($this->searchdStatus['cluster_name'] ?? '') === $this->clusterName
            && in_array(strtolower($state), ['non-primary', 'non_primary', 'nonprimary'], true);
    }
}

/**
 * Read the unfiltered pod list. Worker readiness is not evidence about Galera.
 * Never authorize forced recovery with an incomplete view or an unreachable peer.
 */
class QuorumRecovery extends ManticoreStreamsJson
{
    protected function getManticoreConnection($hostname, $port, $clusterName, $attempts): ManticoreConnector
    {
        // ManticoreConnector adds the suffix itself.
        $shortName = str_ends_with($clusterName, '_cluster') ? substr($clusterName, 0, -8) : $clusterName;
        return new QuorumPeerConnector($hostname, $port, $shortName, $attempts);
    }

    public function allPeersNonPrimary(ApiClient $api, array $labels, $port): bool
    {
        try {
            $list = $api->getManticorePods($labels);
            if (!is_array($list['items'] ?? null) || !empty($list['metadata']['continue'])) {
                return false;
            }

            $self = false;
            $peers = [];
            foreach ($list['items'] as $pod) {
                $name = $pod['metadata']['name'] ?? '';
                if ($name === gethostname()) {
                    $self = true;
                    continue;
                }
                // Even a NotReady or terminating pod may still be primary.
                $ip = $pod['status']['podIP'] ?? '';
                if ($name === '' || $ip === '') {
                    return false;
                }
                $peers[$name] = $ip;
            }

            // Empty peer lists cannot establish quorum. Safe singleton startup
            // is handled by replica.php using the StatefulSet and PVC checks.
            if (!$self || !$peers) {
                return false;
            }
            foreach ($peers as $ip) {
                $peer = $this->getManticoreConnection($ip, $port, $this->clusterName, 1);
                if (!($peer instanceof QuorumPeerConnector) || !$peer->isConfirmedNonPrimary()) {
                    return false;
                }
            }
            return true;
        } catch (\Throwable $exception) {
            error_log('Cannot safely establish quorum: '.$exception->getMessage());
            return false;
        }
    }
}

<?php

class Scaler
{
    /* Default seconds between two replica changes; SCALE_DELAY env overrides it */
    const SCALE_DELAY = 900;
    /*
     * Earliest time of the next replica change, kept on the statefulset: the scaler runs several
     * replicas behind one service, so a file in the pod would give each of them its own delay
     */
    const NEXT_SCALING_ANNOTATION = 'manticoresearch.com/next-scaling';

    private $lag;
    private $lastQueryProcessingTime = null;
    private $docsPerSecond = 1;
    private $threads = 1;
    private $batchSize = 0;
    private $label;
    private $groupLag = null;
    private $groupMembers = null;
    private $groupStable = null;
    private $groupPartitions = null;
    private $readyReplicas = 0;
    private $rolloutInProgress = false;
    private int $nextScaling = 0;
    private ?array $annotations = null;
    private string $resourceVersion = '';
    private array $statefulSet = [];
    private bool $checkpointLocked = false;
    private string $reason = '';

    private $maxBatchSize;
    private $minThreads = 1;
    private $maxThreads = 1;
    private $maxQueryProcessingTime;

    private Response $response;
    private Curl $curl;

    private mysqli $connection;
    private string $namespace = '';
    /**
     * @var array|false|string
     */
    private $releaseName;

    public function __construct()
    {
        $this->response = new Response();

        /* activate reporting */
        mysqli_report(MYSQLI_REPORT_ERROR | MYSQLI_REPORT_STRICT);

        try {
            $this->connection = @new mysqli(getenv("METRICS_STORAGE_URL"), '', '', '');
            $this->connection->set_charset("utf8");
        } catch (Throwable $exception) {
            $this->response->error = $exception->getMessage();
            $this->response->printResponse(500);
            die();
        }

        if (file_exists('/var/run/secrets/kubernetes.io/serviceaccount/namespace')) {
            $this->namespace = trim(file_get_contents('/var/run/secrets/kubernetes.io/serviceaccount/namespace'));
        }

        $this->maxQueryProcessingTime = getenv("MAX_QUERY_PROCESSING_TIME");
        $this->releaseName            = getenv("RELEASE_NAME");
        $this->curl                   = new Curl();


        foreach (
            [
                'minThreads',
                'maxThreads',
                'lag',
                'label',
                'lastQueryProcessingTime',
                'batchSize',
                'maxBatchSize',
                'groupLag',
                'groupMembers',
                'groupStable',
                'groupPartitions',
            ] as $k
        ) {
            if (isset($_POST[$k])) {
                $this->$k = $_POST[$k];
            }
        }

        $this->loadStatefulSet();

        $this->docsPerSecond = $this->getWorkerProcessing();

        if ($this->batchSize === 0) {
            $this->batchSize = 1;
        }
    }

    public function getWorkerProcessing()
    {
        $time = time() - 15;
        $query
              = "select value as processed from metrics where match('@metric_name {$this->label}_worker_processed_per_sec') and scrapTime > ".$time." GROUP BY tag";


        $result = $this->connection->query($query);
        if ($result) {
            $result     = $result->fetch_all(MYSQLI_ASSOC);
            $processed = 0;
            foreach ($result as $worker) {
                $processed += (int)$worker['processed'];
            }

            return $processed;
        }


        return 0;
    }

    public function check(): void
    {
        // Without batchSize in the response the worker falls back to half of the max batch,
        // so answer with its current batch unless the decision below changes it
        if ((int)$this->batchSize > 0) {
            $this->response->batchSize = (int)$this->batchSize;
        }

        // A worker without assigned partitions (just started, or between rebalances) sends no lag
        if ($this->lag !== null && $this->lag !== '') {
            $decision = ScalingDecision::decide([
                'ownLag'                  => $this->lag,
                'groupLag'                => $this->groupLag,
                'groupMembers'            => $this->groupMembers,
                'groupStable'             => (int)$this->groupStable === 1,
                'groupPartitions'         => $this->groupPartitions,
                'docsPerSecond'           => $this->docsPerSecond,
                'threads'                 => $this->threads,
                'readyReplicas'           => $this->readyReplicas,
                'rolloutInProgress'       => $this->rolloutInProgress,
                'checkpointLocked'        => $this->checkpointLocked,
                'batchSize'               => $this->batchSize,
                'maxBatchSize'            => $this->maxBatchSize,
                'lastQueryProcessingTime' => $this->lastQueryProcessingTime,
                'maxQueryProcessingTime'  => $this->maxQueryProcessingTime,
            ]);

            $this->response->lagProcessingTime      = $decision['lagProcessingTime'];
            $this->response->groupLagProcessingTime = $decision['groupLagProcessingTime'];
            $this->response->lag                    = $this->lag;
            $this->response->groupLag               = $this->groupLag;
            $this->response->docsPerSecond          = $this->docsPerSecond;
            $this->response->reason                 = $decision['reason'];
            $this->reason                           = $decision['reason'];

            if ($decision['batch'] === 'inc') {
                $this->increaseBatch();
            } elseif ($decision['batch'] === 'dec') {
                $this->decreaseBatch();
            }

            if ($decision['scale'] === 'up') {
                $this->scaleUp();
            } elseif ($decision['scale'] === 'down') {
                $this->scaleDown();
            }
        }

        $this->response->printResponse();
    }

    private function increaseBatch(): void
    {
        $this->batchSize = ceil($this->batchSize *= 1.5);
        if ( ! empty($this->maxBatchSize) && $this->batchSize > $this->maxBatchSize) {
            $this->batchSize = $this->maxBatchSize;
        }
        $this->response->batchSize = $this->batchSize;
    }

    private function decreaseBatch(): void
    {
        $this->batchSize = ceil($this->batchSize /= 1.5);

        $minBatch = $this->maxBatchSize * 0.05;
        if ($this->batchSize < $minBatch) {
            $this->batchSize = $minBatch;
        }
        $this->response->batchSize = $this->batchSize;
    }

    private function scaleUp(): void
    {
        $this->threads += 1;
        if ($this->threads > $this->maxThreads) {
            $this->threads = $this->maxThreads;

            return;
        }
        $this->scale();
    }

    private function scaleDown(): void
    {
        $this->threads -= 1;
        if ($this->threads < $this->minThreads) {
            $this->threads = $this->minThreads;

            return;
        }
        $this->scale($this->threads + 1);
    }

    private function scale(?int $from = null)
    {
        // The annotation is persistent; never expire it on a local timer. A concurrent
        // acquisition is also protected by the resourceVersion test below.
        if ($this->checkpointLocked) {
            return;
        }

        $skipScaling = getenv("SKIP_SCALING");
        if ( ! empty($skipScaling) && (int)$skipScaling === 1) {
            $message = 'SKIP_SCALING flag passed. Skipping scaling-related calculations for pipeline '.$this->label;
            $this->log($message);
            $this->response->message = $message;

            return;
        }


        if ($this->nextScaling > time()) {
            $this->log('Skipping scaling of '.$this->label.', because the scale delay is not exceeded yet');

            return;
        }

        $host
            = "https://kubernetes.default.svc/apis/apps/v1/namespaces/$this->namespace/statefulsets/$this->releaseName-$this->label-pipeline";
        $next = (string)(time() + $this->scaleDelay());
        // The test makes the patch fail if another scaler replica changed the statefulset since it
        // was read, so two replicas can't both scale on the same reports
        $content = [
            ['op' => 'test', 'path' => '/metadata/resourceVersion', 'value' => $this->resourceVersion],
            ['op' => 'replace', 'path' => '/spec/replicas', 'value' => (int)$this->threads],
            $this->annotations === null
                ? ['op' => 'add', 'path' => '/metadata/annotations', 'value' => [self::NEXT_SCALING_ANNOTATION => $next]]
                : ['op' => 'add', 'path' => '/metadata/annotations/'.str_replace('/', '~1', self::NEXT_SCALING_ANNOTATION), 'value' => $next],
        ];

        // Opt-in observation only: bind the identities to the atomic scale-down,
        // never to a later, possibly unrelated claim with the same name.
        $selected = json_decode(getenv('CHECKPOINT_RETIREMENT_PIPELINES') ?: '[]', true);
        if ($from !== null && is_array($selected) && in_array((string)$this->label, $selected, true)) {
            $observation = $this->observeRetirement((int)$this->threads);
            if ($observation === null) {
                $this->log('Retaining replicas: incomplete retirement identity observation for '.$this->label);
                return;
            }
            array_unshift($content, ['op' => 'test', 'path' => '/metadata/uid',
                'value' => $observation['statefulSetUid']]);
            $value = json_encode($observation, JSON_THROW_ON_ERROR);
            if ($this->annotations === null) {
                $content[count($content) - 1]['value'][ScalingDecision::RETIREMENT_ANNOTATION] = $value;
            } else {
                $content[] = ['op' => 'add', 'path' => '/metadata/annotations/'.str_replace('/', '~1', ScalingDecision::RETIREMENT_ANNOTATION), 'value' => $value];
            }
        } elseif (array_key_exists(ScalingDecision::RETIREMENT_ANNOTATION, $this->annotations ?? [])) {
            // Do not let a new topology change leave an old observation looking current.
            $content[] = ['op' => 'remove', 'path' => '/metadata/annotations/'.str_replace('/', '~1', ScalingDecision::RETIREMENT_ANNOTATION)];
        }

        $this->log('Start scaling '.$host.' to '.(int)$this->threads.' replicas: '.$this->reason);

        $request = $this->curl->replaceRequest($host, json_encode($content));
        if (($request['status'] ?? '') === Curl::STATUS_ERROR) {
            $this->log('Scaling error '.json_encode($this->curl->getErrors()));

            return;
        }

        // Report the new count only after Kubernetes accepted the CAS patch.
        $this->response->threads = $this->threads;
        if ($from !== null) {
            $this->retainRemovedReplicaClaim($from);
        }
    }

    private function observeRetirement(int $to): ?array
    {
        $name = $this->statefulSet['metadata']['name'] ?? '';
        if ($name !== "$this->releaseName-$this->label-pipeline") {
            return null;
        }
        $pods = [];
        $claims = [];
        $base = "https://kubernetes.default.svc/api/v1/namespaces/$this->namespace";
        for ($i = 0; $i <= $to; ++$i) {
            $pod = $this->curl->get("$base/pods/$name-$i");
            $claim = $this->curl->get("$base/persistentvolumeclaims/data-$name-$i");
            if (($pod['status'] ?? '') !== Curl::STATUS_SUCCESS || ($claim['status'] ?? '') !== Curl::STATUS_SUCCESS) {
                return null;
            }
            $pods[] = $pod['result'] ?? [];
            $claims[] = $claim['result'] ?? [];
        }
        return ScalingDecision::retirementObservation($this->statefulSet, $to, $pods, $claims);
    }

    /**
     * Kubernetes offers no atomic check of StatefulSet replicas when deleting a
     * separate PVC. Even a fresh GET followed by DELETE has a race with a
     * concurrent scale-up. Retain the claim instead of risking active data.
     * Operators may clean up confirmed stale claims under a maintenance lock.
     */
    private function retainRemovedReplicaClaim(int $from): void
    {
        $claim = ScalingDecision::removedReplicaClaim("$this->releaseName-$this->label-pipeline", $from, (int)$this->threads);
        if ($claim === null) {
            return;
        }

        $this->log('Retaining claim '.$claim.' after scale-down (automatic deletion is unsafe during concurrent scaling)');
    }

    /**
     * Desired and ready replicas of the pipeline statefulset, and whether it is being rolled out.
     */
    private function loadStatefulSet(): void
    {
        $host
                 = "https://kubernetes.default.svc/apis/apps/v1/namespaces/$this->namespace/statefulsets/$this->releaseName-$this->label-pipeline";
        $request = $this->curl->get($host);
        $sts     = $request['result'] ?? [];

        $this->statefulSet = $sts;
        $this->threads         = (int)($sts['spec']['replicas'] ?? $sts['status']['replicas'] ?? 1);
        $this->resourceVersion = (string)($sts['metadata']['resourceVersion'] ?? '');
        $this->annotations     = $sts['metadata']['annotations'] ?? null;
        $this->checkpointLocked = array_key_exists(ScalingDecision::CHECKPOINT_EPOCH_ANNOTATION, $this->annotations ?? []);
        $this->nextScaling     = (int)($this->annotations[self::NEXT_SCALING_ANNOTATION] ?? 0);
        $this->readyReplicas = (int)($sts['status']['readyReplicas'] ?? 0);

        $status                  = $sts['status'] ?? [];
        $this->rolloutInProgress = empty($sts)
            || ($status['observedGeneration'] ?? 0) < ($sts['metadata']['generation'] ?? 0)
            || ($status['currentRevision'] ?? '') !== ($status['updateRevision'] ?? '')
            || (int)($status['updatedReplicas'] ?? 0) < $this->threads;
    }

    private function scaleDelay(): int
    {
        $delay = getenv('SCALE_DELAY');

        return is_numeric($delay) && (int)$delay > 0 ? (int)$delay : self::SCALE_DELAY;
    }

    function log($message)
    {
        $fp = fopen('php://stdout', 'wb');
        fwrite($fp, "$message\n");
        fclose($fp);
    }
}

<?php

use PHPUnit\Framework\TestCase;

require_once __DIR__.'/../decision.php';

/**
 * Regression tests for manticoresoftware/streams#19: the replica count must follow the lag of
 * the whole consumer group, not the lag of the worker that happened to report.
 */
final class ScalingDecisionTest extends TestCase
{
    /** A 3-replica pipeline in a consistent state, processing 1000 docs/s */
    private function report(array $override = []): array
    {
        return array_merge([
            'ownLag'                  => 0,
            'groupLag'                => 0,
            'groupMembers'            => 3,
            'groupStable'             => true,
            'groupPartitions'         => 4,
            'docsPerSecond'           => 1000,
            'threads'                 => 3,
            'readyReplicas'           => 3,
            'rolloutInProgress'       => false,
            'batchSize'               => 100,
            'maxBatchSize'            => 1000,
            'lastQueryProcessingTime' => null,
            'maxQueryProcessingTime'  => null,
        ], $override);
    }

    public function testUnevenLagIdleWorkerDoesNotScaleDown(): void
    {
        // The reporting worker has drained its partitions, the others are far behind.
        $decision = ScalingDecision::decide($this->report(['ownLag' => 0, 'groupLag' => 90000]));

        $this->assertSame('up', $decision['scale']);
        $this->assertSame('dec', $decision['batch'], 'The batch size still follows the own lag');
    }

    public function testHighGroupLagWithLowIndividualLagScalesUp(): void
    {
        $decision = ScalingDecision::decide($this->report(['ownLag' => 3000, 'groupLag' => 30000]));

        $this->assertSame('up', $decision['scale']);
    }

    public function testScalesDownOnlyWhenWholeGroupIsDrained(): void
    {
        $this->assertSame('down', ScalingDecision::decide($this->report(['groupLag' => 1000]))['scale']);
        // 5 s of group lag: between the thresholds, keep the replicas (hysteresis)
        $this->assertNull(ScalingDecision::decide($this->report(['groupLag' => 5000]))['scale']);
    }

    public function testMissingGroupReportNeverScales(): void
    {
        // Report from a worker without group state (old image, or the Kafka admin call failed)
        $decision = ScalingDecision::decide($this->report(['ownLag' => 0, 'groupLag' => null]));

        $this->assertNull($decision['scale']);
        $this->assertSame('dec', $decision['batch']);

        $decision = ScalingDecision::decide($this->report(['ownLag' => 90000, 'groupLag' => null]));
        $this->assertNull($decision['scale'], 'Old workers must not scale up by their own lag either');
        $this->assertSame('inc', $decision['batch']);
    }

    public function testStaleReportFromBeforeRebalanceDoesNotScale(): void
    {
        // Group is rebalancing: membership and lag are in flux
        $this->assertNull(ScalingDecision::decide($this->report(['groupStable' => false]))['scale']);
        // A replica was just removed: the group still has the old member
        $this->assertNull(ScalingDecision::decide($this->report(['groupMembers' => 4]))['scale']);
        // A replica was just added and hasn't joined the group yet
        $this->assertNull(ScalingDecision::decide($this->report(['groupMembers' => 2, 'groupLag' => 90000]))['scale']);
        // A replica is not ready
        $this->assertNull(ScalingDecision::decide($this->report(['readyReplicas' => 2]))['scale']);
    }

    public function testUnstableGroupKeepsBatchSize(): void
    {
        // A replica that just joined reports ownLag 0 (no partitions assigned yet): that must not
        // shrink its batch, and the others' batch must not change while partitions move
        foreach ([
            ['groupStable' => false],
            ['groupMembers' => 2, 'groupLag' => 90000],
            ['readyReplicas' => 2],
            ['rolloutInProgress' => true],
        ] as $state) {
            $decision = ScalingDecision::decide($this->report($state + ['ownLag' => 0]));
            $this->assertNull($decision['batch'], json_encode($state));
            $this->assertNull($decision['scale'], json_encode($state));
        }
    }

    public function testRolloutHoldsScaling(): void
    {
        // An old worker with no backlog during a rolling update must not scale the pipeline down
        $decision = ScalingDecision::decide($this->report(['rolloutInProgress' => true]));

        $this->assertNull($decision['scale']);
        $this->assertStringContainsString('rollout', $decision['reason']);
    }

    public function testSingleReplicaGrowsBatchBeforeScaling(): void
    {
        $single = ['threads' => 1, 'groupMembers' => 1, 'readyReplicas' => 1];

        $decision = ScalingDecision::decide($this->report($single + ['ownLag' => 30000, 'groupLag' => 30000]));
        $this->assertNull($decision['scale']);
        $this->assertSame('inc', $decision['batch']);

        $decision = ScalingDecision::decide($this->report($single + ['ownLag' => 30000, 'groupLag' => 30000, 'batchSize' => 1000]));
        $this->assertSame('up', $decision['scale'], 'Max batch reached: add a replica');

        $decision = ScalingDecision::decide($this->report($single));
        $this->assertNull($decision['scale'], 'Never scale below one replica');
    }

    public function testLatencyScalesUp(): void
    {
        $decision = ScalingDecision::decide($this->report([
            'groupLag' => 3000, 'lastQueryProcessingTime' => 5, 'maxQueryProcessingTime' => 2,
        ]));

        $this->assertSame('up', $decision['scale']);
    }

    public function testZeroThroughputWithLagCountsAsSlow(): void
    {
        $decision = ScalingDecision::decide($this->report(['groupLag' => 10, 'docsPerSecond' => 0]));

        $this->assertSame('up', $decision['scale']);
    }

    public function testScaleUpCannotExceedPartitions(): void
    {
        foreach ([2, 3, null] as $partitions) {
            $state = ['groupPartitions' => $partitions, 'groupLag' => 90000, 'ownLag' => 90000];
            $this->assertNull(ScalingDecision::decide($this->report($state))['scale']);
            $this->assertNull(ScalingDecision::decide($this->report($state + [
                'lastQueryProcessingTime' => 5, 'maxQueryProcessingTime' => 2,
            ]))['scale']);
        }
        $this->assertSame('down', ScalingDecision::decide($this->report([
            'groupPartitions' => 2, 'groupLag' => 0,
        ]))['scale']);
    }

    public function testCheckpointLockHoldsBothScaleDirections(): void
    {
        foreach ([0, 90000] as $lag) {
            $decision = ScalingDecision::decide($this->report([
                'checkpointLocked' => true, 'ownLag' => $lag, 'groupLag' => $lag,
            ]));
            $this->assertNull($decision['scale']);
            $this->assertNull($decision['batch']);
            $this->assertStringContainsString('checkpoint', $decision['reason']);
        }
        $this->assertSame('down', ScalingDecision::decide($this->report())['scale']);
    }

    public function testRemovedReplicaClaim(): void
    {
        $this->assertSame('data-ms-m585-pipeline-1', ScalingDecision::removedReplicaClaim('ms-m585-pipeline', 2, 1));
        $this->assertSame('data-ms-m1-pipeline-3', ScalingDecision::removedReplicaClaim('ms-m1-pipeline', 4, 3));
        // pod-0 always keeps its data, scale-ups and jumps by more than one replica delete nothing
        $this->assertNull(ScalingDecision::removedReplicaClaim('ms-m1-pipeline', 1, 0));
        $this->assertNull(ScalingDecision::removedReplicaClaim('ms-m1-pipeline', 1, 2));
        $this->assertNull(ScalingDecision::removedReplicaClaim('ms-m1-pipeline', 3, 1));
        $this->assertNull(ScalingDecision::removedReplicaClaim('ms-m1-pipeline', 2, 2));
    }
}

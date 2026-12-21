<?php

use PHPUnit\Framework\TestCase;
require_once __DIR__.'/../decision.php';

final class RetirementObservationTest extends TestCase
{
    private function fixture(): array
    {
        $sts = [
            'metadata' => ['name' => 'streams-m42-pipeline', 'uid' => 'sts-uid', 'generation' => 7, 'resourceVersion' => '90'],
            'spec' => ['replicas' => 3, 'volumeClaimTemplates' => [['metadata' => ['name' => 'data']]]],
        ];
        $pods = $claims = [];
        for ($i = 0; $i < 3; ++$i) {
            $name = 'streams-m42-pipeline-'.$i;
            $pods[] = [
                'metadata' => ['name' => $name, 'uid' => 'pod-'.$i,
                    'ownerReferences' => [['kind' => 'StatefulSet', 'uid' => 'sts-uid', 'controller' => true]]],
                'spec' => ['volumes' => [['name' => 'data', 'persistentVolumeClaim' => ['claimName' => 'data-'.$name]]]],
            ];
            $claims[] = [
                'metadata' => ['name' => 'data-'.$name, 'uid' => 'pvc-'.$i],
                'spec' => ['volumeName' => 'pv-'.$i],
                'status' => ['phase' => 'Bound'],
            ];
        }
        return [$sts, $pods, $claims];
    }

    public function testOneStepObservationRecordsEveryIdentity(): void
    {
        [$sts, $pods, $claims] = $this->fixture();
        $record = ScalingDecision::retirementObservation($sts, 2, $pods, $claims);
        $this->assertNotNull($record);
        $this->assertSame('observation-only', $record['purpose']);
        $this->assertSame(3, $record['from']);
        $this->assertSame(2, $record['to']);
        $this->assertSame('sts-uid', $record['statefulSetUid']);
        $this->assertSame(7, $record['generationBefore']);
        $this->assertSame(['pvc-0', 'pvc-1', 'pvc-2'], array_column($record['replicas'], 'claimUid'));
        $this->assertSame(['pod-0', 'pod-1', 'pod-2'], array_column($record['replicas'], 'podUid'));
    }

    public function testIncompleteOrDifferentIdentityRefusesObservation(): void
    {
        [$sts, $pods, $claims] = $this->fixture();
        $this->assertNull(ScalingDecision::retirementObservation($sts, 1, $pods, $claims));
        $this->assertNull(ScalingDecision::retirementObservation($sts, 2, $pods, array_slice($claims, 0, 2)));
        $wrong = $pods;
        $wrong[2]['metadata']['ownerReferences'][0]['uid'] = 'different-sts';
        $this->assertNull(ScalingDecision::retirementObservation($sts, 2, $wrong, $claims));
        $wrong = $pods;
        $wrong[1]['spec']['volumes'][0]['persistentVolumeClaim']['claimName'] = 'other';
        $this->assertNull(ScalingDecision::retirementObservation($sts, 2, $wrong, $claims));
        $wrong = $claims;
        $wrong[2]['metadata']['deletionTimestamp'] = 'now';
        $this->assertNull(ScalingDecision::retirementObservation($sts, 2, $pods, $wrong));
        $sts['spec']['persistentVolumeClaimRetentionPolicy']['whenScaled'] = 'Delete';
        $this->assertNull(ScalingDecision::retirementObservation($sts, 2, $pods, $claims));
    }
}

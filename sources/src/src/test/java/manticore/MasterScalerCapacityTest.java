package manticore;

import kong.unirest.HttpRequestWithBody;
import kong.unirest.HttpResponse;
import kong.unirest.MultipartBody;
import kong.unirest.Unirest;
import manticore.Kafka.Admin;
import manticore.Kafka.GroupState;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.*;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import java.nio.charset.StandardCharsets;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Same scaling scenario as the Go review, using the Java worker on master. */
class MasterScalerCapacityTest {
    @Test
    @EnabledIfEnvironmentVariable(named = "STREAMS_MASTER_REVIEW", matches = "1")
    @SuppressWarnings("unchecked")
    void doesNotScaleBeyondPartitions() throws Exception {
        AdminClient api = mock(AdminClient.class);
        String group = "review-group";
        String topic = "review-input";
        ConsumerGroupDescription description = mock(ConsumerGroupDescription.class);
        when(description.members()).thenReturn(List.of(mock(MemberDescription.class),
                mock(MemberDescription.class), mock(MemberDescription.class)));
        when(description.state()).thenReturn(ConsumerGroupState.STABLE);
        DescribeConsumerGroupsResult groups = mock(DescribeConsumerGroupsResult.class);
        when(groups.describedGroups()).thenReturn(Map.of(group, KafkaFuture.completedFuture(description)));
        when(api.describeConsumerGroups(List.of(group))).thenReturn(groups);

        TopicPartition p0 = new TopicPartition(topic, 0);
        TopicPartition p1 = new TopicPartition(topic, 1);
        ListConsumerGroupOffsetsResult offsets = mock(ListConsumerGroupOffsetsResult.class);
        when(offsets.partitionsToOffsetAndMetadata()).thenReturn(KafkaFuture.completedFuture(Map.of(
                p0, new OffsetAndMetadata(0), p1, new OffsetAndMetadata(0))));
        when(api.listConsumerGroupOffsets(group)).thenReturn(offsets);
        TopicDescription topicDescription = new TopicDescription(topic, false, List.of(
                new TopicPartitionInfo(0, null, List.of(), List.of()),
                new TopicPartitionInfo(1, null, List.of(), List.of())));
        DescribeTopicsResult topics = mock(DescribeTopicsResult.class);
        when(topics.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of(topic, topicDescription)));
        when(api.describeTopics(anyCollection())).thenReturn(topics);
        ListOffsetsResult endOffsets = mock(ListOffsetsResult.class);
        when(endOffsets.all()).thenReturn(KafkaFuture.completedFuture(Map.of(
                p0, new ListOffsetsResult.ListOffsetsResultInfo(20, -1, Optional.empty()),
                p1, new ListOffsetsResult.ListOffsetsResultInfo(0, -1, Optional.empty()))));
        when(api.listOffsets(anyMap())).thenReturn(endOffsets);

        // Exercise the real legacy snapshot code. With two input partitions
        // and three stable member registrations at least one is a standby.
        GroupState state = new Admin(api).describeGroup(group, List.of(topic), 1000);
        assertEquals(20L, state.lag, "TEST SETUP: group lag");
        assertEquals(3, state.members, "TEST SETUP: group members");
        assertTrue(state.stable, "TEST SETUP: group stable");
        assertEquals(2, state.partitions, "TEST SETUP: input partition count");

        WorkerConfig config = mock(WorkerConfig.class);
        when(config.getProcessedMeasureTime()).thenReturn(60000L);
        when(config.getScalerHost()).thenReturn("review-scaler:80");
        when(config.getProcessLabel()).thenReturn("review");
        ScalingMetrics metrics = new ScalingMetrics(config);
        metrics.setLag(20L);
        metrics.setGroupState(state);
        metrics.setMinThreadsCount(1);
        metrics.setMaxThreadsCount(10);
        metrics.setBatchSize(1);
        metrics.setMaxBatchSize(1);
        metrics.setLastQueryProcessingTime(0f);
        Map<String, Object> form;
        try (MockedStatic<Profiler> profiler = mockStatic(Profiler.class);
             MockedStatic<Unirest> http = mockStatic(Unirest.class)) {
            profiler.when(Profiler::getInstance).thenReturn(mock(Profiler.class));
            HttpRequestWithBody req = mock(HttpRequestWithBody.class);
            MultipartBody body = mock(MultipartBody.class);
            HttpResponse<String> reply = mock(HttpResponse.class);
            http.when(() -> Unirest.post("http://review-scaler:80/")).thenReturn(req);
            when(req.header("accept", "application/json")).thenReturn(req);
            ArgumentCaptor<Map<String, Object>> fields = ArgumentCaptor.forClass(Map.class);
            when(req.fields(fields.capture())).thenReturn(body);
            when(body.asString()).thenReturn(reply);
            when(reply.getBody()).thenReturn("{\"batchSize\":1}");
            assertEquals(1, metrics.sendMetrics(), "TEST SETUP: legacy report");
            form = fields.getValue();
        }
        assertEquals(20L, form.get("groupLag"), "TEST SETUP: lag report");
        assertEquals(3, form.get("groupMembers"), "TEST SETUP: members report");
        assertEquals(1, form.get("groupStable"), "TEST SETUP: stable report");
        assertEquals(2, form.get("groupPartitions"), "TEST SETUP: input partition count report");

        // Same Kubernetes and throughput inputs as the Go review. Legacy
        // readiness only checks KafkaHandler.jar, not partition assignment.
        String php = "require '../../docker/scaler/decision.php';"
                + "$in=json_decode(stream_get_contents(STDIN),true,512,JSON_THROW_ON_ERROR);"
                + "$in['ownLag']=$in['lag'];$in['groupStable']=(int)$in['groupStable']===1;"
                + "$in['docsPerSecond']=1;$in['threads']=3;$in['readyReplicas']=3;"
                + "$in['rolloutInProgress']=false;$in['maxQueryProcessingTime']=10;"
                + "echo json_encode(ScalingDecision::decide($in),JSON_THROW_ON_ERROR);";
        Process proc = new ProcessBuilder("php", "-r", php).redirectErrorStream(true).start();
        try (var stdin = proc.getOutputStream()) {
            stdin.write(new JSONObject(form).toString().getBytes(StandardCharsets.UTF_8));
        }
        String raw = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, proc.waitFor(), "TEST SETUP: PHP decision: " + raw);
        JSONObject result = new JSONObject(raw);
        assertNotEquals("up", result.optString("scale"), "REGRESSION: Java master also asks for a fourth worker with only two input partitions; form=" + form + " decision=" + raw);
    }
}

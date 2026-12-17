package manticore.Kafka;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.KafkaFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class AdminTest {

    @Mock
    private AdminClient mockAdminClient;

    private Admin admin;

    @BeforeEach
    void setUp() {
        admin = new Admin(mockAdminClient); // Use the testing constructor
    }

    @Test
    void testIsTopicExists_TopicExists() throws Exception {
        ListTopicsResult mockListTopicsResult = mock(ListTopicsResult.class);
        when(mockAdminClient.listTopics()).thenReturn(mockListTopicsResult);

        KafkaFuture<Set<String>> kafkaFuture = mock(KafkaFuture.class);
        Set<String> topics = new HashSet<>(Collections.singletonList("existing-topic"));
        when(kafkaFuture.get()).thenReturn(topics);
        when(mockListTopicsResult.names()).thenReturn(kafkaFuture);

        Boolean result = admin.isTopicExists("existing-topic");
        assertTrue(result, "The topic should exist");
    }

    @Test
    void testIsTopicExists_TopicDoesNotExist() throws Exception {
        ListTopicsResult mockListTopicsResult = mock(ListTopicsResult.class);
        when(mockAdminClient.listTopics()).thenReturn(mockListTopicsResult);

        KafkaFuture<Set<String>> kafkaFuture = mock(KafkaFuture.class);
        Set<String> topics = new HashSet<>();
        when(kafkaFuture.get()).thenReturn(topics);
        when(mockListTopicsResult.names()).thenReturn(kafkaFuture);

        Boolean result = admin.isTopicExists("non-existent-topic");
        assertFalse(result, "The topic should not exist");
    }

    @Test
    void testIsTopicExists_ThrowsExceptionOnFailure() {
        ListTopicsResult mockListTopicsResult = mock(ListTopicsResult.class);
        when(mockAdminClient.listTopics()).thenReturn(mockListTopicsResult);

        when(mockListTopicsResult.names()).thenThrow(new RuntimeException("Kafka error"));

        Exception exception = assertThrows(Exception.class, () -> admin.isTopicExists("any-topic"));
        assertEquals("[KafkaAdmin] Failed to check existence of topic any-topic: Kafka error", exception.getMessage());
    }

    @Test
    void testCreateTopic_NewTopicCreated() throws Exception {
        Admin spyAdmin = spy(admin);
        doReturn(false).when(spyAdmin).isTopicExists("new-topic");

        ArgumentCaptor<List<NewTopic>> captor = ArgumentCaptor.forClass(List.class);
        spyAdmin.createTopic("new-topic");

        verify(mockAdminClient).createTopics(captor.capture());

        List<NewTopic> createdTopics = captor.getValue();
        assertEquals(1, createdTopics.size(), "Exactly one topic should be created");
        assertEquals("new-topic", createdTopics.get(0).name(), "The new topic should have the correct name");
        assertEquals(4, createdTopics.get(0).numPartitions(), "The new topic should have 4 partitions");
        assertEquals(1, createdTopics.get(0).replicationFactor(), "The new topic should have a replication factor of 1");
    }

    private static final String GROUP = "pipeline-group";

    private static TopicDescription topic(String name, int partitions) {
        TopicPartitionInfo[] infos = new TopicPartitionInfo[partitions];
        for (int i = 0; i < partitions; i++) {
            infos[i] = new TopicPartitionInfo(i, null, Collections.emptyList(), Collections.emptyList());
        }
        return new TopicDescription(name, false, Arrays.asList(infos));
    }

    /**
     * Stubs the admin client: two topics (a: 3 partitions, b: 1 partition), the given committed
     * offsets, end offset 1000 on every partition and a group in the given state.
     */
    @SuppressWarnings("unchecked")
    private void stubGroup(Map<TopicPartition, OffsetAndMetadata> committed, int members, ConsumerGroupState state) {
        ConsumerGroupDescription description = mock(ConsumerGroupDescription.class);
        MemberDescription[] memberList = new MemberDescription[members];
        for (int i = 0; i < members; i++) {
            memberList[i] = mock(MemberDescription.class);
        }
        when(description.members()).thenReturn(Arrays.asList(memberList));
        when(description.state()).thenReturn(state);
        DescribeConsumerGroupsResult groups = mock(DescribeConsumerGroupsResult.class);
        when(groups.describedGroups()).thenReturn(Collections.singletonMap(GROUP, KafkaFuture.completedFuture(description)));
        when(mockAdminClient.describeConsumerGroups(Collections.singletonList(GROUP))).thenReturn(groups);

        ListConsumerGroupOffsetsResult offsets = mock(ListConsumerGroupOffsetsResult.class);
        when(offsets.partitionsToOffsetAndMetadata()).thenReturn(KafkaFuture.completedFuture(committed));
        when(mockAdminClient.listConsumerGroupOffsets(GROUP)).thenReturn(offsets);

        Map<String, TopicDescription> topics = new HashMap<>();
        topics.put("a", topic("a", 3));
        topics.put("b", topic("b", 1));
        DescribeTopicsResult describeTopics = mock(DescribeTopicsResult.class);
        when(describeTopics.allTopicNames()).thenReturn(KafkaFuture.completedFuture(topics));
        when(mockAdminClient.describeTopics(anyCollection())).thenReturn(describeTopics);

        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends = new HashMap<>();
        for (TopicPartition tp : Arrays.asList(new TopicPartition("a", 0), new TopicPartition("a", 1),
                new TopicPartition("a", 2), new TopicPartition("b", 0))) {
            ends.put(tp, new ListOffsetsResult.ListOffsetsResultInfo(1000, -1, Optional.empty()));
        }
        ListOffsetsResult listOffsets = mock(ListOffsetsResult.class);
        when(listOffsets.all()).thenReturn(KafkaFuture.completedFuture(ends));
        when(mockAdminClient.listOffsets(anyMap())).thenReturn(listOffsets);
    }

    @Test
    void testDescribeGroup_SumsLagOfAllPartitionsNotJustOneWorker() throws Exception {
        // Uneven lag: a-0 is far behind, the other partitions are almost drained.
        Map<TopicPartition, OffsetAndMetadata> committed = new HashMap<>();
        committed.put(new TopicPartition("a", 0), new OffsetAndMetadata(100));
        committed.put(new TopicPartition("a", 1), new OffsetAndMetadata(990));
        committed.put(new TopicPartition("a", 2), new OffsetAndMetadata(1000));
        committed.put(new TopicPartition("b", 0), new OffsetAndMetadata(995));
        stubGroup(committed, 3, ConsumerGroupState.STABLE);

        GroupState state = admin.describeGroup(GROUP, Arrays.asList("a", "b"), 1000);

        assertEquals(900 + 10 + 0 + 5, state.lag, "Group lag is the sum over every partition of every input topic");
        assertEquals(3, state.members);
        assertEquals(4, state.partitions);
        assertTrue(state.stable);
    }

    @Test
    void testDescribeGroup_SkipsPartitionsWithoutCommittedOffset() throws Exception {
        Map<TopicPartition, OffsetAndMetadata> committed = new HashMap<>();
        committed.put(new TopicPartition("a", 0), new OffsetAndMetadata(400));
        stubGroup(committed, 1, ConsumerGroupState.STABLE);

        GroupState state = admin.describeGroup(GROUP, Arrays.asList("a", "b"), 1000);

        assertEquals(600, state.lag);
    }

    @Test
    void testDescribeGroup_RebalancingGroupIsNotStable() throws Exception {
        stubGroup(new HashMap<>(), 2, ConsumerGroupState.PREPARING_REBALANCE);

        GroupState state = admin.describeGroup(GROUP, Collections.singletonList("a"), 1000);

        assertFalse(state.stable, "A rebalancing group must not be reported as stable");
        assertEquals(2, state.members);
    }

    @Test
    @SuppressWarnings("unchecked")
    void testDescribeGroup_TimeoutIsPropagated() throws Exception {
        KafkaFuture<ConsumerGroupDescription> slow = mock(KafkaFuture.class);
        when(slow.get(anyLong(), any())).thenThrow(new TimeoutException("broker is slow"));
        DescribeConsumerGroupsResult groups = mock(DescribeConsumerGroupsResult.class);
        when(groups.describedGroups()).thenReturn(Collections.singletonMap(GROUP, slow));
        when(mockAdminClient.describeConsumerGroups(Collections.singletonList(GROUP))).thenReturn(groups);

        assertThrows(TimeoutException.class, () -> admin.describeGroup(GROUP, Collections.singletonList("a"), 10));
    }
}

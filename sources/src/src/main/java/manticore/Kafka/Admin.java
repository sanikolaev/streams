package manticore.Kafka;

import java.util.*;

import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;

import ch.qos.logback.classic.Logger;
import manticore.Worker;

public class Admin {
    private final AdminClient admin;

    public Admin(AdminClient adminClient) {
        this.admin = adminClient;
    }

    public Admin(String host) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, host);
        props.put("connections.max.idle.ms", 5000);
        props.put("request.timeout.ms", 120000);
        props.put("retries", 5);

        admin = AdminClient.create(props);
    }

    protected Boolean isTopicExists(String topic) throws Exception {
        ListTopicsResult listTopics = admin.listTopics();
        try {
            Set<String> names = listTopics.names().get();
            return names.contains(topic);
        } catch (Exception e1) {
            throw new Exception("[KafkaAdmin] Failed to check existence of topic " + topic + ": " + e1.getMessage());
        }
    }

    public void createTopic(String topic) throws Exception {
        if (!this.isTopicExists(topic)) {
            Logger logger = Worker.getLogger();
            logger.info("[KafkaAdmin] Creating topic: {}", topic);

            List<NewTopic> topicList = new ArrayList<>();
            Map<String, String> configs = new HashMap<>();
            int partitions = 4;
            short replication = 1;
            NewTopic newTopic = new NewTopic(topic, partitions, replication).configs(configs);
            topicList.add(newTopic);
            admin.createTopics(topicList);
        }
    }

    /**
     * Lag of the whole consumer group over all partitions of the given topics, plus the group's
     * membership. Partitions without a committed offset are not counted.
     */
    public GroupState describeGroup(String group, Collection<String> topics, long timeoutMs) throws Exception {
        ConsumerGroupDescription description = admin.describeConsumerGroups(Collections.singletonList(group))
                .describedGroups().get(group).get(timeoutMs, TimeUnit.MILLISECONDS);
        Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(group)
                .partitionsToOffsetAndMetadata().get(timeoutMs, TimeUnit.MILLISECONDS);
        Map<String, TopicDescription> topicDescriptions = admin.describeTopics(topics)
                .allTopicNames().get(timeoutMs, TimeUnit.MILLISECONDS);

        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        for (TopicDescription topic : topicDescriptions.values()) {
            for (TopicPartitionInfo partition : topic.partitions()) {
                request.put(new TopicPartition(topic.name(), partition.partition()), OffsetSpec.latest());
            }
        }
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets = admin.listOffsets(request)
                .all().get(timeoutMs, TimeUnit.MILLISECONDS);

        long lag = 0;
        for (Map.Entry<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> end : endOffsets.entrySet()) {
            OffsetAndMetadata offset = committed.get(end.getKey());
            if (offset != null) {
                lag += Math.max(0, end.getValue().offset() - offset.offset());
            }
        }

        return new GroupState(lag, description.members().size(), description.state() == ConsumerGroupState.STABLE, request.size());
    }
}

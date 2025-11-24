package com.mq.demo;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;

import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

public class CustomPartitioner implements Partitioner {

    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                         Object value, byte[] valueBytes, Cluster cluster) {

        if (KafkaConfig.TOPIC_NAME.equals(topic) && key instanceof String stringKey) {
            int userId = Integer.parseInt(stringKey);
            int partition = userId % cluster.partitionsForTopic(topic).size();
            IO.println("Chose partition " + partition + " for key " + key);
            return partition;
        }

        // fallback
        return ThreadLocalRandom.current().nextInt(cluster.partitionsForTopic(topic).size());
    }

    @Override
    public void close() {
    }

    @Override
    public void configure(Map<String, ?> configs) {
    }
}
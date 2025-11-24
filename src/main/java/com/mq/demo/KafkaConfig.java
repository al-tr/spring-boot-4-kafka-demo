package com.mq.demo;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@Configuration
public class KafkaConfig {

    public static final String TOPIC_NAME = "my-topic";

    private static final String KAFKA_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final int PARTITIONS = 2;
    private static final short REPLICATION_FACTOR = 1;

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    @Bean
    public ConsumerFactory<String, String> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "my-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        // default `Assignor`s don't consider `client.rack`, but the other kafka parts use this value,
        // so they decided to allow it in consumer config in case someone wants to use it for partition rebalancing
        String rack = Optional.ofNullable(System.getenv().get("RACK")).orElse("default-rack");
        IO.println("RACK = " + rack);
        props.put(ConsumerConfig.CLIENT_RACK_CONFIG, rack);
        // props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, "org.apache.kafka.clients.consumer.CooperativeStickyAssignor");

        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false); // we manage it on our own

        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 10000);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 3);

        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());

        // important, manual ack for listeners
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        // if set to false, all listeners only process 1 message a time
        factory.setBatchListener(true);

        return factory;
    }

    // creates topic on startup so we have no need to do it ourselves
    @Bean
    public NewTopic createTopic() {
        return new NewTopic(TOPIC_NAME, PARTITIONS, REPLICATION_FACTOR);
    }

    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_BOOTSTRAP_SERVERS);
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        configProps.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, "com.mq.demo.CustomPartitioner");

        // all replicas must send ack before the produces considers the message to be written
        configProps.put(ProducerConfig.ACKS_CONFIG, "all");

        // extra stuff for "acks"="all"
        configProps.put(ProducerConfig.RETRIES_CONFIG, 3);
        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        configProps.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5); // max requests per ack

        return new DefaultKafkaProducerFactory<>(configProps);
    }

}

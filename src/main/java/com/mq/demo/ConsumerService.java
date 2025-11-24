package com.mq.demo;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class ConsumerService {

// for single message processing
//    @KafkaListener(topics = "my-topic", groupId = "my-group", containerFactory = "kafkaListenerContainerFactory")
//    public void listenOne(ConsumerRecord<String, String> record, Acknowledgment ack) {
//        processSingleMessage(record);
//        ack.acknowledge();
//    }

    @KafkaListener(
            topics = "my-topic",
            // groupId = "my-group", - already a part of kafkaListenerContainerFactory
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void listen(List<ConsumerRecord<String, String>> records, Acknowledgment ack) throws InterruptedException {
        System.out.println("Received " + records.size() + " records");

        // processing emulation
        IO.println("Processing: " + records);
        Thread.sleep(1000);

        // updating offset by acking
        ack.acknowledge();
    }

    private void processSingleMessage(ConsumerRecord<String, String> record) {
        // business logic
        System.out.println("Processed: " + record.value());
    }
}
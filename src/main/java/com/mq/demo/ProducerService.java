package com.mq.demo;


import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Random;

@Service
public class ProducerService {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private Random random;

    @Autowired
    public ProducerService(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.random = new Random();
    }

    public void sendMessage(String message) {
        kafkaTemplate.send("my-topic", String.valueOf(random.nextInt(1000000)), message);
        IO.println("Sent: " + message);
    }
}
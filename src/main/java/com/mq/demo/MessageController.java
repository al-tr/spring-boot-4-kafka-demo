package com.mq.demo;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/messages")
public class MessageController {

    private final ProducerService producerService;

    public MessageController(ProducerService producerService,
                             ConsumerService consumerService) {
        this.producerService = producerService;
    }

    @PostMapping
    public ResponseEntity<Void> sendMessage(@RequestBody String message) {
        producerService.sendMessage(message);
        return ResponseEntity.ok().build();
    }

}
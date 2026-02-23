package com.ibm.kafka.consumer.controller;

import com.ibm.kafka.consumer.service.KafkaConsumerService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/kafka")
public class KafkaConsumerController {

    @Autowired
    private KafkaConsumerService consumerService;

    /**
     * Get all consumed messages
     * @return List of consumed messages
     */
    @GetMapping("/messages")
    public ResponseEntity<Map<String, Object>> getMessages() {
        List<String> messages = consumerService.getConsumedMessages();
        
        Map<String, Object> response = new HashMap<>();
        response.put("status", "success");
        response.put("count", messages.size());
        response.put("messages", messages);
        
        return ResponseEntity.ok(response);
    }

    /**
     * Get the count of consumed messages
     * @return Message count
     */
    @GetMapping("/messages/count")
    public ResponseEntity<Map<String, Object>> getMessageCount() {
        int count = consumerService.getMessageCount();
        
        Map<String, Object> response = new HashMap<>();
        response.put("status", "success");
        response.put("count", count);
        
        return ResponseEntity.ok(response);
    }

    /**
     * Clear all consumed messages
     * @return Response with status
     */
    @DeleteMapping("/messages")
    public ResponseEntity<Map<String, String>> clearMessages() {
        consumerService.clearMessages();
        
        Map<String, String> response = new HashMap<>();
        response.put("status", "success");
        response.put("message", "All consumed messages cleared");
        
        return ResponseEntity.ok(response);
    }

    /**
     * Health check endpoint
     * @return Health status
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        Map<String, String> response = new HashMap<>();
        response.put("status", "UP");
        response.put("service", "Kafka Consumer");
        return ResponseEntity.ok(response);
    }
}
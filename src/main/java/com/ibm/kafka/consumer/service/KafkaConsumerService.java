package com.ibm.kafka.consumer.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

@Service
public class KafkaConsumerService {

    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumerService.class);
    
    // Store consumed messages in memory (for demo purposes)
    private final List<String> consumedMessages = new ArrayList<>();

    /**
     * Listen to messages from the Kafka topic
     * @param message The message received from Kafka
     */
    @KafkaListener(topics = "${kafka.topic.name}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(String message) {
        logger.info("Received message from Kafka topic: {}", message);
        
        // Store the message
        consumedMessages.add(message);
        
        // Process the message (add your business logic here)
        processMessage(message);
    }

    /**
     * Process the consumed message
     * @param message The message to process
     */
    private void processMessage(String message) {
        // Add your message processing logic here
        logger.debug("Processing message: {}", message);
        
        // Example: Parse JSON, validate, store in database, etc.
        // For now, we just log it
    }

    /**
     * Get all consumed messages (for demo/testing purposes)
     * @return List of consumed messages
     */
    public List<String> getConsumedMessages() {
        return new ArrayList<>(consumedMessages);
    }

    /**
     * Get the count of consumed messages
     * @return Number of messages consumed
     */
    public int getMessageCount() {
        return consumedMessages.size();
    }

    /**
     * Clear all consumed messages
     */
    public void clearMessages() {
        consumedMessages.clear();
        logger.info("Cleared all consumed messages");
    }
}
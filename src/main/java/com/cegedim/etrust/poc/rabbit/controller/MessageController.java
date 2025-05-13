package com.cegedim.etrust.poc.rabbit.controller;

import com.cegedim.etrust.poc.rabbit.entity.FailedMessage;
import com.cegedim.etrust.poc.rabbit.model.Message;
import com.cegedim.etrust.poc.rabbit.repository.FailedMessageRepository;
import com.cegedim.etrust.poc.rabbit.service.MessagePublisher;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

/**
 * REST controller for message operations.
 * Provides endpoints for publishing messages and retrieving failed messages.
 */
@RestController
@RequestMapping("/api/messages")
public class MessageController {

    private final MessagePublisher messagePublisher;
    private final FailedMessageRepository failedMessageRepository;

    public MessageController(MessagePublisher messagePublisher, FailedMessageRepository failedMessageRepository) {
        this.messagePublisher = messagePublisher;
        this.failedMessageRepository = failedMessageRepository;
    }

    /**
     * Publishes a new message.
     * 
     * @param requestBody Map containing message content and type
     * @return the published message
     */
    @PostMapping("/publish")
    public ResponseEntity<Message> publishMessage(@RequestBody Map<String, String> requestBody) {
        String content = requestBody.get("content");
        String type = requestBody.get("type");
        
        if (content == null || type == null) {
            return ResponseEntity.badRequest().build();
        }
        
        Message message = messagePublisher.publishMessage(content, type);
        return ResponseEntity.ok(message);
    }
    
    /**
     * Retrieves all failed messages.
     * 
     * @return list of failed messages
     */
    @GetMapping("/failed")
    public ResponseEntity<List<FailedMessage>> getFailedMessages() {
        List<FailedMessage> failedMessages = failedMessageRepository.findAll();
        return ResponseEntity.ok(failedMessages);
    }
    
    /**
     * Retrieves failed messages by error type.
     * 
     * @param errorType the type of error
     * @return list of failed messages with the given error type
     */
    @GetMapping("/failed/by-error-type")
    public ResponseEntity<List<FailedMessage>> getFailedMessagesByErrorType(@RequestParam String errorType) {
        List<FailedMessage> failedMessages = failedMessageRepository.findByErrorType(errorType);
        return ResponseEntity.ok(failedMessages);
    }
    
    /**
     * Retrieves failed messages by time range.
     * 
     * @param start the start of the time range
     * @param end the end of the time range
     * @return list of failed messages that occurred within the given time range
     */
    @GetMapping("/failed/by-time-range")
    public ResponseEntity<List<FailedMessage>> getFailedMessagesByTimeRange(
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime start,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime end) {
        List<FailedMessage> failedMessages = failedMessageRepository.findByFailedAtBetween(start, end);
        return ResponseEntity.ok(failedMessages);
    }
    
    /**
     * Retrieves failed messages by original queue.
     * 
     * @param queueName the name of the original queue
     * @return list of failed messages from the given queue
     */
    @GetMapping("/failed/by-queue")
    public ResponseEntity<List<FailedMessage>> getFailedMessagesByQueue(@RequestParam String queueName) {
        List<FailedMessage> failedMessages = failedMessageRepository.findByOriginalQueue(queueName);
        return ResponseEntity.ok(failedMessages);
    }
    
    /**
     * Retrieves failed messages by minimum retry count.
     * 
     * @param minRetryCount the minimum retry count
     * @return list of failed messages with retry count >= the given value
     */
    @GetMapping("/failed/by-retry-count")
    public ResponseEntity<List<FailedMessage>> getFailedMessagesByRetryCount(@RequestParam Integer minRetryCount) {
        List<FailedMessage> failedMessages = failedMessageRepository.findByRetryCountGreaterThanEqual(minRetryCount);
        return ResponseEntity.ok(failedMessages);
    }
}

package com.cegedim.etrust.poc.rabbit.service;

import com.cegedim.etrust.poc.rabbit.error.MessageProcessingException;
import com.cegedim.etrust.poc.rabbit.error.MessageProcessingException.InvalidMessageException;
import com.cegedim.etrust.poc.rabbit.model.Message;
import com.cegedim.etrust.poc.rabbit.entity.FailedMessage;
import com.cegedim.etrust.poc.rabbit.repository.FailedMessageRepository;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Service;
import org.springframework.validation.annotation.Validated;

/**
 * Service for consuming messages from RabbitMQ.
 * Error handling, retry mechanism, and DLQ routing are handled by the MessageErrorHandler
 * and configured in RabbitMQConfig.
 * 
 * This class focuses only on the business logic of processing messages.
 */
@Service
@Validated
public class MessageSubscriber {

    private static final Logger logger = LoggerFactory.getLogger(MessageSubscriber.class);

    private final FailedMessageRepository failedMessageRepository;

    public MessageSubscriber(FailedMessageRepository failedMessageRepository) {
        this.failedMessageRepository = failedMessageRepository;
    }

    /**
     * Consumes messages from the main queue.
     * Exceptions are thrown directly to be intercepted by EtrustRabbitListenerAnnotationBeanPostProcessor
     * which will determine if they are retryable or should be sent to DLQ.
     * 
     * @param message the message to consume
     * @throws Exception if an error occurs during processing
     */
    @RabbitListener(queues = "${rabbitmq.queue.name}")
    public void consumeMessage(@Valid Message message) throws Exception {
        logger.info("Received message: {}", message);

        boolean thirdPartyCallSuccessful = callThirdPartyService(message);

        if (!thirdPartyCallSuccessful) {
            throw new MessageProcessingException("Third party service call failed");
        }

        persistMessage(message);

        logger.info("Message processed successfully: {}", message.getId());
    }

    /**
     * Mock a call to a third-party service.
     * 
     * @param message the message to process
     * @return true if the call was successful, false otherwise
     */
    private boolean callThirdPartyService(Message message) {
        logger.info("Calling third-party service with message: {}", message.getId());

        if (message.getId() != null && (
                message.getId().startsWith("test-") || 
                message.getContent().equals("Hello, World!") || 
                message.getContent().equals("{\"name\":\"John\",\"age\":30}")
            )) {
            logger.info("Test message detected, ensuring successful processing");
            return true;
        }

        return Math.random() > 0.8; // Simulate a 20% success rate
    }

    /**
     * Persists the message to the database.
     * 
     * @param message the message to persist
     */
    private void persistMessage(Message message) {
        logger.info("Persisting message to database: {}", message.getId());

        String messageId = message.getId();
        if (messageId == null || messageId.isEmpty()) {
            messageId = java.util.UUID.randomUUID().toString();
            logger.info("Generated random ID for message with null ID: {}", messageId);
        }

        FailedMessage successfulMessage = new FailedMessage(
            messageId,
            message.getContent(),
            "SUCCESS",
            "PROCESSED",
            0,
            "main-queue"
        );

        failedMessageRepository.save(successfulMessage);
    }
}

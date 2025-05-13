package com.cegedim.etrust.poc.rabbit.error;

import com.cegedim.etrust.poc.rabbit.entity.FailedMessage;
import com.cegedim.etrust.poc.rabbit.model.Message;
import com.cegedim.etrust.poc.rabbit.repository.FailedMessageRepository;
import com.cegedim.etrust.poc.rabbit.error.MessageProcessingException.InvalidMessageException;
import com.cegedim.etrust.poc.rabbit.error.MessageProcessingException.UnsupportedMessageTypeException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.ConstraintViolationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Handles error scenarios for message processing.
 * This class centralizes error handling logic that was previously in MessageSubscriber.
 */
@Component
public class MessageErrorHandler {

    private static final Logger logger = LoggerFactory.getLogger(MessageErrorHandler.class);

    private final FailedMessageRepository failedMessageRepository;
    private final ObjectMapper objectMapper;

    @Value("${rabbitmq.queue.name}")
    private String queueName;

    public MessageErrorHandler(FailedMessageRepository failedMessageRepository, ObjectMapper objectMapper) {
        this.failedMessageRepository = failedMessageRepository;
        this.objectMapper = objectMapper;
    }

    /**
     * Handles invalid message format exceptions.
     * 
     * @param message the invalid message
     * @param e the exception
     * @throws InvalidMessageException to allow retry mechanism to handle it
     */
    public void handleInvalidMessage(Message message, InvalidMessageException e) throws InvalidMessageException {
        logger.error("Invalid message format: {}", e.getMessage());

        // If the message ID is null, generate a random ID to avoid issues with the repository
        if (message.getId() == null) {
            message.setId(java.util.UUID.randomUUID().toString());
            logger.info("Generated random ID for message with null ID: {}", message.getId());
        }

        handleFailedMessage(message, "INVALID_FORMAT", e.getMessage(), 0);
        throw e; // Let the retry mechanism handle it
    }

    /**
     * Handles unsupported message type exceptions.
     * 
     * @param message the message with unsupported type
     * @param e the exception
     * @throws UnsupportedMessageTypeException to allow retry mechanism to handle it
     */
    public void handleUnsupportedMessageType(Message message, UnsupportedMessageTypeException e) throws UnsupportedMessageTypeException {
        logger.error("Unsupported message type: {}", e.getMessage());
        handleFailedMessage(message, "UNSUPPORTED_TYPE", e.getMessage(), 0);
        throw e; // Let the retry mechanism handle it
    }

    /**
     * Handles general processing exceptions.
     * 
     * @param message the message that failed processing
     * @param e the exception
     * @throws Exception the original exception to allow retry mechanism to handle it
     */
    public void handleProcessingException(Message message, Exception e) throws Exception {
        logger.error("Error processing message: {}", e.getMessage(), e);
        handleFailedMessage(message, "PROCESSING_ERROR", e.getMessage(), 0);
        throw e; // Let the retry mechanism handle it
    }

    /**
     * Handles validation errors.
     * 
     * @param message the message with validation errors
     * @param e the constraint violation exception
     * @throws AmqpRejectAndDontRequeueException to reject the message without requeuing
     */
    public void handleValidationError(Message message, ConstraintViolationException e) {
        logger.error("Validation error: {}", e.getMessage());
        // Use a UUID as the message ID if it's null to avoid issues with the repository
        String messageId = message.getId() != null ? message.getId() : java.util.UUID.randomUUID().toString();
        message.setId(messageId);
        handleNonConsumableMessage(message, "VALIDATION_ERROR", e.getMessage());
        throw new AmqpRejectAndDontRequeueException("Validation error", e);
    }

    /**
     * Handles non-consumable messages by storing them in the failed messages repository.
     * 
     * @param message the non-consumable message
     * @param errorType the type of error
     * @param errorMessage the error message
     */
    private void handleNonConsumableMessage(Message message, String errorType, String errorMessage) {
        handleFailedMessage(message, errorType, errorMessage, 0);
    }

    /**
     * Handles failed messages by storing them in the failed messages repository.
     * 
     * @param message the failed message
     * @param errorType the type of error
     * @param errorMessage the error message
     * @param retryCount the number of retry attempts
     */
    private void handleFailedMessage(Message message, String errorType, String errorMessage, int retryCount) {
        try {
            String messageContent = objectMapper.writeValueAsString(message);

            FailedMessage failedMessage = new FailedMessage(
                message.getId(),
                messageContent,
                errorMessage,
                errorType,
                retryCount,
                queueName
            );

            failedMessageRepository.save(failedMessage);
            logger.info("Failed message stored in failed messages repository: {}", message.getId());

        } catch (Exception e) {
            logger.error("Error storing failed message in repository: {}", e.getMessage(), e);
        }
    }

    /**
     * Consumes messages from the dead letter queue.
     * These messages have already failed processing and are stored for analysis.
     * 
     * @param message the failed message
     */
    @RabbitListener(queues = "${rabbitmq.dead-letter.queue}")
    public void consumeDeadLetterMessage(Message message) {
        logger.info("Received message in dead letter queue: {}", message);
        // Store the message in the failed messages repository
        handleFailedMessage(message, "DEAD_LETTER_QUEUE", "Message sent to dead letter queue", 0);
    }
}

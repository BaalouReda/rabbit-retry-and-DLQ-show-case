package com.cegedim.etrust.poc.rabbit.service;

import com.cegedim.etrust.poc.rabbit.entity.FailedMessage;
import com.cegedim.etrust.poc.rabbit.model.Message;
import com.cegedim.etrust.poc.rabbit.repository.FailedMessageRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Service for consuming messages from RabbitMQ.
 * Includes error handling, retry mechanism, and failed message storage.
 */
@Service
public class MessageSubscriber {

    private static final Logger logger = LoggerFactory.getLogger(MessageSubscriber.class);

    private final FailedMessageRepository failedMessageRepository;
    private final RabbitTemplate rabbitTemplate;
    private final ObjectMapper objectMapper;

    @Value("${rabbitmq.queue.name}")
    private String queueName;

    @Value("${rabbitmq.exchange.name}")
    private String exchangeName;

    @Value("${rabbitmq.routing.key}")
    private String routingKey;

    @Value("${rabbitmq.retry.max-attempts}")
    private int maxRetryAttempts;

    @Value("${rabbitmq.exceptions.retry:}")
    private String retryExceptionClassNames;

    @Value("${rabbitmq.exceptions.dlq:}")
    private String dlqExceptionClassNames;

    private final List<Class<?>> retryExceptionClasses = new ArrayList<>();
    private final List<Class<?>> dlqExceptionClasses = new ArrayList<>();

    private static final String X_RETRY_COUNT = "x-retry-count";

    @PostConstruct
    public void init() {

        if (retryExceptionClassNames != null && !retryExceptionClassNames.isEmpty()) {
            initializeExceptionClasses(retryExceptionClassNames, retryExceptionClasses);
        }

        if (dlqExceptionClassNames != null && !dlqExceptionClassNames.isEmpty()) {
            initializeExceptionClasses(dlqExceptionClassNames, dlqExceptionClasses);
        }

        logger.info("Initialized retry exception classes: {}", retryExceptionClasses);
        logger.info("Initialized DLQ exception classes: {}", dlqExceptionClasses);
    }

    private void initializeExceptionClasses(String classNames, List<Class<?>> classList) {
        Arrays.stream(classNames.split(","))
              .map(String::trim)
              .filter(className -> !className.isEmpty())
              .forEach(className -> {
                  try {
                      Class<?> clazz = Class.forName(className);
                      if (Throwable.class.isAssignableFrom(clazz)) {
                          classList.add(clazz);
                      } else {
                          logger.warn("Class {} is not a Throwable and will be ignored", className);
                      }
                  } catch (ClassNotFoundException e) {
                      logger.warn("Exception class not found: {}", className, e);
                  }
              });
    }

    /**
     * Determines if an exception should be retried based on its type.
     * 
     * @param exception the exception to check
     * @return true if the exception should be retried, false if it should go to DLQ
     */
    private boolean shouldRetryException(Exception exception) {
        for (Class<?> retryClass : retryExceptionClasses) {
            if (retryClass.isInstance(exception)) {
                logger.info("Exception {} is in retry list, will retry", exception.getClass().getName());
                return true;
            }
        }

        for (Class<?> dlqClass : dlqExceptionClasses) {
            if (dlqClass.isInstance(exception)) {
                logger.info("Exception {} is in DLQ list, will not retry", exception.getClass().getName());
                return false;
            }
        }

        logger.info("Exception {} is not in any list, using default retry behavior", exception.getClass().getName());
        return true;
    }

    public MessageSubscriber(FailedMessageRepository failedMessageRepository, 
                            RabbitTemplate rabbitTemplate,
                            ObjectMapper objectMapper) {
        this.failedMessageRepository = failedMessageRepository;
        this.rabbitTemplate = rabbitTemplate;
        this.objectMapper = objectMapper;
    }

    /**
     * Consumes messages from the main queue.
     * Implements error handling and retry mechanism.
     * 
     * @param message the message to consume
     */
    @RabbitListener(queues = "${rabbitmq.queue.name}")
    public void consumeMessage(org.springframework.amqp.core.Message amqpMessage, @Payload Message message) {
        String messageId = message.getId();

        Integer retryCount = 0;
        if (amqpMessage.getMessageProperties().getHeaders().containsKey(X_RETRY_COUNT)) {
            retryCount = (Integer) amqpMessage.getMessageProperties().getHeaders().get(X_RETRY_COUNT);
        }

        try {
            logger.info("Received message: {}, retry count: {}", message, retryCount);
            validateMessage(message);
            processMessage(message);
            logger.info("Message processed successfully: {}", messageId);

        } catch (InvalidMessageException e) {
            logger.error("Invalid message format: {}", e.getMessage());
            handleNonConsumableMessage(message, "INVALID_FORMAT", e.getMessage());
            throw new AmqpRejectAndDontRequeueException("Invalid message format", e);

        } catch (UnsupportedMessageTypeException e) {
            logger.error("Unsupported message type: {}", e.getMessage());
            handleNonConsumableMessage(message, "UNSUPPORTED_TYPE", e.getMessage());
            throw new AmqpRejectAndDontRequeueException("Unsupported message type", e);

        } catch (Exception e) {
            logger.error("Error processing message: {}", e.getMessage(), e);

            if (shouldRetryException(e)) {
                if (retryCount < maxRetryAttempts) {
                    final int nextRetryCount = retryCount + 1;
                    logger.info("Retrying message {} (attempt {}/{})", messageId, nextRetryCount, maxRetryAttempts);

                    rabbitTemplate.convertAndSend(exchangeName, routingKey, message, m -> {
                        m.getMessageProperties().getHeaders().put(X_RETRY_COUNT, nextRetryCount);
                        return m;
                    });
                } else {
                    logger.warn("Max retry attempts reached for message: {}", messageId);
                    handleFailedMessage(message, "MAX_RETRY_EXCEEDED", e.getMessage(), retryCount);
                    throw new AmqpRejectAndDontRequeueException("Max retry attempts reached", e);
                }
            } else {
                logger.warn("Exception {} configured for direct DLQ, not retrying", e.getClass().getName());
                handleFailedMessage(message, "EXCEPTION_CONFIGURED_FOR_DLQ", e.getMessage(), retryCount);
                throw new AmqpRejectAndDontRequeueException("Exception configured for direct DLQ", e);
            }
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
    }

    /**
     * Validates the message format.
     * 
     * @param message the message to validate
     * @throws InvalidMessageException if the message is invalid
     */
    private void validateMessage(Message message) throws InvalidMessageException {
        if (message == null) {
            throw new InvalidMessageException("Message is null");
        }

        if (message.getId() == null || message.getId().isEmpty()) {
            throw new InvalidMessageException("Message ID is missing");
        }

        if (message.getContent() == null) {
            throw new InvalidMessageException("Message content is missing");
        }

        if (message.getType() == null || message.getType().isEmpty()) {
            throw new InvalidMessageException("Message type is missing");
        }
    }

    /**
     * Processes the message based on its type.
     * 
     * @param message the message to process
     * @throws UnsupportedMessageTypeException if the message type is not supported
     * @throws InvalidMessageException if the message format is invalid
     */
    private void processMessage(Message message) throws UnsupportedMessageTypeException, InvalidMessageException {
        String type = message.getType();

        switch (type) {
            case "TEXT":
                processTextMessage(message);
                break;
            case "JSON":
                processJsonMessage(message);
                break;
            default:
                throw new UnsupportedMessageTypeException("Unsupported message type: " + type);
        }
    }

    /**
     * Processes a text message.
     * 
     * @param message the text message to process
     */
    private void processTextMessage(Message message) {
        logger.info("Processing TEXT message: {}", message.getContent());
    }

    /**
     * Processes a JSON message.
     * 
     * @param message the JSON message to process
     * @throws InvalidMessageException if the JSON is invalid
     */
    private void processJsonMessage(Message message) throws InvalidMessageException {
        try {
            objectMapper.readTree(message.getContent());
            logger.info("Processing JSON message: {}", message.getContent());

        } catch (JsonProcessingException e) {
            throw new InvalidMessageException("Invalid JSON format: " + e.getMessage());
        }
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
     * Exception for invalid message format.
     */
    public static class InvalidMessageException extends Exception {
        public InvalidMessageException(String message) {
            super(message);
        }
    }

    /**
     * Exception for unsupported message type.
     */
    public static class UnsupportedMessageTypeException extends Exception {
        public UnsupportedMessageTypeException(String message) {
            super(message);
        }
    }
}

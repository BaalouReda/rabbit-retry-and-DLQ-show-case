package com.cegedim.etrust.poc.rabbit.service;

import com.cegedim.etrust.poc.rabbit.model.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.UUID;

/**
 * Service for publishing messages to RabbitMQ.
 * 
 * This class is kept for testing purposes only. In a production environment,
 * use a message producer tool or RabbitMQ management UI to publish messages.
 * 
 * @deprecated This class is maintained only for testing the subscriber functionality.
 */
@Service
@Deprecated
public class MessagePublisher {

    private static final Logger logger = LoggerFactory.getLogger(MessagePublisher.class);

    private final RabbitTemplate rabbitTemplate;

    @Value("${rabbitmq.exchange.name}")
    private String exchangeName;

    @Value("${rabbitmq.routing.key}")
    private String routingKey;

    public MessagePublisher(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    /**
     * Publishes a message to RabbitMQ.
     * 
     * @param content the content of the message
     * @param type the type of the message
     * @return the published message
     * @deprecated This method is maintained only for testing the subscriber functionality.
     */
    @Deprecated
    public Message publishMessage(String content, String type) {
        Message message = new Message(UUID.randomUUID().toString(), content, type);

        logger.info("Publishing message: {}", message);

        rabbitTemplate.convertAndSend(exchangeName, routingKey, message);

        logger.info("Message published successfully");

        return message;
    }

    /**
     * Publishes a message with validation errors to RabbitMQ.
     * This method is used for testing validation error handling.
     * 
     * @param content the content of the message
     * @param type the type of the message
     * @return the published message
     * @deprecated This method is maintained only for testing the subscriber functionality.
     */
    @Deprecated
    public Message publishInvalidMessage(String content, String type) {
        // Create a message with a null ID to trigger validation errors
        Message message = new Message(null, content, type);

        logger.info("Publishing invalid message: {}", message);

        rabbitTemplate.convertAndSend(exchangeName, routingKey, message);

        logger.info("Invalid message published successfully");

        return message;
    }
}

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
 */
@Service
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
     */
    public Message publishMessage(String content, String type) {
        Message message = new Message(UUID.randomUUID().toString(), content, type);
        
        logger.info("Publishing message: {}", message);
        
        rabbitTemplate.convertAndSend(exchangeName, routingKey, message);
        
        logger.info("Message published successfully");
        
        return message;
    }
    
    /**
     * Publishes a message to RabbitMQ with a specific ID.
     * 
     * @param id the ID of the message
     * @param content the content of the message
     * @param type the type of the message
     * @return the published message
     */
    public Message publishMessageWithId(String id, String content, String type) {
        Message message = new Message(id, content, type);
        
        logger.info("Publishing message with ID {}: {}", id, message);
        
        rabbitTemplate.convertAndSend(exchangeName, routingKey, message);
        
        logger.info("Message published successfully");
        
        return message;
    }
}

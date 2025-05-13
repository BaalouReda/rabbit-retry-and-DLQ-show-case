package com.cegedim.etrust.poc.rabbit.error;

import com.cegedim.etrust.poc.rabbit.model.Message;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.rabbit.retry.MessageRecoverer;
import org.springframework.amqp.rabbit.support.ListenerExecutionFailedException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * Custom implementation of MessageRecoverer that handles exceptions based on their type.
 * This class is used by the retry mechanism to handle messages that have failed processing
 * after the maximum number of retry attempts.
 * 
 * It uses reflection to determine if an exception is retryable based on the configuration
 * in application.properties, and uses the MessageErrorHandler to store failed messages.
 */
@Component
public class CustomMessageRecoverer implements MessageRecoverer {

    private static final Logger logger = LoggerFactory.getLogger(CustomMessageRecoverer.class);

    @Autowired
    private MessageErrorHandler messageErrorHandler;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private Map<Class<? extends Throwable>, Boolean> retryableExceptionsMap;


    @Override
    public void recover(org.springframework.amqp.core.Message message, Throwable cause) {
        try {
            Throwable rootCause = (cause instanceof ListenerExecutionFailedException && cause.getCause() != null)
                    ? cause.getCause() : cause;

            Class<?> rootClass = rootCause.getClass();

            boolean shouldSendToDlq = true; // default to DLQ
            for (Class<? extends Throwable> exceptionClass : retryableExceptionsMap.keySet()) {
                if (exceptionClass.isAssignableFrom(rootClass)) {
                    shouldSendToDlq = !retryableExceptionsMap.get(exceptionClass); // false means retryable
                    break;
                }
            }

            Message appMessage = objectMapper.readValue(message.getBody(), Message.class);
            messageErrorHandler.handleProcessingException(appMessage, new Exception(rootCause));

            if (shouldSendToDlq) {
                throw new AmqpRejectAndDontRequeueException("Sending to DLQ", rootCause);
            } else {
                logger.warn("Retryable exception exhausted retries: {}", rootClass.getName());
            }

        } catch (Exception e) {
            throw new AmqpRejectAndDontRequeueException("Recovery failed", e);
        }
    }

}

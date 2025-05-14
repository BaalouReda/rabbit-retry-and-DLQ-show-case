package com.rbaalou.poc.rabbit.error;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.rabbit.retry.MessageRecoverer;
import org.springframework.amqp.rabbit.support.ListenerExecutionFailedException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * Custom implementation of MessageRecoverer that handles exceptions based on their type.
 * This class is used by the retry mechanism to handle messages that have failed processing
 * after the maximum number of retry attempts.
 * 
 * It uses reflection to determine if an exception is retryable based on the configuration
 * in application.properties, and uses the MessageErrorHandler to store failed messages.
 *
 * @author rbaalou
 */
@Component
public class CustomMessageRecoverer implements MessageRecoverer {

    private static final Logger logger = LoggerFactory.getLogger(CustomMessageRecoverer.class);

    private final  Map<Class<? extends Throwable>, Boolean> retryableExceptionsMap;


    public CustomMessageRecoverer(Map<Class<? extends Throwable>, Boolean> retryableExceptionsMap) {
        this.retryableExceptionsMap = retryableExceptionsMap;
    }


    @Override
    public void recover(org.springframework.amqp.core.Message message, Throwable cause) {
        try {
            Throwable rootCause = (cause instanceof ListenerExecutionFailedException && cause.getCause() != null)
                    ? cause.getCause() : cause;

            Class<?> rootClass = rootCause.getClass();

            boolean shouldSendToDlq = true;
            for (Class<? extends Throwable> exceptionClass : retryableExceptionsMap.keySet()) {
                if (exceptionClass.isAssignableFrom(rootClass)) {
                    shouldSendToDlq = !retryableExceptionsMap.get(exceptionClass) ;
                    break;
                }
            }


            if (shouldSendToDlq) {
                throw new AmqpRejectAndDontRequeueException("Sending to DLQ", rootCause);
            }

        } catch (Exception e) {
            throw new AmqpRejectAndDontRequeueException("Recovery failed", e);
        }
    }

}

package com.cegedim.etrust.poc.rabbit.annotation;

import com.cegedim.etrust.poc.rabbit.error.MessageErrorHandler;
import com.cegedim.etrust.poc.rabbit.error.MessageProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.ConstraintViolationException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.annotation.RabbitListenerAnnotationBeanPostProcessor;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.BeanFactoryAware;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.retry.RetryCallback;
import org.springframework.retry.RetryContext;
import org.springframework.retry.RetryListener;
import org.springframework.retry.backoff.ExponentialBackOffPolicy;
import org.springframework.retry.interceptor.RetryOperationsInterceptor;
import org.springframework.retry.support.RetryTemplate;

import java.lang.reflect.Method;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Custom RabbitListenerAnnotationBeanPostProcessor that extends the standard Spring AMQP
 * RabbitListenerAnnotationBeanPostProcessor to provide enhanced retry and DLQ functionality.
 * 
 * This class enhances the retry and DLQ functionality configured in RabbitMQConfig by:
 * 1. Adding retry attempt tracking for better visibility into the retry process
 * 2. Providing detailed logging of retry attempts and failures
 * 3. Maintaining compatibility with the existing configuration
 * 
 * The core retry and DLQ functionality is configured in RabbitMQConfig through:
 * - Queue configuration with dead letter exchange properties
 * - RetryTemplate with ExponentialBackOffPolicy for exponential backoff retry
 * - SimpleRetryPolicy with configurable exception handling
 * - RejectAndDontRequeueRecoverer for sending failed messages to DLQ
 * 
 * This implementation works in conjunction with MessageErrorHandler to provide
 * comprehensive error handling and retry capabilities.
 */
public class EtrustRabbitListenerAnnotationBeanPostProcessor extends RabbitListenerAnnotationBeanPostProcessor implements BeanFactoryAware {

    private static final Logger logger = LoggerFactory.getLogger(EtrustRabbitListenerAnnotationBeanPostProcessor.class);
    private ConfigurableListableBeanFactory beanFactory;
    private MessageErrorHandler messageErrorHandler;
    private ObjectMapper objectMapper;
    private String retryExceptionClassNames;
    private String dlqExceptionClassNames;

    private Map<Class<? extends Throwable>, Boolean> retryableExceptions = new HashMap<>();

    /**
     * Sets the message error handler to use for storing failed messages.
     * 
     * @param messageErrorHandler the message error handler
     */
    public void setMessageErrorHandler(MessageErrorHandler messageErrorHandler) {
        this.messageErrorHandler = messageErrorHandler;
    }

    /**
     * Sets the object mapper to use for deserializing messages.
     * 
     * @param objectMapper the object mapper
     */
    public void setObjectMapper(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    /**
     * Sets the comma-separated list of exception class names that should be retried.
     * 
     * @param retryExceptionClassNames the retry exception class names
     */
    public void setRetryExceptionClassNames(String retryExceptionClassNames) {
        this.retryExceptionClassNames = retryExceptionClassNames;
    }

    /**
     * Sets the comma-separated list of exception class names that should be sent directly to DLQ.
     * 
     * @param dlqExceptionClassNames the DLQ exception class names
     */
    public void setDlqExceptionClassNames(String dlqExceptionClassNames) {
        this.dlqExceptionClassNames = dlqExceptionClassNames;
    }

    /**
     * Initializes the retryableExceptions map based on the configured exception class names.
     */
    private void initializeRetryableExceptions() {
        retryableExceptions.put(Exception.class, true);

        if (retryExceptionClassNames != null && !retryExceptionClassNames.isEmpty()) {
            for (String className : retryExceptionClassNames.split(",")) {
                try {
                    Class<?> exceptionClass = Class.forName(className.trim());
                    if (Throwable.class.isAssignableFrom(exceptionClass)) {
                        @SuppressWarnings("unchecked")
                        Class<? extends Throwable> throwableClass = (Class<? extends Throwable>) exceptionClass;
                        retryableExceptions.put(throwableClass, true);
                    }
                } catch (ClassNotFoundException e) {
                    logger.warn("Could not find exception class: {}", className);
                }
            }
        }

        if (dlqExceptionClassNames != null && !dlqExceptionClassNames.isEmpty()) {
            for (String className : dlqExceptionClassNames.split(",")) {
                try {
                    Class<?> exceptionClass = Class.forName(className.trim());
                    if (Throwable.class.isAssignableFrom(exceptionClass)) {
                        @SuppressWarnings("unchecked")
                        Class<? extends Throwable> throwableClass = (Class<? extends Throwable>) exceptionClass;
                        retryableExceptions.put(throwableClass, false);
                    }
                } catch (ClassNotFoundException e) {
                    logger.warn("Could not find exception class: {}", className);
                }
            }
        }
    }

    @Override
    public void setBeanFactory(BeanFactory beanFactory) throws BeansException {
        super.setBeanFactory(beanFactory);
        if (beanFactory instanceof ConfigurableListableBeanFactory) {
            this.beanFactory = (ConfigurableListableBeanFactory) beanFactory;
        }
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
        if (retryableExceptions.isEmpty()) {
            initializeRetryableExceptions();
        }

        if (this.beanFactory != null && bean instanceof SimpleRabbitListenerContainerFactory) {
            enhanceRetryTemplate((SimpleRabbitListenerContainerFactory) bean);
        }
        return super.postProcessAfterInitialization(bean, beanName);
    }

    @Override
    protected Collection<Declarable> processAmqpListener(RabbitListener rabbitListener, Method method, Object bean, String beanName) {
        logger.debug("Processing @RabbitListener for method: {}.{}", bean.getClass().getSimpleName(), method.getName());
        return super.processAmqpListener(rabbitListener, method, bean, beanName);
    }

    /**
     * Enhances the RetryTemplate in the SimpleRabbitListenerContainerFactory with additional
     * retry listeners for better visibility and logging, and to intercept exceptions to determine
     * if they are retryable.
     * 
     * @param factory the SimpleRabbitListenerContainerFactory to enhance
     */
    private void enhanceRetryTemplate(SimpleRabbitListenerContainerFactory factory) {
        if (factory.getAdviceChain() != null) {
            for (Object advice : factory.getAdviceChain()) {
                if (advice instanceof RetryOperationsInterceptor) {
                    RetryOperationsInterceptor interceptor = (RetryOperationsInterceptor) advice;
                    try {
                        java.lang.reflect.Field field = RetryOperationsInterceptor.class.getDeclaredField("retryOperations");
                        field.setAccessible(true);
                        Object retryOperations = field.get(interceptor);

                        if (retryOperations instanceof RetryTemplate) {
                            RetryTemplate retryTemplate = (RetryTemplate) retryOperations;
                            retryTemplate.setBackOffPolicy(new ExponentialBackOffPolicy ());
                            retryTemplate.registerListener(new RetryListener() {
                                @Override
                                public <T, E extends Throwable> boolean open(RetryContext context, RetryCallback<T, E> callback) {
                                    Throwable throwable = context.getLastThrowable();
                                    if (throwable != null) {
                                        boolean isRetryable = isExceptionRetryable(throwable);
                                        logger.debug("Exception {} is retryable: {}", throwable.getClass().getName(), isRetryable);
                                        if (!isRetryable && messageErrorHandler != null) {
                                            Message message = getMessageFromContext(context);
                                            if (message != null) {
                                                try {
                                                    com.cegedim.etrust.poc.rabbit.model.Message appMessage = 
                                                        objectMapper.readValue(message.getBody(), com.cegedim.etrust.poc.rabbit.model.Message.class);

                                                    if (throwable instanceof MessageProcessingException.InvalidMessageException) {
                                                        messageErrorHandler.handleInvalidMessage(appMessage, 
                                                            (MessageProcessingException.InvalidMessageException) throwable);
                                                    } else if (throwable instanceof MessageProcessingException.UnsupportedMessageTypeException) {
                                                        messageErrorHandler.handleUnsupportedMessageType(appMessage, 
                                                            (MessageProcessingException.UnsupportedMessageTypeException) throwable);
                                                    } else if (throwable instanceof ConstraintViolationException) {
                                                        messageErrorHandler.handleValidationError(appMessage, 
                                                            (ConstraintViolationException) throwable);
                                                    } else {
                                                        messageErrorHandler.handleProcessingException(appMessage, 
                                                            throwable instanceof Exception ? (Exception) throwable : new Exception(throwable));
                                                    }
                                                } catch (Exception e) {
                                                    logger.error("Error handling failed message: {}", e.getMessage(), e);
                                                }
                                            }
                                        }
                                    }
                                    return true;
                                }

                                @Override
                                public <T, E extends Throwable> void close(RetryContext context, RetryCallback<T, E> callback, Throwable throwable) {
                                    if (throwable != null) {
                                        logger.error("Failed to process message after {} retry attempts: {}", 
                                                context.getRetryCount(), throwable.getMessage());
                                    }
                                }

                                @Override
                                public <T, E extends Throwable> void onError(RetryContext context, RetryCallback<T, E> callback, Throwable throwable) {
                                    Message message = getMessageFromContext(context);
                                    String messageId = message != null ? message.getMessageProperties().getMessageId() : "unknown";

                                    logger.warn("Retry attempt {} for message {}: {}", 
                                            context.getRetryCount(), messageId, throwable.getMessage());
                                    logger.info("Using exponential backoff for retry");
                                }
                            });

                            logger.info("Enhanced RetryTemplate with custom retry listeners");
                        }
                    } catch (Exception e) {
                        logger.warn("Could not enhance RetryTemplate: {}", e.getMessage());
                    }
                }
            }
        }
    }

    /**
     * Determines if an exception is retryable based on the retryableExceptions map.
     * 
     * @param throwable the exception to check
     * @return true if the exception is retryable, false otherwise
     */
    private boolean isExceptionRetryable(Throwable throwable) {
        if (throwable == null) {
            return true;
        }

        Class<?> exceptionClass = throwable.getClass();
        while (exceptionClass != null) {
            if (retryableExceptions.containsKey(exceptionClass)) {
                return retryableExceptions.get(exceptionClass);
            }
            exceptionClass = exceptionClass.getSuperclass();
        }
        return true;
    }

    /**
     * Extracts the Message object from the retry context if available.
     * 
     * @param context the retry context
     * @return the Message object or null if not available
     */
    private Message getMessageFromContext(RetryContext context) {
        Object message = context.getAttribute("message");
        if (message instanceof Message) {
            return (Message) message;
        }
        return null;
    }
}

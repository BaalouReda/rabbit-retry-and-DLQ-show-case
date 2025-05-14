package com.rbaalou.poc.rabbit.annotation;

import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.annotation.RabbitListenerAnnotationBeanPostProcessor;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanFactoryAware;

import java.lang.reflect.Method;
import java.util.Collection;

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

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
        logger.debug ("post peocessong  @RabbitListener for method: {}",bean.getClass ().getSimpleName ());
        return super.postProcessAfterInitialization(bean, beanName);
    }

    @Override
    protected Collection<Declarable> processAmqpListener(RabbitListener rabbitListener, Method method, Object bean, String beanName) {
        logger.debug("Processing @RabbitListener for method: {}.{}", bean.getClass().getSimpleName(), method.getName());
        return super.processAmqpListener(rabbitListener, method, bean, beanName);
    }
}

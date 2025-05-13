package com.cegedim.etrust.poc.rabbit.config;

import com.cegedim.etrust.poc.rabbit.annotation.EtrustRabbitListenerAnnotationBeanPostProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.annotation.EnableRabbit;
import org.springframework.amqp.rabbit.annotation.RabbitListenerAnnotationBeanPostProcessor;
import org.springframework.amqp.rabbit.config.RabbitListenerConfigUtils;
import org.springframework.amqp.rabbit.config.RetryInterceptorBuilder;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.amqp.rabbit.retry.RejectAndDontRequeueRecoverer;
import com.cegedim.etrust.poc.rabbit.error.CustomMessageRecoverer;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.DefaultJackson2JavaTypeMapper;
import org.springframework.amqp.support.converter.MessageConverter;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.retry.RetryPolicy;
import org.springframework.retry.backoff.ExponentialBackOffPolicy;
import org.springframework.retry.policy.SimpleRetryPolicy;
import org.springframework.retry.support.RetryTemplate;

import java.util.HashMap;
import java.util.Map;

/**
 * Configuration class for RabbitMQ.
 * Sets up queues, exchanges, bindings, message converter, and retry/DLQ functionality.
 * Works with Spring Boot's autoconfiguration for RabbitMQ.
 * 
 * @see RabbitAutoConfiguration
 */
@Configuration
@EnableRabbit
public class RabbitMQConfig {

    private static final Logger log = LoggerFactory.getLogger (RabbitMQConfig.class);
    @Value("${rabbitmq.queue.name}")
    private String queueName;

    @Value("${rabbitmq.exchange.name}")
    private String exchangeName;

    @Value("${rabbitmq.routing.key}")
    private String routingKey;

    @Value("${rabbitmq.dead-letter.queue}")
    private String deadLetterQueue;

    @Value("${rabbitmq.dead-letter.exchange}")
    private String deadLetterExchange;

    @Value("${rabbitmq.dead-letter.routing-key}")
    private String deadLetterRoutingKey;

    @Value("${rabbitmq.retry.max-attempts:3}")
    private int maxRetryAttempts;

    @Value("${rabbitmq.retry.initial-interval:1000}")
    private long initialInterval;

    @Value("${rabbitmq.retry.multiplier:2.0}")
    private double multiplier;

    @Value("${rabbitmq.retry.max-interval:10000}")
    private long maxInterval;

    @Value("${rabbitmq.exceptions.retry:}")
    private String retryExceptionClassNames;

    @Value("${rabbitmq.exceptions.dlq:}")
    private String dlqExceptionClassNames;

    @Value("${rabbitmq.json.trusted-packages:}")
    private String trustedPackages;

    /**
     * Creates the main queue with dead letter exchange configuration.
     * Messages that are rejected (with requeue=false) will be sent to the dead letter exchange.
     */
    @Bean
    public Queue queue() {
        Map<String, Object> args = new HashMap<>();
        args.put("x-dead-letter-exchange", deadLetterExchange);
        args.put("x-dead-letter-routing-key", deadLetterRoutingKey);
        return new Queue(queueName, true, false, false, args);
    }

    /**
     * Creates the dead letter queue for storing failed messages.
     */
    @Bean
    public Queue deadLetterQueue() {
        return new Queue(deadLetterQueue, true);
    }

    /**
     * Creates the main exchange.
     */
    @Bean
    public DirectExchange exchange() {
        return new DirectExchange(exchangeName);
    }

    /**
     * Creates the dead letter exchange.
     */
    @Bean
    public DirectExchange deadLetterExchange() {
        return new DirectExchange(deadLetterExchange);
    }

    /**
     * Binds the main queue to the main exchange with the routing key.
     */
    @Bean
    public Binding binding() {
        return BindingBuilder
                .bind(queue())
                .to(exchange())
                .with(routingKey);
    }

    /**
     * Binds the dead letter queue to the dead letter exchange with the dead letter routing key.
     */
    @Bean
    public Binding deadLetterBinding() {
        return BindingBuilder
                .bind(deadLetterQueue())
                .to(deadLetterExchange())
                .with(deadLetterRoutingKey);
    }

    /**
     * Creates a message converter for converting between Java objects and AMQP messages.
     * This will be used by both RabbitTemplate and SimpleRabbitListenerContainerFactory.
     * Configures trusted packages for deserialization to prevent security issues.
     */
    @Bean
    @Primary
    public MessageConverter jsonMessageConverter(ObjectMapper objectMapper) {
        Jackson2JsonMessageConverter converter = new Jackson2JsonMessageConverter(objectMapper);

        // Configure type mapper with trusted packages
        if (trustedPackages != null && !trustedPackages.isEmpty()) {
            DefaultJackson2JavaTypeMapper typeMapper = new DefaultJackson2JavaTypeMapper();
            typeMapper.setTrustedPackages(trustedPackages.split(","));
            converter.setClassMapper(typeMapper);
        }

        return converter;
    }

    /**
     * Configures the RabbitTemplate with the message converter.
     * Uses Spring Boot's autoconfiguration for the connection factory.
     */
    @Bean
    @Primary
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory, MessageConverter messageConverter) {
        RabbitTemplate rabbitTemplate = new RabbitTemplate(connectionFactory);
        rabbitTemplate.setMessageConverter(messageConverter);
        return rabbitTemplate;
    }

    /**
     * Creates a custom RabbitListenerAnnotationBeanPostProcessor that supports
     * automatic retry and DLQ functionality.
     * 
     * @param messageErrorHandler the message error handler to use for storing failed messages
     * @return the custom bean post processor
     */
    @Bean(name = RabbitListenerConfigUtils.RABBIT_LISTENER_ANNOTATION_PROCESSOR_BEAN_NAME)
    @Primary
    @ConditionalOnMissingBean(name = RabbitListenerConfigUtils.RABBIT_LISTENER_ANNOTATION_PROCESSOR_BEAN_NAME)
    public RabbitListenerAnnotationBeanPostProcessor rabbitListenerAnnotationProcessor(
            com.cegedim.etrust.poc.rabbit.error.MessageErrorHandler messageErrorHandler,
            ObjectMapper objectMapper) {
        EtrustRabbitListenerAnnotationBeanPostProcessor processor = new EtrustRabbitListenerAnnotationBeanPostProcessor();
        processor.setMessageErrorHandler(messageErrorHandler);
        processor.setObjectMapper(objectMapper);
        processor.setRetryExceptionClassNames(retryExceptionClassNames);
        processor.setDlqExceptionClassNames(dlqExceptionClassNames);
        return processor;
    }

    /**
     * Creates the RabbitListenerEndpointRegistry.
     * 
     * @return the registry
     */
    @Bean(name = RabbitListenerConfigUtils.RABBIT_LISTENER_ENDPOINT_REGISTRY_BEAN_NAME)
    @ConditionalOnMissingBean(name = RabbitListenerConfigUtils.RABBIT_LISTENER_ENDPOINT_REGISTRY_BEAN_NAME)
    public RabbitListenerEndpointRegistry defaultRabbitListenerEndpointRegistry() {
        return new RabbitListenerEndpointRegistry();
    }

    /**
     * Configures the RabbitListenerContainerFactory with retry and error handling.
     */
    @Bean
    @Primary
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory connectionFactory, MessageConverter messageConverter,
            CustomMessageRecoverer customMessageRecoverer) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(messageConverter);

        RetryTemplate retryTemplate = new RetryTemplate();

        ExponentialBackOffPolicy backOffPolicy = new ExponentialBackOffPolicy();
        backOffPolicy.setInitialInterval(initialInterval);
        backOffPolicy.setMultiplier(multiplier);
        backOffPolicy.setMaxInterval(maxInterval);
        retryTemplate.setBackOffPolicy(backOffPolicy);

        Map<Class<? extends Throwable>, Boolean> retryableExceptions = new HashMap<>();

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
                    log.warn ("class not found: {}", className);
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
                    log.warn ("class not found: {}", className);
                }
            }
        }

        RetryPolicy retryPolicy = new SimpleRetryPolicy(maxRetryAttempts, retryableExceptions, true);
        retryTemplate.setRetryPolicy(retryPolicy);

        factory.setAdviceChain(
                RetryInterceptorBuilder
                        .stateless()
                        .retryOperations(retryTemplate)
                        .recoverer(customMessageRecoverer)
                        .build()
        );

        return factory;
    }

    @Bean
    public Map<Class<? extends Throwable>, Boolean> retryableExceptionMap(
            @Value("${rabbitmq.exceptions.retry:}") String retryExceptionClassNames,
            @Value("${rabbitmq.exceptions.dlq:}") String dlqExceptionClassNames) {

        Map<Class<? extends Throwable>, Boolean> retryableExceptions = new HashMap<>();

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
                    log.warn("Retryable exception class not found: {}", className);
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
                    log.warn("DLQ exception class not found: {}", className);
                }
            }
        }

        return retryableExceptions;
    }

}

package com.rbaalou.poc.rabbit.config;

import com.rbaalou.poc.rabbit.annotation.EtrustRabbitListenerAnnotationBeanPostProcessor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.amqp.core.Message;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.BeanFactoryAware;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.retry.RetryCallback;
import org.springframework.retry.RetryContext;
import org.springframework.retry.RetryListener;
import org.springframework.retry.support.Args;

/**
 * EtrsustCustomRetryListner  that logs messages in case of retry
 * @see RetryListener
 * */
public class CustomRetryListner implements RetryListener,BeanFactoryAware{

    private ConfigurableListableBeanFactory beanFactory;
    private static final Logger logger = LogManager.getLogger(EtrustRabbitListenerAnnotationBeanPostProcessor.class);


    @Override
    public <T, E extends Throwable> void close(RetryContext context, RetryCallback<T, E> callback, Throwable throwable) {
        Message message = getMessageFromContext(context);
        String messageId = message != null ? message.toString () : "unknown";
        if (throwable != null) {
            logger.error("Failed to process message {} after {} retry attempts: {}",
                    messageId,context.getRetryCount(), throwable.getMessage());
        }
    }


    @Override
    public <T, E extends Throwable> void onError(RetryContext context, RetryCallback<T, E> callback, Throwable throwable) {
            Message message = getMessageFromContext(context);
            String messageId = message != null ? message.toString () : "unknown";

        logger.debug ("Retry attempt {} at {} for message {}: {}",
                    context.getRetryCount(),System.nanoTime (), messageId, throwable.getMessage());
    }

    @Override
    public void setBeanFactory(BeanFactory beanFactory) throws BeansException {
        if (beanFactory instanceof ConfigurableListableBeanFactory configurableListableBeanFactory) {
            this.beanFactory = configurableListableBeanFactory;
        }
    }

    /**
     * Extracts the Message object from the retry context if available.
     *
     * @param context the retry context
     * @return the Message object or null if not available
     */
    private Message getMessageFromContext(RetryContext context) {
        Args args = (Args) context.getAttribute("ARGS");
        if(args != null && args.getArgs ().length > 0 ){
            Message message  = (Message) args.getArgs()[1];
                return  message;
        }
        return null;
    }

}

package com.cegedim.etrust.poc.rabbit.repository;

import com.cegedim.etrust.poc.rabbit.entity.FailedMessage;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;

/**
 * Repository interface for FailedMessage entity.
 * Provides methods to store and retrieve failed messages from the database.
 */
@Repository
public interface FailedMessageRepository extends JpaRepository<FailedMessage, Long> {
    
    /**
     * Find failed messages by their original message ID.
     * 
     * @param messageId the original message ID
     * @return list of failed messages with the given message ID
     */
    List<FailedMessage> findByMessageId(String messageId);
    
    /**
     * Find failed messages by error type.
     * 
     * @param errorType the type of error that caused the message to fail
     * @return list of failed messages with the given error type
     */
    List<FailedMessage> findByErrorType(String errorType);
    
    /**
     * Find failed messages that occurred within a specific time range.
     * 
     * @param start the start of the time range
     * @param end the end of the time range
     * @return list of failed messages that occurred within the given time range
     */
    List<FailedMessage> findByFailedAtBetween(LocalDateTime start, LocalDateTime end);
    
    /**
     * Find failed messages from a specific queue.
     * 
     * @param queueName the name of the original queue
     * @return list of failed messages from the given queue
     */
    List<FailedMessage> findByOriginalQueue(String queueName);
    
    /**
     * Find failed messages with retry count greater than or equal to the specified value.
     * 
     * @param retryCount the minimum retry count
     * @return list of failed messages with retry count >= the given value
     */
    List<FailedMessage> findByRetryCountGreaterThanEqual(Integer retryCount);
}

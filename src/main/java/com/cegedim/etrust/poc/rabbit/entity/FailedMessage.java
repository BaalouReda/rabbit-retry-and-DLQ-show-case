package com.cegedim.etrust.poc.rabbit.entity;

import jakarta.persistence.*;
import java.time.LocalDateTime;

/**
 * Entity class for storing failed messages in the database.
 * This serves as the "trash" system for messages that couldn't be processed
 * after the maximum number of retries or were identified as non-consumable.
 */
@Entity
@Table(name = "failed_messages")
public class FailedMessage {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    
    @Column(nullable = false)
    private String messageId;
    
    @Column(length = 10000)
    private String messageContent;
    
    @Column(nullable = false)
    private LocalDateTime failedAt;
    
    @Column
    private String errorMessage;
    
    @Column
    private String errorType;
    
    @Column
    private Integer retryCount;
    
    @Column
    private String originalQueue;

    public FailedMessage() {
    }

    public FailedMessage(String messageId, String messageContent, String errorMessage, 
                         String errorType, Integer retryCount, String originalQueue) {
        this.messageId = messageId;
        this.messageContent = messageContent;
        this.failedAt = LocalDateTime.now();
        this.errorMessage = errorMessage;
        this.errorType = errorType;
        this.retryCount = retryCount;
        this.originalQueue = originalQueue;
    }

    public Long getId() {
        return id;
    }
    
    public void setId(Long id) {
        this.id = id;
    }
    
    public String getMessageId() {
        return messageId;
    }
    
    public void setMessageId(String messageId) {
        this.messageId = messageId;
    }
    
    public String getMessageContent() {
        return messageContent;
    }
    
    public void setMessageContent(String messageContent) {
        this.messageContent = messageContent;
    }
    
    public LocalDateTime getFailedAt() {
        return failedAt;
    }
    
    public void setFailedAt(LocalDateTime failedAt) {
        this.failedAt = failedAt;
    }
    
    public String getErrorMessage() {
        return errorMessage;
    }
    
    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }
    
    public String getErrorType() {
        return errorType;
    }
    
    public void setErrorType(String errorType) {
        this.errorType = errorType;
    }
    
    public Integer getRetryCount() {
        return retryCount;
    }
    
    public void setRetryCount(Integer retryCount) {
        this.retryCount = retryCount;
    }
    
    public String getOriginalQueue() {
        return originalQueue;
    }
    
    public void setOriginalQueue(String originalQueue) {
        this.originalQueue = originalQueue;
    }
    
    @Override
    public String toString() {
        return "FailedMessage{" +
                "id=" + id +
                ", messageId='" + messageId + '\'' +
                ", messageContent='" + messageContent + '\'' +
                ", failedAt=" + failedAt +
                ", errorMessage='" + errorMessage + '\'' +
                ", errorType='" + errorType + '\'' +
                ", retryCount=" + retryCount +
                ", originalQueue='" + originalQueue + '\'' +
                '}';
    }
}

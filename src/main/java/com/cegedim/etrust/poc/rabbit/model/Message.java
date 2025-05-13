package com.cegedim.etrust.poc.rabbit.model;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * Message model class for communication between publisher and subscriber.
 * This class represents the structure of messages being sent through RabbitMQ.
 */
public class Message implements Serializable {

    private static final long serialVersionUID = 1L;

    @NotBlank(message = "Message ID is required")
    private String id;

    @NotNull(message = "Message content is required")
    private String content;

    @NotNull(message = "Message timestamp is required")
    private LocalDateTime timestamp;

    @NotBlank(message = "Message type is required")
    private String type;

    public Message() {
    }

    public Message(String id, String content, String type) {
        this.id = id;
        this.content = content;
        this.timestamp = LocalDateTime.now();
        this.type = type;
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getContent() {
        return content;
    }

    public void setContent(String content) {
        this.content = content;
    }

    public LocalDateTime getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(LocalDateTime timestamp) {
        this.timestamp = timestamp;
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    @Override
    public String toString() {
        return "Message{" +
                "id='" + id + '\'' +
                ", content='" + content + '\'' +
                ", timestamp=" + timestamp +
                ", type='" + type + '\'' +
                '}';
    }
}

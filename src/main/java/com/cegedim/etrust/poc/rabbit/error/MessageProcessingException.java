package com.cegedim.etrust.poc.rabbit.error;

/**
 * Base class for message processing exceptions.
 */
public class MessageProcessingException extends Exception {
    public MessageProcessingException(String message) {
        super(message);
    }
    
    public MessageProcessingException(String message, Throwable cause) {
        super(message, cause);
    }
    
    /**
     * Exception for invalid message format.
     */
    public static class InvalidMessageException extends MessageProcessingException {
        public InvalidMessageException(String message) {
            super(message);
        }
        
        public InvalidMessageException(String message, Throwable cause) {
            super(message, cause);
        }
    }
    
    /**
     * Exception for unsupported message type.
     */
    public static class UnsupportedMessageTypeException extends MessageProcessingException {
        public UnsupportedMessageTypeException(String message) {
            super(message);
        }
        
        public UnsupportedMessageTypeException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}

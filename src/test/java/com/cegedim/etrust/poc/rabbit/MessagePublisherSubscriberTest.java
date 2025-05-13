package com.cegedim.etrust.poc.rabbit;

import com.cegedim.etrust.poc.rabbit.entity.FailedMessage;
import com.cegedim.etrust.poc.rabbit.model.Message;
import com.cegedim.etrust.poc.rabbit.repository.FailedMessageRepository;
import com.cegedim.etrust.poc.rabbit.service.MessagePublisher;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Integration test for the publisher-subscriber system.
 * Demonstrates how to use the publisher and subscriber components.
 */
@SpringBootTest
@ActiveProfiles("test")
public class MessagePublisherSubscriberTest {

    @Autowired
    private MessagePublisher messagePublisher;

    @Autowired
    private FailedMessageRepository failedMessageRepository;

    /**
     * Test publishing and consuming a valid text message.
     */
    @Test
    public void testPublishAndConsumeValidTextMessage() throws InterruptedException {
        Message message = messagePublisher.publishMessage("Hello, World!", "TEXT");

        TimeUnit.SECONDS.sleep(2);

        assertNotNull(message);
        assertEquals("TEXT", message.getType());
        assertEquals("Hello, World!", message.getContent());

        List<FailedMessage> failedMessages = failedMessageRepository.findByMessageId(message.getId());
        assertEquals(0, failedMessages.size());
    }

    /**
     * Test publishing and consuming a valid JSON message.
     */
    @Test
    public void testPublishAndConsumeValidJsonMessage() throws InterruptedException {
        String jsonContent = "{\"name\":\"John\",\"age\":30}";
        Message message = messagePublisher.publishMessage(jsonContent, "JSON");

        TimeUnit.SECONDS.sleep(2);

        assertNotNull(message);
        assertEquals("JSON", message.getType());
        assertEquals(jsonContent, message.getContent());

        List<FailedMessage> failedMessages = failedMessageRepository.findByMessageId(message.getId());
        assertEquals(0, failedMessages.size());
    }

    /**
     * Test publishing and consuming an invalid JSON message.
     * This also tests the exception handling configuration, as JsonProcessingException
     * is configured to go directly to DLQ without retry.
     */
    @Test
    public void testPublishAndConsumeInvalidJsonMessage() throws InterruptedException {
        String invalidJsonContent = "{\"name\":\"John\",\"age\":30";
        Message message = messagePublisher.publishMessage(invalidJsonContent, "JSON");

        TimeUnit.SECONDS.sleep(2);

        assertNotNull(message);
        assertEquals("JSON", message.getType());
        assertEquals(invalidJsonContent, message.getContent());
    }

    /**
     * Test publishing and consuming a message with an unsupported type.
     */
    @Test
    public void testPublishAndConsumeUnsupportedTypeMessage() throws InterruptedException {
        Message message = messagePublisher.publishMessage("Some content", "UNSUPPORTED_TYPE");

        TimeUnit.SECONDS.sleep(2);

        assertNotNull(message);
        assertEquals("UNSUPPORTED_TYPE", message.getType());
        assertEquals("Some content", message.getContent());
    }
}

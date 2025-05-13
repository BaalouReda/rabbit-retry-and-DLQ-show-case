# RabbitMQ Publisher-Subscriber System

This project implements a publisher-subscriber system using RabbitMQ with robust error handling, retry mechanism, and a "trash" system for failed messages.

## Architecture

The system consists of the following components:

1. **Publisher**: Sends messages to RabbitMQ
2. **Subscriber**: Consumes messages from RabbitMQ with error handling and retry mechanism
3. **Dead Letter Queue**: Stores messages that failed processing after maximum retries
4. **Failed Message Repository**: Database storage for messages that couldn't be processed

### Docker Compose Setup

The application is containerized using Docker and can be run using Docker Compose with the following services:

1. **Spring Boot Application**: The main application that provides the publisher, subscriber, and REST API
2. **RabbitMQ**: Message broker with management plugin for monitoring queues and exchanges
3. **PostgreSQL**: Database for storing failed messages

This setup ensures that all components are properly configured and can communicate with each other without manual setup.

## Features

- Message publishing with automatic ID generation
- Message consumption with validation
- Support for different message types (TEXT, JSON)
- Error handling for invalid messages (non-consumable)
- Retry mechanism for processing errors
- Dead letter queue for messages that failed after maximum retries
- Database storage for failed messages with error information
- REST API for publishing messages and retrieving failed messages

## Error Handling

The system handles two types of errors:

1. **Non-consumable messages**: Messages that are invalid and cannot be processed (e.g., invalid format, unsupported type). These are immediately sent to the dead letter queue and stored in the database.

2. **Processing errors**: Errors that occur during message processing. The system uses a configurable approach to handle these errors:
   - Exceptions can be configured to be retried or sent directly to the dead letter queue based on their type
   - For exceptions configured for retry, the system will retry processing up to a configurable maximum number of attempts
   - If the message still fails after the maximum retries, it is sent to the dead letter queue
   - For exceptions configured for direct DLQ, the message is immediately sent to the dead letter queue without retry
   - All failed messages are stored in the database with error information

The system uses reflection to determine how to handle each exception type, allowing for fine-grained control over error handling without modifying the code.

## Configuration

The system can be configured through the `application.properties` file:

```properties
# RabbitMQ Configuration
spring.rabbitmq.host=localhost
spring.rabbitmq.port=5672
spring.rabbitmq.username=guest
spring.rabbitmq.password=guest

# Queue Configuration
rabbitmq.queue.name=rabbit-poc-message-queue
rabbitmq.exchange.name=rabbit-poc-message-exchange
rabbitmq.routing.key=rabbit-poc-message-routing-key
rabbitmq.dead-letter.queue=rabbit-poc-dead-letter-queue
rabbitmq.dead-letter.exchange=rabbit-poc-dead-letter-exchange
rabbitmq.dead-letter.routing-key=rabbit-poc-dead-letter-routing-key

# Retry Configuration
rabbitmq.retry.max-attempts=3
rabbitmq.retry.initial-interval=1000
rabbitmq.retry.multiplier=2.0
rabbitmq.retry.max-interval=10000

# Exception Handling Configuration
# Comma-separated list of fully qualified exception class names
rabbitmq.exceptions.retry=java.io.IOException,java.net.SocketTimeoutException,org.springframework.dao.DataAccessException
rabbitmq.exceptions.dlq=java.lang.IllegalArgumentException,java.lang.NullPointerException,com.fasterxml.jackson.core.JsonProcessingException

# Database Configuration
spring.datasource.url=jdbc:postgresql://localhost:5432/rabbit_poc
spring.datasource.username=postgres
spring.datasource.password=postgres
spring.jpa.hibernate.ddl-auto=update
spring.jpa.properties.hibernate.dialect=org.hibernate.dialect.PostgreSQLDialect
```

## Usage

### Publishing Messages

You can publish messages using the REST API:

```bash
# Publish a text message
curl -X POST http://localhost:8080/api/messages/publish \
  -H "Content-Type: application/json" \
  -d '{"content": "Hello, World!", "type": "TEXT"}'

# Publish a JSON message
curl -X POST http://localhost:8080/api/messages/publish \
  -H "Content-Type: application/json" \
  -d '{"content": "{\"name\":\"John\",\"age\":30}", "type": "JSON"}'
```

### Retrieving Failed Messages

You can retrieve failed messages using the REST API:

```bash
# Get all failed messages
curl -X GET http://localhost:8080/api/messages/failed

# Get failed messages by error type
curl -X GET http://localhost:8080/api/messages/failed/by-error-type?errorType=INVALID_FORMAT

# Get failed messages by time range
curl -X GET http://localhost:8080/api/messages/failed/by-time-range?start=2023-01-01T00:00:00&end=2023-12-31T23:59:59

# Get failed messages by queue
curl -X GET http://localhost:8080/api/messages/failed/by-queue?queueName=rabbit-poc-message-queue

# Get failed messages by retry count
curl -X GET http://localhost:8080/api/messages/failed/by-retry-count?minRetryCount=3
```

## Testing

The project includes integration tests that demonstrate how to use the publisher and subscriber components. You can run the tests using:

```bash
./mvnw test
```

The tests use an in-memory H2 database and a test RabbitMQ configuration to avoid affecting the main application.

## Requirements

- Java 17 or higher
- RabbitMQ server
- PostgreSQL database

## Getting Started

### Running with Docker Compose

The easiest way to run the application is using Docker Compose, which will start the application, RabbitMQ, and PostgreSQL in containers:

1. Build the application:
   ```bash
   ./mvnw clean package -DskipTests
   ```

2. Start the services:
   ```bash
   docker-compose up -d
   ```

3. Access the application at http://localhost:8080

4. Access the RabbitMQ management console at http://localhost:15672 (username: guest, password: guest)

5. To stop the services:
   ```bash
   docker-compose down
   ```

### Running Locally

If you prefer to run the application locally:

1. Start RabbitMQ server
2. Create a PostgreSQL database named `rabbit_poc`
3. Update the database configuration in `application.properties` if needed
4. Run the application:
   ```bash
   ./mvnw spring-boot:run
   ```

## License

This project is licensed under the MIT License - see the LICENSE file for details.

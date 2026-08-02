package net.bugreaper.modules.rabbit.setup;

import com.rabbitmq.client.*;
import net.bugreaper.core.assertable.AssertableStringList;
import net.bugreaper.modules.rabbit.exceptions.RabbitHelperConnectException;
import net.bugreaper.modules.rabbit.exceptions.RabbitHelperException;
import org.awaitility.core.ConditionTimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.text.MessageFormat;
import java.util.*;
import java.util.concurrent.TimeoutException;

import static net.bugreaper.core.allurereporter.AllureReporter.attachFromList;
import static net.bugreaper.core.allurereporter.AllureReporter.attachJson;
import static net.bugreaper.core.mappers.StringMappers.formatMilliseconds;
import static net.bugreaper.core.mappers.StringMappers.listToString;
import static net.bugreaper.core.utils.AwaitUtils.awaitCustom;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Abstract class with interact and connection methods realization
 */
@SuppressWarnings({"squid:S5960", "java:S3077"})
public abstract class RabbitAbstract {

    protected static final Logger logger = LoggerFactory.getLogger("bugreaper-module-rabbit");

    protected String host;
    protected int port;
    protected String username;
    protected String password;
    private Connection connection;
    private final ConnectionFactory factory = new ConnectionFactory();

    /**
     * default ms await in tests
     */
    protected volatile int awaitMs = 2000;

    /**
     * default max messages that will be consumed by grab
     */
    protected volatile int maxConsumedMessages = 10;

    /**
     * default consumed and read messages will be reversed in list (newer messages will be checked first)
     */
    protected volatile boolean reverseMessages = true;

    /**
     * default max ms for consumer
     */
    protected volatile int consumerTimeoutMs = 5000;

    protected RabbitAbstract(String host,
                             int port,
                             String username,
                             String password) {

        this.host = host;
        this.port = port;
        this.username = username;
        this.password = password;

        Runtime.getRuntime().addShutdownHook(createShutdownHook());
    }

    protected RabbitAbstract() {
        Runtime.getRuntime().addShutdownHook(createShutdownHook());
    }

    Thread createShutdownHook() {
        return new Thread(() -> {
            try {
                if (connection != null && connection.isOpen()) {
                    connection.close();
                    logger.debug("Rabbit connection closed: {}", connection);
                }
            } catch (Exception e) {
                logger.warn("Failed to close Rabbit connection: ", e);
            }
        }, "rabbit-connection-shutdown");
    }

    private Connection getConnection() {
        if (connection == null || !connection.isOpen()) {
            synchronized (this) {
                if (connection == null || !connection.isOpen()) {
                    connection = connect();
                }
            }
        }

        return connection;
    }

    private Connection connect() {

        factory.setHost(host);
        factory.setPort(port);
        factory.setUsername(username);
        factory.setPassword(password);
        try {
            return factory.newConnection();
        } catch (Exception e) {
            logger.error("RabbitMq connection error to: {}:{} {}/{}", host, port, username, password);
            throw new RabbitHelperConnectException("RabbitMq connection error", e);
        }
    }

    // CONSUMER

    protected AssertableStringList grabMessagesFromQueueMethod(String queue, int providedAwaitMs) {

        //wait for first message
        waitForFirstMessage(queue, providedAwaitMs);

        // add messages to list
        Deque<String> resultList = new ArrayDeque<>();


        try (Channel channel = getConnection().createChannel()) {
            long startTime = System.currentTimeMillis();
            while (true) {

                GetResponse response = channel.basicGet(queue, true);
                //timeout for consumer
                if (System.currentTimeMillis() - startTime > consumerTimeoutMs) {
                    throw new RabbitHelperException(
                            MessageFormat.format("Consuming interrupted after reaching the time limit: {0}. Increase the timeout using setConsumerTimeoutMs() or the 'max-consumer-timeout' configuration if needed.",
                                    formatMilliseconds(consumerTimeoutMs)));
                }

                if (response == null) {
                    // Stops when no messages left
                    break;
                }

                String body = new String(response.getBody());
                resultList.add(body);

                String message = new String(response.getBody(), StandardCharsets.UTF_8);

                logger.debug("Add message to list: {}", message);


            }
        } catch (IOException | TimeoutException e) {
            throw new RabbitHelperException(e);
        }

        if (resultList.size() > maxConsumedMessages) {
            logger.warn("""
                            Queue '{}' contains <{}> messages, which exceeds the configured maxMessages({}).
                            Only the latest messages will be consumed. Change the limit using .setMaxConsumeMessages(int) or the 'max-consumed-messages' configuration.""",
                    queue, resultList.size(), maxConsumedMessages);
        }


        // cut oldest messages out of resultList and reverse list (newest first)
        List<String> actualList = new ArrayList<>();
        Iterator<String> it = resultList.descendingIterator();

        int count = 0;
        while (it.hasNext() && count < maxConsumedMessages) {
            actualList.add(it.next());
            count++;
        }

        // reverse back if false
        if (!reverseMessages) {
            Collections.reverse(actualList);
        }

        logAndAttachList(queue, actualList, count, "consumed");

        return new AssertableStringList(actualList);
    }


    protected AssertableStringList readMessagesFromQueueMethod(String queue) {

        Deque<String> resultList = new ArrayDeque<>();


        try (Channel channel = getConnection().createChannel()) {
            while (true) {

                GetResponse response = channel.basicGet(queue, false);

                if (response == null) {
                    // Stops when no messages left
                    break;
                }

                String message = new String(response.getBody(), StandardCharsets.UTF_8);

                logger.debug("Add message to list: {}", message);
                resultList.add(message);

            }
        } catch (IOException | TimeoutException e) {
            throw new RabbitHelperException(e);
        }

        // cut oldest messages out of resultList and reverse list (newest first)
        List<String> actualList = new ArrayList<>(maxConsumedMessages);

        for (Iterator<String> it = resultList.descendingIterator(); it.hasNext(); ) {
            actualList.add(it.next());
        }

        // reverse back if false
        if (!reverseMessages) {
            Collections.reverse(actualList);
        }

        logAndAttachList(queue, actualList, actualList.size(), "read");

        return new AssertableStringList(actualList);
    }

    private void logAndAttachList(String queue, List<String> actualList, int count, String action) {
        if (logger.isDebugEnabled()) {
            logger.debug("List of messages: {}", listToString(actualList));
        }

        logger.info("Messages {} from queue '{}': {}", action, queue, count);
        attachFromList(String.format("Messages(%d) list:", count), actualList);
    }


    private void waitForFirstMessage(String queue, int providedAwaitMs) {
        try {
            awaitCustom(providedAwaitMs).untilAsserted(() ->
                    assertNotEquals(
                            0,
                            getNumberOfMessagesInQueueMethod(queue)));

        } catch (ConditionTimeoutException e) {
            throw new ConditionTimeoutException(
                    "No messages were received from queue '%s' within %s"
                            .formatted(queue, formatMilliseconds(providedAwaitMs)));
        }
    }

    protected int getNumberOfMessagesInQueueMethod(String queue) {

        long count;

        try (Channel channel = getConnection().createChannel()) {
            count = channel.messageCount(queue);
            logger.debug("In queue '{}' - {} message/s", queue, count);
        } catch (Exception e) {
            throw new RabbitHelperException("Failed to interact with queue: '%s'".formatted(queue), e);
        }
        return (int) count;
    }

    // PRODUCER

    protected void pushToQueueMethod(String queue, String message) {

        try (Channel channel = getConnection().createChannel()) {
            attachJson("message", message);
            channel.basicPublish("", queue, true, null, message.getBytes(StandardCharsets.UTF_8));
            logger.debug("Message pushed:\n{} \nto queue: {}", message, queue);
        } catch (Exception e) {
            logger.error("Failed to push message to queue: '%s'".formatted(queue));
            throw new RabbitHelperException(e);
        }
    }

    protected void pushToExchangeMethod(String exchange, String routingKey, String message) {

        try (Channel channel = getConnection().createChannel()) {
            attachJson("message", message);
            channel.basicPublish(exchange, routingKey, true, null, message.getBytes(StandardCharsets.UTF_8));
            logger.debug("Message pushed:\n{}\n to exchange: '{}' with routing-key '{}'", message, exchange, routingKey);
        } catch (Exception e) {
            logger.error("Failed to push message to exchange '{}' with routing-key '{}'", exchange, routingKey);
            throw new RabbitHelperException(e);
        }

    }

    // BASE

    protected void declareQueueMethod(String queue, boolean durable, boolean exclusive, boolean autoDelete, Map<String, Object> arguments) {

        try (Channel channel = getConnection().createChannel()) {
            channel.queueDeclare(queue, durable, exclusive, autoDelete, arguments);
            logger.debug("Queue '{}' declared", queue);
        } catch (Exception e) {
            logger.error("Failed to declare queue: {}", queue);
            throw new RabbitHelperException("Failed to declare queue: '%s'".formatted(queue), e);
        }
    }

    protected void declareExchangeMethod(String exchange, String exchangeType) {

        try (Channel channel = getConnection().createChannel()) {
            channel.exchangeDeclare(exchange, exchangeType);
            logger.debug("Exchange declared '{}'", exchange);
        } catch (Exception e) {
            logger.error("Failed to declare exchange '{}'. Valid exchange types: direct, fanout, topic, headers", exchange);
            throw new RabbitHelperException("Failed to declare exchange: '%s'".formatted(exchange), e);
        }
    }

    protected void bindQueueMethod(String queue, String exchange, String routingKey) {

        try (Channel channel = getConnection().createChannel()) {
            channel.queueBind(queue, exchange, routingKey);
            logger.debug("Successfully bound queue '{}' to exchange '{}' with routing key '{}'", queue, exchange, routingKey);
        } catch (Exception e) {
            throw new RabbitHelperException("Failed to bind queue: '%s'".formatted(queue), e);
        }
    }

    protected void deleteExchangeMethod(String exchange) {

        try (Channel channel = getConnection().createChannel()) {
            channel.exchangeDelete(exchange);
            logger.debug("Exchange deleted '{}'", exchange);
        } catch (Exception e) {
            logger.error("Failed to delete exchange: '%s'".formatted(exchange));
            throw new RabbitHelperException(e);
        }
    }

    protected void purgeQueueMethod(String queue) {

        try (Channel channel = getConnection().createChannel()) {
            channel.queuePurge(queue);
            logger.debug("Queue '{}' purged", queue);
        } catch (Exception e) {
            logger.error("Failed to purge queue '{}'", queue);
            throw new RabbitHelperException("Failed to purge queue: '%s'".formatted(queue), e);
        }
    }

    protected void deleteQueueMethod(String queue) {

        try (Channel channel = getConnection().createChannel()) {
            channel.queueDelete(queue);
            logger.debug("Queue '{}' deleted", queue);
        } catch (Exception e) {
            logger.error("Failed to delete queue: '%s'".formatted(queue));
            throw new RabbitHelperException(e);
        }
    }

    // asserts

    protected void seeQueueIsEmptyMethod(String queue, int providedAwaitMs) {
        try {
            awaitCustom(providedAwaitMs).untilAsserted(() ->
                    assertEquals(
                            0,
                            getNumberOfMessagesInQueueMethod(queue),
                            MessageFormat.format("Queue <{0}> expected to be empty but contains messages", queue)));
        } catch (ConditionTimeoutException e) {
            throw new AssertionError(
                    "Expected queue '%s' to be empty, but got <%d> messages within %s"
                            .formatted(queue, getNumberOfMessagesInQueueMethod(queue), formatMilliseconds(providedAwaitMs)));
        }
    }

    protected void seeQueueIsNotEmptyMethod(String queue, int providedAwaitMs) {
        try {
            awaitCustom(providedAwaitMs).untilAsserted(() ->
                    assertNotEquals(
                            0,
                            getNumberOfMessagesInQueueMethod(queue)));
        } catch (ConditionTimeoutException e) {
            throw new AssertionError(
                    "Expected queue '%s' to be not empty, but got no messages within %s"
                            .formatted(queue, formatMilliseconds(providedAwaitMs)));
        }
    }

    protected void seeQueueMessageCountIsExactlyMethod(String queue, int expectedCount, int providedAwaitMs) {
        try {
            awaitCustom(providedAwaitMs).untilAsserted(() ->
                    assertEquals(
                            expectedCount,
                            getNumberOfMessagesInQueueMethod(queue)));
        } catch (ConditionTimeoutException e) {
            throw new AssertionError(
                    "Expected EXACTLY <%d> messages in queue '%s', but got <%d> within %s"
                            .formatted(expectedCount, queue, getNumberOfMessagesInQueueMethod(queue), formatMilliseconds(providedAwaitMs)));
        }
    }

}

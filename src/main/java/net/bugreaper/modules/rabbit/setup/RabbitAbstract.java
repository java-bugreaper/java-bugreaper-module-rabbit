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

import static net.bugreaper.core.allurereporter.AllureReporter.attachFromList;
import static net.bugreaper.core.allurereporter.AllureReporter.attachJson;
import static net.bugreaper.core.mappers.StringMappers.formatMilliseconds;
import static net.bugreaper.core.mappers.StringMappers.listToString;
import static net.bugreaper.core.utils.AwaitUtils.awaitCustom;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Abstract class with interact and connection methods realization
 */
@SuppressWarnings("squid:S5960")
public abstract class RabbitAbstract {

    protected static final Logger logger = LoggerFactory.getLogger("bugreaper-module-rabbit");

    protected String host;
    protected int port;
    protected String username;
    protected String password;

    /**
     * default max messages that will be consumed by grab
     */
    protected int maxConsumedMessages = 10;

    /**
     * default max ms for consumer
     */
    protected int consumerTimeoutMs = 5000;

    protected RabbitAbstract(String host,
                             int port,
                             String username,
                             String password) {

        this.host = host;
        this.port = port;
        this.username = username;
        this.password = password;
    }

    protected RabbitAbstract() {
    }

    // CONSUMER

    protected AssertableStringList grabMessagesFromQueueMethod(String queue, int providedAwaitMs) {

        //wait for first message
        waitForFirstMessage(queue, providedAwaitMs);

        Connection connection = connect();
        Channel channel = getChannel(connection);


        // add messages to list
        Deque<String> resultList = new ArrayDeque<>();


        try {
            long startTime = System.currentTimeMillis();
            while (true) {

                GetResponse response = channel.basicGet(queue, true);
                //timeout for consumer
                if (System.currentTimeMillis() - startTime > consumerTimeoutMs) {
                    throw new RabbitHelperException(MessageFormat.format("Consuming stopped, time limit reached: {0} (use setConsumerTimeoutMs if need)", formatMilliseconds(consumerTimeoutMs)));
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
        } catch (IOException e) {
            throw new RabbitHelperException(e);
        } finally {
            closeChannel(channel);
            closeConnect(connection);
        }

        if (resultList.size() > maxConsumedMessages){
            logger.warn("""
                    Count of messages in queue <{}> is <{}>: more than maxMessages({}) in config
                    only last messages will be consumed to list (can be changed by .setMaxConsumeMessages(int) or config 'max-consumed-messages')""", queue, resultList.size(), maxConsumedMessages);
        }


        // cut oldest messages out of resultList and reverse list (newest first)
        List<String> actualList = new ArrayList<>(maxConsumedMessages);
        Iterator<String> it = resultList.descendingIterator();

        int count = 0;
        while (it.hasNext() && count < maxConsumedMessages) {
            actualList.add(it.next());
            count++;
        }

        logAndAttachList(queue, actualList, count, "consumed");

        return new AssertableStringList(actualList);
    }


    protected AssertableStringList readMessagesFromQueueMethod(String queue) {

        Deque<String> resultList = new ArrayDeque<>();

        Connection connection = connect();
        Channel channel = getChannel(connection);


        try {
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
        } catch (IOException e) {
            throw new RabbitHelperException(e);
        } finally {
            closeChannel(channel);
            closeConnect(connection);
        }

        // cut oldest messages out of resultList and reverse list (newest first)
        List<String> actualList = new ArrayList<>(maxConsumedMessages);

        for (Iterator<String> it = resultList.descendingIterator(); it.hasNext();) {
            actualList.add(it.next());
        }


        logAndAttachList(queue, actualList, actualList.size(), "read");

        return new AssertableStringList(actualList);
    }

    private void logAndAttachList(String queue, List<String> actualList, int count, String action) {
        if (logger.isDebugEnabled()) {
            logger.debug("List of messages: {}", listToString(actualList));
        }

        logger.info("Messages {} from queue <{}>: {}", action, queue, count);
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
                    MessageFormat.format("Queue <{0}> expected to be not empty but has no messages within {1}",
                            queue, formatMilliseconds(providedAwaitMs)));
        }
    }

    protected int getNumberOfMessagesInQueueMethod(String queue) {
        Connection connection = connect();
        Channel channel = getChannel(connection);
        long count;

        try {
            count = channel.messageCount(queue);
            logger.debug("In Queue <{}> - {} message/s", queue, count);
        } catch (Exception e) {
            throw new RabbitHelperException("Failed to interact with Queue: " + queue, e);
        } finally {
            closeChannel(channel);
            closeConnect(connection);
        }
        return (int) count;
    }

    // PRODUCER

    protected void pushToQueueMethod(String queue, String message) {
        Connection connection = connect();
        Channel channel = getChannel(connection);

        try {
            attachJson("message", message);
            channel.basicPublish("", queue, true, null, message.getBytes(StandardCharsets.UTF_8));
            logger.debug("Message pushed:\n{} \nto Queue: {}", message, queue);
        } catch (Exception e) {
            logger.error("Failed to push message to Queue: {}", queue);
            throw new RabbitHelperException(e);
        } finally {
            closeChannel(channel);
            closeConnect(connection);
        }
    }

    protected void pushToExchangeMethod(String exchange, String routingKey, String message) {
        Connection connection = connect();
        Channel channel = getChannel(connection);

        try {
            attachJson("message", message);
            channel.basicPublish(exchange, routingKey, true, null, message.getBytes(StandardCharsets.UTF_8));
            logger.debug("Message pushed:\n{}\n to Exchange: <{}>, with routing-key <{}>", message, exchange, routingKey);
        } catch (Exception e) {
            logger.error("Failed to push message to Exchange: {} with routing-key: {}", exchange, routingKey);
            throw new RabbitHelperException(e);
        } finally {
            closeChannel(channel);
            closeConnect(connection);
        }

    }

    // BASE

    protected void declareQueueMethod(String queue, boolean durable, boolean exclusive, boolean autoDelete, Map<String, Object> arguments) {
        Connection connection = connect();
        Channel channel = getChannel(connection);

        try {
            channel.queueDeclare(queue, durable, exclusive, autoDelete, arguments);
            logger.debug("Queue <{}> declared", queue);
        } catch (Exception e) {
            logger.error("Failed to declare Queue: {}", queue);
            throw new RabbitHelperException("Failed to declare Queue", e);
        } finally {
            closeChannel(channel);
            closeConnect(connection);
        }
    }

    protected void declareExchangeMethod(String exchange, String exchangeType) {
        Connection connection = connect();
        Channel channel = getChannel(connection);

        try {
            channel.exchangeDeclare(exchange, exchangeType);
            logger.debug("Exchange <{}> declared", exchange);
        } catch (Exception e) {
            logger.error("declare Exchange FAILED (Valid exchange types: direct, fanout, topic, headers)");
            throw new RabbitHelperException("Failed to declare Exchange: " + exchange, e);
        } finally {
            closeChannel(channel);
            closeConnect(connection);
        }
    }

    protected void bindQueueMethod(String queue, String exchange, String routingKey) {
        Connection connection = connect();
        Channel channel = getChannel(connection);

        try {
            channel.queueBind(queue, exchange, routingKey);
            logger.debug("Queue <{}> bound to exchange <{}>, with routing-key <{}> successfully", queue, exchange, routingKey);
        } catch (Exception e) {
            throw new RabbitHelperException("Failed to bind Queue: " + queue, e);
        } finally {
            closeChannel(channel);
            closeConnect(connection);
        }
    }

    protected void deleteExchangeMethod(String exchange) {
        Connection connection = connect();
        Channel channel = getChannel(connection);

        try {
            channel.exchangeDelete(exchange);
            logger.debug("Exchange <{}> deleted", exchange);
        } catch (Exception e) {
            logger.error("Failed to delete Exchange: {}", exchange);
            throw new RabbitHelperException(e);
        } finally {
            closeChannel(channel);
            closeConnect(connection);
        }
    }

    protected void purgeQueueMethod(String queue) {
        Connection connection = connect();
        Channel channel = getChannel(connection);

        try {
            channel.queuePurge(queue);
            logger.debug("Queue <{}> purged successfully", queue);
        } catch (Exception e) {
            logger.error("Failed to purge Queue: {}", queue);
            throw new RabbitHelperException("Failed to purge Queue: " + queue, e);
        } finally {
            closeChannel(channel);
            closeConnect(connection);
        }
    }

    protected void deleteQueueMethod(String queue) {
        Connection connection = connect();
        Channel channel = getChannel(connection);

        try {
            channel.queueDelete(queue);
            logger.debug("Queue <{}> deleted", queue);
        } catch (Exception e) {
            logger.error("Failed to delete Queue: {}", queue);
            throw new RabbitHelperException(e);
        } finally {
            closeChannel(channel);
            closeConnect(connection);
        }
    }

    // asserts

    public void seeQueueIsEmptyMethod(String queue, int providedAwaitMs) {
        try {
            awaitCustom(providedAwaitMs).untilAsserted(() ->
                    assertEquals(
                            0,
                            getNumberOfMessagesInQueueMethod(queue),
                            MessageFormat.format("Queue <{0}> expected to be empty but contains messages", queue)));
        } catch (ConditionTimeoutException e) {
            fail(
                    MessageFormat.format(
                            "Queue <{0}> expected to be empty but has <{1}> messages within {2}",
                            queue, getNumberOfMessagesInQueueMethod(queue), formatMilliseconds(providedAwaitMs)));
        }
    }

    public void seeQueueIsNotEmptyMethod(String queue, int providedAwaitMs) {
        try {
            awaitCustom(providedAwaitMs).untilAsserted(() ->
                    assertNotEquals(
                            0,
                            getNumberOfMessagesInQueueMethod(queue)));
        } catch (ConditionTimeoutException e) {
            fail(
                    MessageFormat.format(
                            "Queue <{0}> expected to be not empty but has no messages within {1}",
                            queue, formatMilliseconds(providedAwaitMs)));
        }
    }

    public void seeQueueMessageCountIsExactlyMethod(String queue, int expectedCount, int providedAwaitMs) {
        try {
            awaitCustom(providedAwaitMs).untilAsserted(() ->
                    assertEquals(
                            expectedCount,
                            getNumberOfMessagesInQueueMethod(queue)));
        } catch (ConditionTimeoutException e) {
            fail(
                    MessageFormat.format(
                            "Count messages from queue <{0}> expected to be EXACTLY <{1}> but got <{2}> within {3}",
                            queue, expectedCount, getNumberOfMessagesInQueueMethod(queue), formatMilliseconds(providedAwaitMs)));
        }
    }


    //connections

    private Connection connect() {
        ConnectionFactory factory = new ConnectionFactory();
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

    private Channel getChannel(Connection connection) {
        try {
            return connection.createChannel();
        } catch (Exception e) {
            logger.error("Failed to create channel with connection: {}", connection);
            throw new RabbitHelperConnectException(e);
        }
    }

    private void closeChannel(Channel channel) {
        try {
            if (channel.isOpen()) {
                channel.close();
                logger.debug("Channel closed: {}", channel);
            }
        } catch (Exception e) {
            logger.error("Failed to close channel: {}", channel);
            throw new RabbitHelperConnectException(e);
        }
    }

    private void closeConnect(Connection connection) {
        try {
            if (connection.isOpen()) {
                connection.close();
                logger.debug("Connection closed: {}", connection);
            }
        } catch (Exception e) {
            logger.error("Failed to close connect: {}", connection);
            throw new RabbitHelperConnectException(e);
        }
    }

}

package io.bugreaper.modules.rabbit.setup;

import com.rabbitmq.client.*;
import io.bugreaper.core.assertable.AssertableStringList;
import io.bugreaper.modules.rabbit.exceptions.RabbitHelperConnectException;
import io.bugreaper.modules.rabbit.exceptions.RabbitHelperException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.Map;

import static io.bugreaper.core.allurereporter.AllureReporter.attachFromList;
import static io.bugreaper.core.allurereporter.AllureReporter.attachJson;
import static io.bugreaper.core.mappers.StringMappers.formatMilliseconds;
import static java.time.Duration.ofMillis;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * Abstract class with interact and connection methods realization
 */
@SuppressWarnings("squid:S5960")
public abstract class RabbitAbstract {

    private static final Logger logger = LoggerFactory.getLogger("bugreaper-module-rabbit");

    protected final String rabbitHost;
    protected final int rabbitPort;
    protected final String rabbitUser;
    protected final String rabbitPass;

    /**
     * default max messages that will be consumed by grab
     */
    protected int maxConsumedMessages = 10;

    /**
     * default ms await in tests
     */
    protected int awaitMs = 2000;


    /**
     * default max ms for consumer
     */
    protected int consumerTimeoutMs = 5000;

    protected RabbitAbstract(String host,
                             int port,
                             String username,
                             String password) {

        this.rabbitHost = host;
        this.rabbitPort = port;
        this.rabbitUser = username;
        this.rabbitPass = password;
    }


    // CONSUMER

    protected AssertableStringList grabMessagesFromQueueMethod(String queue) {

        //wait for first message
        waitForFirstMessage(queue);

        ArrayList<String> actualList = new ArrayList<>();
        Connection connection = connect();
        Channel channel = getChannel(connection);


        int count = 0;

        try {
            long startTime = System.currentTimeMillis();
            while (true) {

                GetResponse response = channel.basicGet(queue, true);
                //timeout for consumer
                if (System.currentTimeMillis() - startTime > consumerTimeoutMs) {
                    throw new RabbitHelperException(MessageFormat.format("Consuming stopped, time limit reached: {0} (use withConsumerTimeoutMs if need)", formatMilliseconds(consumerTimeoutMs)));
                }

                if (response == null) {
                    // Stops when no messages left
                    break;
                }

                String body = new String(response.getBody());
                actualList.add(body);

                //remove messages from start
                if (actualList.size() > maxConsumedMessages) {
                    actualList.remove(0);
                }

                String message = new String(response.getBody(), StandardCharsets.UTF_8);

                logger.debug("Add message to list: {}", message);

                count++;
            }
        } catch (IOException e) {
            throw new RabbitHelperException(e);
        }
        closeChannel(channel);
        closeConnect(connection);


        logger.info("Messages consumed from queue <{}>: {}", queue, count);
        logger.debug("List of messages: {}", actualList);

        attachFromList(String.format("Messages(%d) list:", count), actualList);
        return new AssertableStringList(actualList);
    }

    protected AssertableStringList readMessagesFromQueueMethod(String queue) {

        ArrayList<String> actualList = new ArrayList<>();

        Connection connection = connect();
        Channel channel = getChannel(connection);


        int count = 0;
        try {
            while (true) {

                GetResponse response = channel.basicGet(queue, false);

                if (response == null) {
                    // Stops when no messages left
                    break;
                }

                String message = new String(response.getBody(), StandardCharsets.UTF_8);

                logger.debug("Add message to list: {}", message);
                actualList.add(message);

                count++;
            }
        } catch (IOException e) {
            throw new RabbitHelperException(e);
        }
        closeChannel(channel);
        closeConnect(connection);


        logger.info("Messages read from queue <{}>: {}", queue, count);
        logger.debug("List of messages: {}", actualList);

        attachFromList(String.format("Messages(%d) list:", count), actualList);
        return new AssertableStringList(actualList);

    }



    private void waitForFirstMessage(String queue){

        await().with()
                .atMost(ofMillis(awaitMs)).untilAsserted(() ->
                        assertNotEquals(
                                0,
                                getNumberOfMessagesInQueueMethod(queue),
                                MessageFormat.format("Queue <{0}> expected to be not empty but has no messages", queue)));
    }

    protected long getNumberOfMessagesInQueueMethod(String queue) {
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
        return count;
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
            logger.debug("Queue \"{}\" bound to exchange \"{}\", with routing-key \"{}\" successfully", queue, exchange, routingKey);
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
            logger.debug("Exchange \"{}\" deleted", exchange);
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
            logger.debug("Queue \"{}\" purged successfully", queue);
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
            logger.debug("Queue \"{}\" deleted", queue);
        } catch (Exception e) {
            logger.error("Failed to delete Queue: {}", queue);
            throw new RabbitHelperException(e);
        } finally {
            closeChannel(channel);
            closeConnect(connection);
        }
    }


    //connections

    private Connection connect() {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(rabbitHost);
        factory.setPort(rabbitPort);
        factory.setUsername(rabbitUser);
        factory.setPassword(rabbitPass);
        try {
            return factory.newConnection();
        } catch (Exception e) {
            logger.error("RabbitMq connection error to: {}:{} {}/{}", rabbitHost, rabbitPort, rabbitUser, rabbitPass);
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
                logger.debug("Channel closed: {} ", channel);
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
                logger.debug("Connection closed: {} ", connection);
            }
        } catch (Exception e) {
            logger.error("Failed to close connect: {}", connection);
            throw new RabbitHelperConnectException(e);
        }
    }

}

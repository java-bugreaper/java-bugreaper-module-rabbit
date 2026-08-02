package net.bugreaper.modules.rabbit.interfaces;



import net.bugreaper.core.assertable.AssertableStringList;
import net.bugreaper.modules.rabbit.exceptions.RabbitHelperException;
import org.awaitility.core.ConditionTimeoutException;

import java.util.Map;

/**
 * Interface defines methods for facilitating helper interactions.
 * Validates that all required methods are implemented.
 */
public interface RabbitInt {


    // Exchanges

    /**
     * Declares an exchange.
     *
     * @param exchange     exchange name
     * @param exchangeType exchange type (valid types: direct, fanout, topic, headers)
     * @throws RabbitHelperException if exchange declaration fails
     *
     * <p>No error is thrown if an exchange with the same name and type already exists.</p>
     */
    void declareExchange(String exchange, String exchangeType);

    /**
     * Deletes an exchange.
     *
     * @param exchange exchange name
     * @throws RabbitHelperException if exchange deletion fails
     *
     * <p>No error is thrown if the exchange does not exist.</p>
     */
    void deleteExchange(String exchange);

    /**
     * Publishes a message to an exchange with a routing key.
     *
     * @param exchange   exchange name
     * @param routingKey routing key
     * @param message    message content
     * @throws RabbitHelperException if publishing the message fails or the exchange does not exist
     */
    void pushToExchange(String exchange, String routingKey, String message);

    // Queues

    /**
     * Declares a queue with default parameters.
     *
     * <p>Default parameters:
     * durable: {@code true}, exclusive: {@code false}, autoDelete: {@code false},
     * arguments: {@code null}</p>
     *
     * @param queue queue name
     * @throws RabbitHelperException if queue declaration fails
     *
     * <p>The queue is declared as durable to ensure compatibility with RabbitMQ 4.x,
     * where transient non-exclusive queues ({@code durable=false} and
     * {@code exclusive=false}) are deprecated and may be rejected by the broker.</p>
     *
     * <p>No error is thrown if a queue with the same name and parameters already exists.</p>
     */
    void declareQueue(String queue);

    /**
     * Declares a queue with custom parameters.
     *
     * @param queue      queue name
     * @param durable    {@code true} if the queue should survive a server restart
     * @param exclusive  {@code true} if the queue is restricted to this connection
     * @param autoDelete {@code true} if the queue should be deleted when no longer in use
     * @param arguments  additional queue properties
     * @throws RabbitHelperException if queue declaration fails
     */
    void declareQueue(String queue, boolean durable, boolean exclusive, boolean autoDelete, Map<String, Object> arguments);

    /**
     * Binds a queue to an exchange using a routing key.
     *
     * @param queue      queue name
     * @param exchange   exchange name
     * @param routingKey routing key
     * @throws RabbitHelperException if queue binding fails
     */
    void bindQueue(String queue, String exchange, String routingKey);

    /**
     * Purges a queue by removing all messages.
     *
     * @param queue queue name
     * @throws RabbitHelperException if queue purge fails
     */
    void purgeQueue(String queue);

    /**
     * Deletes a queue.
     *
     * @param queue queue name
     * @throws RabbitHelperException if queue deletion fails
     *
     * <p>No error is thrown if the queue does not exist.</p>
     */
    void deleteQueue(String queue);

    /**
     * Publishes a message to a queue.
     *
     * @param queue   queue name
     * @param message message content
     * @throws RabbitHelperException if publishing the message fails or the queue does not exist
     */
    void pushToQueue(String queue, String message);

    // Get data

    /**
     * Grabs messages from a queue using a consumer.
     *
     * <p><b>Uses await until at least one message exists in the queue.</b></p>
     *
     * <p>The maximum number of messages is configured globally
     * (only the latest messages are grabbed).</p>
     *
     * <p>Messages are returned in reverse order (newest messages first)
     * to optimize processing when working with large amounts of data.</p>
     *
     * <p>Example:
     * {@code grabMessagesFromQueue("test_queue", "my-key").seeListAnyEquals("my message")}
     * </p>
     *
     * @param queue queue name
     * @return {@link AssertableStringList}
     * @throws ConditionTimeoutException if the queue remains empty until the await timeout expires
     * @throws RabbitHelperException    if a RabbitMQ error occurs
     */
    AssertableStringList grabMessagesFromQueue(String queue);

    /**
     * Reads messages from a queue without consuming them.
     *
     * <p>No awaiting and no message count limits are applied.
     * Messages remain in the queue after reading.</p>
     *
     * <p>Messages are returned in reverse order (newest messages first)
     * to optimize processing when working with large amounts of data.</p>
     *
     * <p>Example:
     * {@code readMessagesFromQueue("test_queue").seeListAnyEquals("my message")}
     * </p>
     *
     * @param queue queue name
     * @return {@link AssertableStringList}
     * @throws RabbitHelperException if a RabbitMQ error occurs
     */
    AssertableStringList readMessagesFromQueue(String queue);

    /**
     * Returns the number of messages in a queue.
     *
     * @param queue queue name
     * @return number of messages in the queue
     * @throws RabbitHelperException if a RabbitMQ error occurs
     */
    int getMessagesCountInQueue(String queue);

}

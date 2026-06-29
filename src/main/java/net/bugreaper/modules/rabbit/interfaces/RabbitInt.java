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
     * Declare exchange
     *
     * @param exchange     exchange name
     * @param exchangeType exchange type (valid types: direct, fanout, topic, headers)
     * @throws RabbitHelperException if failed to declare exchange.
     *                               <p> Not cause error if exchange exists with same type
     */
    void declareExchange(String exchange, String exchangeType);

    /**
     * Delete exchange
     *
     * @param exchange exchange name
     * @throws RabbitHelperException if failed to delete exchange.
     *                               <p> Not cause error if exchange not exists
     */
    void deleteExchange(String exchange);

    /**
     * Push message to exchange with routing-key
     *
     * @param exchange   exchange name
     * @param routingKey routing-key
     * @param message    String with message
     * @throws RabbitHelperException if failed to push message or if exchange not exists
     */
    void pushToExchange(String exchange, String routingKey, String message);

    // Queues

    /**
     * Declare queue with default parameters
     * (durable:false, exclusive:false, autoDelete:false, arguments:null)
     *
     * @param queue queue name
     * @throws RabbitHelperException if failed to declare queue.
     *                               <p> Not cause error if queue exists with same params
     */
    void declareQueue(String queue);

    /**
     * Declare queue with parameters
     *
     * @param queue      queue name
     * @param durable    true if we are declaring a durable queue (the queue will survive a server restart)
     * @param exclusive  true if we are declaring an exclusive queue (restricted to this connection)
     * @param autoDelete true if we are declaring an autodelete queue (server will delete it when no longer in use)
     * @param arguments  other properties (construction arguments) for the queue
     * @throws RabbitHelperException if failed to declare queue
     */
    void declareQueue(String queue, boolean durable, boolean exclusive, boolean autoDelete, Map<String, Object> arguments);

    /**
     * Bind queue to exchange by routing-key
     *
     * @param queue      queue name
     * @param exchange   exchange name
     * @param routingKey routing-key
     * @throws RabbitHelperException if failed to bind queue
     */
    void bindQueue(String queue, String exchange, String routingKey);

    /**
     * Purge queue
     *
     * @param queue queue name
     * @throws RabbitHelperException if failed to purge queue
     */
    void purgeQueue(String queue);

    /**
     * Delete queue
     *
     * @param queue queue name
     * @throws RabbitHelperException if failed to delete queue
     * <p>Not cause error if queue not exists</p>
     */
    void deleteQueue(String queue);

    /**
     * Push message to queue
     *
     * @param queue   queue name
     * @param message String with message
     * @throws RabbitHelperException if failed to push message or queue not exist
     */
    void pushToQueue(String queue, String message);

    // Get data

    /**
     * Grab messages to list
     * <p><b>wait for first message</b>
     * <p>Max count of messages set in config (grab last messages)</p>
     * <p>List will be reversed (newest messages first - for fast tests)</p>
     *
     * @param queue queue name
     * @return  {@link AssertableStringList}
     * <p> EXAMPLE:
     * <p>grabMessagesFromQueue("test_queue").seeListAnyEquals("my message")
     * @throws RabbitHelperException if failed to read messages.
     * @throws ConditionTimeoutException if no messages in queue (await)
     */
    AssertableStringList grabMessagesFromQueue(String queue);

    /**
     * Read messages to list
     * <p> no awaiting no limits, <b>left messages in queue after read</b>
     * <p>List will be reversed (newest messages first - for fast tests)</p>
     *
     * @param queue queue name
     * @return  {@link AssertableStringList}
     * <p> EXAMPLE:
     * <p>readMessagesFromQueue("test_queue").seeListAnyEquals("my message")
     * @throws RabbitHelperException if failed to read messages.
     *
     */
    AssertableStringList readMessagesFromQueue(String queue);

    /**
     * Return number of messages in queue
     *
     * @param queue queue name
     * @return int with messages count
     * @throws RabbitHelperException if failed to get messages count from queue.
     *                               <p> Not cause error if queue exists with same params
     */
    int getQueueMessageCount(String queue);

}

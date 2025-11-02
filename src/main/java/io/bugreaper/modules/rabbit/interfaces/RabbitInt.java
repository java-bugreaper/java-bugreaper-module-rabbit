package io.bugreaper.modules.rabbit.interfaces;



import io.bugreaper.core.assertable.AssertableStringList;
import io.bugreaper.core.assertable.stringlist.ListOperators;
import io.bugreaper.modules.rabbit.exceptions.RabbitHelperException;
import org.awaitility.core.ConditionTimeoutException;

import java.util.Map;

/**
 * Interface with public methods for interact with RabbitMQ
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
     *                               <p> Not cause error if queue not exists
     */
    void deleteExchange(String exchange);

    /**
     * Push message to exchange with routing-key
     *
     * @param exchange   exchange name
     * @param routingKey routing-key
     * @param message    String with message
     * @throws RabbitHelperException if failed to push message.
     *                               <p> Not cause error if exchange not exists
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
     */
    void deleteQueue(String queue);

    /**
     * Push message to queue
     *
     * @param queue   queue name
     * @param message String with message
     * @throws RabbitHelperException if failed to push message.
     *                               <p> Not cause error if queue not exists
     */
    void pushToQueue(String queue, String message);

    // Get data

    /**
     * Grab messages to list (with await for first message)
     * <p> count of last messages set in config or actual count (if actual less than param in config)
     *
     * @param queue queue name
     * @return  {@link AssertableStringList} (use with {@link ListOperators})
     * <p> EXAMPLE:
     * <p>getObjectsCountInBucket("my-bucket").testInLIst(stringEqualsInList("my_object"))
     * @throws RabbitHelperException if failed to read messages.
     * @throws ConditionTimeoutException if failed to find messages in queue (await)
     */
    AssertableStringList grabMessagesFromQueue(String queue);

    /**
     * Read messages to list
     * <p> no awaiting no limits, <b>left messages in queue after read</b>
     *
     * @param queue queue name
     * @return  {@link AssertableStringList} (use with {@link ListOperators})
     * <p> EXAMPLE:
     * <p>readMessagesFromQueue("my-bucket").testInLIst(stringEqualsInList("my_object"))
     * @throws RabbitHelperException if failed to read messages.
     *
     */
    AssertableStringList readMessagesFromQueue(String queue);

    /**
     * Count number of messages in queue
     *
     * @param queue queue name
     * @return a long with messages count
     * @throws RabbitHelperException if failed to get messages count from queue.
     *                               <p> Not cause error if queue exists with same params
     */
    long getNumberOfMessagesInQueue(String queue);


    // Asserts

    /**
     * Assert that queue is empty
     *
     * @param queue queue name
     * @throws AssertionError        on assert fail
     * @throws RabbitHelperException on other RabbitMQ errors
     */
    void seeQueueIsEmpty(String queue);

    /**
     * Assert that queue is not empty with await
     *
     * @param queue queue name
     * @throws ConditionTimeoutException on assert fail
     * @throws RabbitHelperException     on other RabbitMQ errors
     */
    void seeQueueIsNotEmpty(String queue);

    /**
     * Assert that count of messages in queue is equal to expected with await
     *
     * @param queue         queue name
     * @param expectedCount expected count
     * @throws ConditionTimeoutException on assert fail
     * @throws RabbitHelperException     on other RabbitMQ errors
     */
    void seeCountMessagesInQueueExactly(String queue, int expectedCount);

    /**
     * Assert that at least message in queue contains JSON (part OR equal)
     *
     * @param queue            queue name
     * @param expectedJsonPart expected JSON part
     * @throws AssertionError           on assert fail
     * @throws IllegalArgumentException on wrong JSON type
     * @throws RabbitHelperException    on other RabbitMQ errors
     */
    void seeMessagesContainsJson(String queue, String expectedJsonPart);

    /**
     * Assert that at least one of message in queue equal expected JSON
     *
     * @param queue        queue name
     * @param expectedJson expected JSON
     * @throws AssertionError           on assert fail
     * @throws IllegalArgumentException on wrong JSON type
     * @throws RabbitHelperException    on other RabbitMQ errors
     */
    void seeMessagesHaveEqualJson(String queue, String expectedJson);

    /**
     * Assert that at least one of messages in queue equal to string
     *
     * @param queue        queue name
     * @param expectedText expected string
     * @throws AssertionError        on assert fail
     * @throws RabbitHelperException on other RabbitMQ errors
     */
    void seeMessagesHaveEqualText(String queue, String expectedText);

    /**
     * Assert that at least one of messages in queue contains string
     *
     * @param queue        queue name
     * @param expectedPart expected string part
     * @throws AssertionError        on assert fail
     * @throws RabbitHelperException on other RabbitMQ errors
     */
    void seeMessagesContainsText(String queue, String expectedPart);


}

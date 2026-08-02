package net.bugreaper.modules.rabbit.interfaces;


import net.bugreaper.modules.rabbit.exceptions.RabbitHelperException;
import org.awaitility.core.ConditionTimeoutException;


/**
 * Interface describes methods responsible for helper assertions.
 * Validates that all required methods are implemented.
 */
public interface RabbitAsserts {


    /**
     * Asserts that the queue is empty.
     *
     * <p><b>Uses await.</b></p>
     *
     * @param queue queue name
     * @throws AssertionError        if the assertion fails
     * @throws RabbitHelperException if a RabbitMQ error occurs
     */
    void seeQueueIsEmpty(String queue);

    /**
     * Asserts that the queue is not empty.
     * 
     * <p><b>Uses await.</b></p>
     *
     * @param queue queue name
     * @throws AssertionError if the assertion fails
     * @throws RabbitHelperException     if a RabbitMQ error occurs
     */
    void seeQueueIsNotEmpty(String queue);

    /**
     * Asserts that the number of messages in the queue is exactly the expected count.
     *
     * <p><b>Uses await.</b></p>
     *
     * @param queue         queue name
     * @param expectedCount expected number of messages
     * @throws AssertionError if the assertion fails
     * @throws RabbitHelperException     if a RabbitMQ error occurs
     */
    void seeMessagesCountInQueueExactly(String queue, int expectedCount);

     /**
     * Asserts that at least one of messages in queue is equal to the specified JSON with strict array ordering.
     *
     * <p><b>Uses await until at least one message exists.</b></p>
     *
     * @param queue            queue name
     * @param expectedJsonPart expected JSON subset (array order is ignored, but the number of elements must match if provided)
     * @throws AssertionError           if the assertion fails
     * @throws ConditionTimeoutException if the queue remains empty until the await timeout expires
     * @throws IllegalArgumentException if the provided data is not valid JSON
     * @throws RabbitHelperException    if a RabbitMQ error occurs
     */
    void seeMessagesContainJson(String queue, String expectedJsonPart);

     /**
     * Asserts that at least one of messages in queue contains the specified JSON without strict array ordering.
     *
     * <p><b>Uses await until at least one message exists.</b></p>
     *
     * @param queue        queue name
     * @param expectedJson expected full JSON with strict array ordering
     * @throws AssertionError           if the assertion fails
     * @throws ConditionTimeoutException if the queue remains empty until the await timeout expires
     * @throws IllegalArgumentException if the provided data is not valid JSON
     * @throws RabbitHelperException    if a RabbitMQ error occurs
     */
    void seeMessagesHaveEqualJson(String queue, String expectedJson);

    /**
     * Asserts that at least one message in the queue is equal to the expected text.
     *
     * <p><b>Uses await until at least one message exists.</b></p>
     *
     * @param queue        queue name
     * @param expectedText expected message text
     * @throws AssertionError        if the assertion fails
     * @throws ConditionTimeoutException if the queue remains empty until the await timeout expires
     * @throws RabbitHelperException    if a RabbitMQ error occurs
     */
    void seeMessagesHaveEqualText(String queue, String expectedText);

    /**
     * Asserts that at least one of messages in queue contains the specified text.
     *
     * <p><b>Uses await until at least one message exists.</b></p>
     *
     * @param queue        queue name
     * @param expectedPart expected text part
     * @throws AssertionError        if the assertion fails
     * @throws ConditionTimeoutException if the queue remains empty until the await timeout expires
     * @throws RabbitHelperException    if a RabbitMQ error occurs
     */
    void seeMessagesContainText(String queue, String expectedPart);


}

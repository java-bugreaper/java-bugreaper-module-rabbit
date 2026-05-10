package net.bugreaper.modules.rabbit.interfaces;


import net.bugreaper.modules.rabbit.exceptions.RabbitHelperException;


/**
 * Interface describes methods responsible for helper assertions.
 * Validates that all required methods are implemented.
 */
public interface RabbitAsserts {


    /**
     * Assert that queue is empty
     * <p><b>with await</b>
     *
     * @param queue queue name
     * @throws AssertionError        on assert fail
     * @throws RabbitHelperException on other RabbitMQ errors
     */
    void seeQueueIsEmpty(String queue);

    /**
     * Assert that queue is not empty with await
     * <p><b>with await</b>
     *
     * @param queue queue name
     * @throws AssertionError on assert fail
     * @throws RabbitHelperException     on other RabbitMQ errors
     */
    void seeQueueIsNotEmpty(String queue);

    /**
     * Assert that count of messages in queue is equal to expected with await
     * <p><b>with await</b>
     *
     * @param queue         queue name
     * @param expectedCount expected count
     * @throws AssertionError on assert fail
     * @throws RabbitHelperException     on other RabbitMQ errors
     */
    void seeQueueMessageCountIsExactly(String queue, int expectedCount);

    /**
     * Assert that at least messages in queue contains JSON (part OR equal)
     * <p><b>wait for first message</b>
     *
     * @param queue            queue name
     * @param expectedJsonPart expected JSON part
     * @throws AssertionError           on assert fail
     * @throws IllegalArgumentException on wrong JSON type
     * @throws RabbitHelperException    on other RabbitMQ errors
     */
    void seeMessagesContainJson(String queue, String expectedJsonPart);

    /**
     * Assert that at least one of messages in queue equal expected JSON
     * <p><b>wait for first message</b>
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
     * <p><b>wait for first message</b>
     *
     * @param queue        queue name
     * @param expectedText expected string
     * @throws AssertionError        on assert fail
     * @throws RabbitHelperException on other RabbitMQ errors
     */
    void seeMessagesHaveEqualText(String queue, String expectedText);

    /**
     * Assert that at least one of messages in queue contains string
     * <p><b>wait for first message</b>
     *
     * @param queue        queue name
     * @param expectedPart expected string part
     * @throws AssertionError        on assert fail
     * @throws RabbitHelperException on other RabbitMQ errors
     */
    void seeMessagesContainText(String queue, String expectedPart);


}

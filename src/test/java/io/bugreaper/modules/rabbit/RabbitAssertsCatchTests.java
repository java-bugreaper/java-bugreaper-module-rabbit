package io.bugreaper.modules.rabbit;

import org.awaitility.core.ConditionTimeoutException;
import org.hamcrest.MatcherAssert;
import org.hamcrest.core.StringContains;
import org.junit.jupiter.api.Test;
import testcontainers.RabbitMqSetup;

import static org.junit.jupiter.api.Assertions.assertThrows;


class RabbitAssertsCatchTests {

    private final Rabbit rabbit = RabbitMqSetup.getInstance().getRabbit().withMaxConsumeMessages(1).withAwaitMs(300);


    @Test
    void seeQueueIsNotEmpty_failedTest() {

        final String queue = "count_assert_1";
        rabbit.declareQueue(queue);

        Throwable exception = assertThrows(ConditionTimeoutException.class, () ->
                rabbit.seeQueueIsNotEmpty(queue));

        MatcherAssert.assertThat(
                "Exception on seeQueueIsNotEmpty",
                exception.getMessage(),
                StringContains.containsString("Queue <count_assert_1> expected to be not empty but contains no messages ==> expected: not equal but was: <0> within 300 milliseconds"));
    }

    @Test
    void seeQueueIsEmpty_failedTest() {

        final String queue = "count_assert_2";
        rabbit.declareQueue(queue);
        rabbit.pushToQueue(queue, "test");

        Throwable exception = assertThrows(AssertionError.class, () ->
                rabbit.seeQueueIsEmpty(queue));

        MatcherAssert.assertThat(
                "Exception on seeQueueIsEmpty",
                exception.getMessage(),
                StringContains.containsString("Queue <count_assert_2> expected to be empty but contains messages ==> expected: <0> but was: <1>"));
    }

    @Test
    void assertCountInQueue_failedTest() {

        final String queue = "count_assert_3";
        rabbit.declareQueue(queue);
        rabbit.pushToQueue(queue, "test");

        Throwable exception = assertThrows(ConditionTimeoutException.class, () ->
                rabbit.seeCountMessagesInQueueExactly(queue, 2));

        MatcherAssert.assertThat(
                "Exception on seeQueueIsEmpty",
                exception.getMessage(),
                StringContains.containsString("Count messages from Queue <count_assert_3> expected to be 2 ==> expected: <2> but was: <1> within 300 milliseconds"));
    }

    @Test
    void testGrabFromEmptyQueue() {

        final String queue = "empty-queue";
        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);


        Throwable exception = assertThrows(ConditionTimeoutException.class, () ->
                rabbit.seeCountMessagesInQueueExactly(queue, 2));

        MatcherAssert.assertThat(
                "Exception on seeQueueIsEmpty",
                exception.getMessage(),
                StringContains.containsString("Count messages from Queue <empty-queue> expected to be 2 ==> expected: <2> but was: <0> within 300 milliseconds"));
    }

}

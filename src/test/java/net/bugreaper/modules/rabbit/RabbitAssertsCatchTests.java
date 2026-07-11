package net.bugreaper.modules.rabbit;

import org.awaitility.core.ConditionTimeoutException;
import org.hamcrest.MatcherAssert;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import testcontainers.RabbitMqContainerSetup;

import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;


@SuppressWarnings("java:S5778")
@Isolated
class RabbitAssertsCatchTests extends RabbitMqContainerSetup {

    private final Rabbit rabbit = getRabbit().setMaxConsumeMessages(1).setAwaitMs(300);


    @Test
    void seeQueueIsNotEmpty_failedTest() {

        final String queue = "count_assert_1";
        rabbit.declareQueue(queue);

        Throwable exception = assertThrows(AssertionError.class, () ->
                rabbit.withAwaitMs(200).seeQueueIsNotEmpty(queue));

        MatcherAssert.assertThat(
                exception.getMessage(),
                is("Queue <count_assert_1> expected to be not empty but has no messages within 200 milliseconds"));

        Throwable exception2 = assertThrows(AssertionError.class, () ->
                rabbit.seeQueueIsNotEmpty(queue));

        MatcherAssert.assertThat(
                exception2.getMessage(),
                is("Queue <count_assert_1> expected to be not empty but has no messages within 300 milliseconds"));
    }

    @Test
    void seeQueueIsEmpty_failedTest() {

        final String queue = "count_assert_2";
        rabbit.declareQueue(queue);
        rabbit.pushToQueue(queue, "test");

        Throwable exception = assertThrows(AssertionError.class, () ->
                rabbit.withAwaitMs(400). seeQueueIsEmpty(queue));

        MatcherAssert.assertThat(
                exception.getMessage(),
                is("Queue <count_assert_2> expected to be empty but has <1> messages within 400 milliseconds"));

        Throwable exception2 = assertThrows(AssertionError.class, () ->
                rabbit.seeQueueIsEmpty(queue));

        MatcherAssert.assertThat(
                exception2.getMessage(),
                is("Queue <count_assert_2> expected to be empty but has <1> messages within 300 milliseconds"));
    }

    @Test
    void assertCountInQueue_failedTest() {

        final String queue = "count_assert_3";
        rabbit.declareQueue(queue);
        rabbit.pushToQueue(queue, "test");

        Throwable exception = assertThrows(AssertionError.class, () ->
                rabbit.withAwaitMs(200).seeQueueMessageCountIsExactly(queue, 2));

        MatcherAssert.assertThat(
                "Exception on seeQueueIsEmpty",
                exception.getMessage(),
                is("Count messages from queue <count_assert_3> expected to be EXACTLY <2> but got <1> within 200 milliseconds"));

        Throwable exception2 = assertThrows(AssertionError.class, () ->
                rabbit.seeQueueMessageCountIsExactly(queue, 2));

        MatcherAssert.assertThat(
                "Exception on seeQueueIsEmpty",
                exception2.getMessage(),
                is("Count messages from queue <count_assert_3> expected to be EXACTLY <2> but got <1> within 300 milliseconds"));
    }

    @Test
    void testGrabFromEmptyQueue() {

        final String queue = "empty-queue";
        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);

        Throwable exception1 = assertThrows(ConditionTimeoutException.class, () ->
                rabbit.withAwaitMs(210).grabMessagesFromQueue(queue));

        MatcherAssert.assertThat(
                "Exception on seeQueueIsEmpty",
                exception1.getMessage(),
                is("Queue <empty-queue> expected to be not empty but has no messages within 210 milliseconds"));

        Throwable exception2 = assertThrows(ConditionTimeoutException.class, () ->
                rabbit.grabMessagesFromQueue(queue));

        MatcherAssert.assertThat(
                "Exception on seeQueueIsEmpty",
                exception2.getMessage(),
                is("Queue <empty-queue> expected to be not empty but has no messages within 300 milliseconds"));
    }

}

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
                is("Expected queue 'count_assert_1' to be not empty, but got no messages within 200 milliseconds"));

        Throwable exception2 = assertThrows(AssertionError.class, () ->
                rabbit.seeQueueIsNotEmpty(queue));

        MatcherAssert.assertThat(
                exception2.getMessage(),
                is("Expected queue 'count_assert_1' to be not empty, but got no messages within 300 milliseconds"));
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
                is("Expected queue 'count_assert_2' to be empty, but got <1> messages within 400 milliseconds"));

        Throwable exception2 = assertThrows(AssertionError.class, () ->
                rabbit.seeQueueIsEmpty(queue));

        MatcherAssert.assertThat(
                exception2.getMessage(),
                is("Expected queue 'count_assert_2' to be empty, but got <1> messages within 300 milliseconds"));
    }

    @Test
    void assertCountInQueue_failedTest() {

        final String queue = "count_assert_3";
        rabbit.declareQueue(queue);
        rabbit.pushToQueue(queue, "test");

        Throwable exception = assertThrows(AssertionError.class, () ->
                rabbit.withAwaitMs(200).seeMessagesCountInQueueExactly(queue, 2));

        MatcherAssert.assertThat(
                "Exception on seeQueueIsEmpty",
                exception.getMessage(),
                is("Expected EXACTLY <2> messages in queue 'count_assert_3', but got <1> within 200 milliseconds"));

        Throwable exception2 = assertThrows(AssertionError.class, () ->
                rabbit.seeMessagesCountInQueueExactly(queue, 2));

        MatcherAssert.assertThat(
                "Exception on seeQueueIsEmpty",
                exception2.getMessage(),
                is("Expected EXACTLY <2> messages in queue 'count_assert_3', but got <1> within 300 milliseconds"));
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
                is("No messages were received from queue 'empty-queue' within 210 milliseconds"));

        Throwable exception2 = assertThrows(ConditionTimeoutException.class, () ->
                rabbit.grabMessagesFromQueue(queue));

        MatcherAssert.assertThat(
                "Exception on seeQueueIsEmpty",
                exception2.getMessage(),
                is("No messages were received from queue 'empty-queue' within 300 milliseconds"));
    }

}

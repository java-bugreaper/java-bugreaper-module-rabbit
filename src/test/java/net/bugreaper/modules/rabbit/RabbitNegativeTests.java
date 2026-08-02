package net.bugreaper.modules.rabbit;

import net.bugreaper.modules.rabbit.exceptions.RabbitHelperException;
import org.awaitility.core.ConditionTimeoutException;
import org.hamcrest.MatcherAssert;
import org.hamcrest.core.StringContains;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import testcontainers.RabbitMqContainerSetup;

import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.testcontainers.utility.Base58.randomString;


@Isolated
class RabbitNegativeTests extends RabbitMqContainerSetup {

    private final Rabbit rabbit = getRabbit();

    @Test
    void tryDeclareLongQueue() {

        final String queue = randomString(256);

        Throwable exception = assertThrows(RabbitHelperException.class, () ->
                rabbit.declareQueue(queue));

        MatcherAssert.assertThat(
                exception.getMessage(),
                StringContains.containsString("Failed to declare queue:"));
    }

    @Test
    void tryPurgeAbsentQueue() {

        final String queue = "ABSENT_QUEUE";

        Throwable exception = assertThrows(RabbitHelperException.class, () ->
                rabbit.purgeQueue(queue));

        assertEquals("Failed to purge queue: 'ABSENT_QUEUE'",
                exception.getMessage(),
                "Exception on purge absent queue error");
    }

    @Test
    void connectionErrorTest() {
        final Rabbit rabbitBroken = new Rabbit("someHost", 999, "us", "pa");

        Throwable exception = assertThrows(RabbitHelperException.class, () ->
                rabbitBroken.declareQueue("test"));

        assertEquals("Failed to declare queue: 'test'",
                exception.getMessage());

        assertEquals("RabbitMq connection error",
                exception.getCause().getMessage());
    }

    @Test
    void tryGrabMessageButCountIsZero() {

        final String queue = "grab_empty";
        rabbit.declareQueue(queue);

        Throwable exception = assertThrows(ConditionTimeoutException.class, () ->
                rabbit.grabMessagesFromQueue(queue));

        MatcherAssert.assertThat(
                "Exception on grab message from empty queue",
                exception.getMessage(),
                is("No messages were received from queue 'grab_empty' within 2 seconds"));
    }

    @Test
    void tryGrabMessageFromMotExistingQueue() {

        final String queue = "not_exist";

        Throwable exception = assertThrows(RabbitHelperException.class, () ->
                rabbit.grabMessagesFromQueue(queue));

        assertEquals("Failed to interact with queue: 'not_exist'",
                exception.getMessage(),
                "Exception on grab message from not existing queue");
    }

    @Test
    void tryBindQueueToDeletedExchange() {

        final String queue = "bind_queue_1";
        final String exchange = "bind_ex_1";
        rabbit.deleteExchange(exchange);
        rabbit.declareExchange("bind_ex_1", "direct");
        rabbit.declareExchange("bind_ex_1", "direct");
        rabbit.deleteExchange(exchange);
        rabbit.declareQueue(queue);

        Throwable exception = assertThrows(RabbitHelperException.class, () ->
                rabbit.bindQueue(queue, exchange, "test_key"));

        assertEquals("Failed to bind queue: 'bind_queue_1'",
                exception.getMessage(),
                "Exception on grab message from empty queue");
    }

    @Test
    void tryToCountMessagesFromDeletedQueue() {

        final String queue = "deleted_queue";

        rabbit.declareQueue(queue);
        rabbit.declareQueue(queue);

        rabbit.deleteQueue(queue);
        rabbit.deleteQueue(queue);

        Throwable exception = assertThrows(RabbitHelperException.class, () ->
                rabbit.getMessagesCountInQueue(queue));

        assertEquals("Failed to interact with queue: 'deleted_queue'",
                exception.getMessage(),
                "Exception on get from deleted queue");
    }

    @Test
    void tryDeclareExchangeException() {

        final String exchange = "wrong_exception";

        Throwable exception = assertThrows(RabbitHelperException.class, () ->
                rabbit.declareExchange(exchange, "wrong"));

        assertEquals("Failed to declare exchange: 'wrong_exception'",
                exception.getMessage(),
                "Exception on declare Exchange error");
    }

    @Test
    void pushToNotExistingExchangeTests() {

        final String exchange = "Exchange_222";
        final String key1 = "r_key_1";

        Throwable exception = assertThrows(RabbitHelperException.class, () ->
                rabbit.pushToExchange(exchange, key1,"test_message"));

        MatcherAssert.assertThat(
                exception.getMessage(),
                StringContains.containsString("no exchange 'Exchange_222'"));
    }

}

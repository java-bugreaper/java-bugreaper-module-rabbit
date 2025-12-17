package net.bugreaper.modules.rabbit;

import org.junit.jupiter.api.Test;
import testcontainers.RabbitMqSetup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;


class RabbitConfigureValidationTests {


    private final Rabbit rabbit = RabbitMqSetup.getInstance().getRabbit();


    @Test
    void configMaxMessagesReadTest() {

        Throwable exception = assertThrows(IllegalArgumentException.class, () ->
                rabbit.withMaxConsumeMessages(0));

        assertEquals(
                "maxMessages too small (can`t bee less 1)",
                exception.getMessage(),
                "Error on config .withMaxMessagesRead validation");
    }

    @Test
    void configAwaitMsTest() {

        Throwable exception = assertThrows(IllegalArgumentException.class, () ->
                rabbit.withAwaitMs(199));

        assertEquals(
                "awaitMs too small (can`t bee less 200ms)",
                exception.getMessage(),
                "Error on config .withAwaitMs validation");
    }

    @Test
    void configMaxConsumeMessagesTest() {

        Throwable exception = assertThrows(IllegalArgumentException.class, () ->
                rabbit.withMaxConsumeMessages(0));

        assertEquals(
                "maxMessages too small (can`t bee less 1)",
                exception.getMessage(),
                "Error on config .withMaxConsumeMessages validation");
    }

    @Test
    void configConsumerTimeoutMsTest() {

        Throwable exception = assertThrows(IllegalArgumentException.class, () ->
                rabbit.withConsumerTimeoutMs(0));

        assertEquals(
                "consumerTimeoutMs too small (can`t bee less 1ms)",
                exception.getMessage(),
                "Error on config .withConsumerTimeoutMs validation");
    }

}

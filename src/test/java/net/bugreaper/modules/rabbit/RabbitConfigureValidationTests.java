package net.bugreaper.modules.rabbit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import testcontainers.RabbitMqSetup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;


@Isolated
class RabbitConfigureValidationTests {


    private final Rabbit rabbit = RabbitMqSetup.getInstance().getRabbit();


    @Test
    void configMaxMessagesReadTest() {

        Throwable exception = assertThrows(IllegalArgumentException.class, () ->
                rabbit.setMaxConsumeMessages(0));

        assertEquals(
                "maxMessages too small (can`t bee less 1)",
                exception.getMessage(),
                "Error on config .withMaxMessagesRead validation");
    }

    @Test
    void configAwaitMsTest() {

        Throwable exception = assertThrows(IllegalArgumentException.class, () ->
                rabbit.setAwaitMs(199));

        assertEquals(
                "awaitMs too small (can`t bee less 200ms)",
                exception.getMessage(),
                "Error on config .setAwaitMs validation");
    }

    @Test
    void configMaxConsumeMessagesTest() {

        Throwable exception = assertThrows(IllegalArgumentException.class, () ->
                rabbit.setMaxConsumeMessages(0));

        assertEquals(
                "maxMessages too small (can`t bee less 1)",
                exception.getMessage(),
                "Error on config .setMaxConsumeMessages validation");
    }

    @Test
    void configConsumerTimeoutMsTest() {

        Throwable exception = assertThrows(IllegalArgumentException.class, () ->
                rabbit.setConsumerTimeoutMs(0));

        assertEquals(
                "consumerTimeoutMs too small (can`t bee less 1ms)",
                exception.getMessage(),
                "Error on config .setConsumerTimeoutMs validation");
    }

}

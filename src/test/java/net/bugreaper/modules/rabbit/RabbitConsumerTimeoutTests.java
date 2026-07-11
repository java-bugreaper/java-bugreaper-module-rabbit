package net.bugreaper.modules.rabbit;

import net.bugreaper.modules.rabbit.exceptions.RabbitHelperException;
import org.hamcrest.MatcherAssert;
import org.hamcrest.core.StringContains;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import testcontainers.RabbitMqContainerSetup;

import static org.junit.jupiter.api.Assertions.assertThrows;


@Isolated
class RabbitConsumerTimeoutTests extends RabbitMqContainerSetup {

    private final Rabbit rabbit = getRabbit().setConsumerTimeoutMs(2).setMaxConsumeMessages(100);


    @Test
    void consumerTimeoutTest() {

        final String queue = "count_time";
        rabbit.declareQueue(queue);

        for (int i = 0; i < 100; i++) {
            rabbit.pushToQueue(queue, "test");
        }

        Throwable exception = assertThrows(RabbitHelperException.class, () ->
                rabbit.grabMessagesFromQueue(queue));

        MatcherAssert.assertThat(
                "Exception on grab queue by consumer timeout",
                exception.getMessage(),
                StringContains.containsString("Consuming stopped, time limit reached: 2 milliseconds (use setConsumerTimeoutMs if need)"));
    }

}

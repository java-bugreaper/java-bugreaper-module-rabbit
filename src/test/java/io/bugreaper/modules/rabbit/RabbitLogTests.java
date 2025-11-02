package io.bugreaper.modules.rabbit;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import helpers.MemoryAppender;
import org.hamcrest.core.StringContains;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import testcontainers.RabbitMqSetup;

import static io.bugreaper.core.assertable.stringlist.ListOperators.elementsCountInList;

import static org.hamcrest.MatcherAssert.assertThat;


class RabbitLogTests {

    private static final MemoryAppender memoryAppender = new MemoryAppender();
    private static final  String LOGGER_NAME = "bugreaper-module-rabbit";

    private final Rabbit rabbit = RabbitMqSetup.getInstance().getRabbit();


    @Test
    void testCountConsumedMessagesLog() {

        Logger logger = (Logger) LoggerFactory.getLogger(LOGGER_NAME);
        logger.setLevel(Level.INFO);
        logger.addAppender(memoryAppender);

        memoryAppender.setContext((LoggerContext) LoggerFactory.getILoggerFactory());
        memoryAppender.start();

        String queue = "some_log_queue";


        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);
        rabbit.pushToQueue(queue, "test_message");
        rabbit.pushToQueue(queue, "test_message2");
        rabbit.pushToQueue(queue, "test_message3");

        rabbit.grabMessagesFromQueue(queue)
                .testInLIst(elementsCountInList(3));

        String expectedLog = String.format("Messages consumed from queue <%s>: %d", queue, 3);

        assertThat(
                "Check consumed queue count INFO",
                memoryAppender.getLoggedEvents().toString(),
                StringContains.containsString(expectedLog));
    }

    @Test
    void testCountReadMessagesLog() {

        Logger logger = (Logger) LoggerFactory.getLogger(LOGGER_NAME);
        logger.setLevel(Level.INFO);
        logger.addAppender(memoryAppender);

        memoryAppender.setContext((LoggerContext) LoggerFactory.getILoggerFactory());
        memoryAppender.start();

        String queue = "some_log_queue2";


        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);
        rabbit.pushToQueue(queue, "test_message");
        rabbit.pushToQueue(queue, "test_message2");

        rabbit.readMessagesFromQueue(queue)
                .testInLIst(elementsCountInList(2));

        String expectedLog = String.format("Messages read from queue <%s>: %d", queue, 2);

        assertThat(
                "Check consumed queue count INFO",
                memoryAppender.getLoggedEvents().toString(),
                StringContains.containsString(expectedLog));
    }


}

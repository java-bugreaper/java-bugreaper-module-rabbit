package net.bugreaper.modules.rabbit;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import helpers.MemoryAppender;
import org.hamcrest.core.StringContains;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import testcontainers.RabbitMqSetup;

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
                .seeListHasExactlyCount(3);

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
                .seeListHasExactlyCount(2);

        String expectedLog = String.format("Messages read from queue <%s>: %d", queue, 2);

        assertThat(
                "Check consumed queue count INFO",
                memoryAppender.getLoggedEvents().toString(),
                StringContains.containsString(expectedLog));
    }

    @Test
    void testWarningLogOnMessageLimit() {

        Rabbit rabbitOne = rabbit.setMaxConsumeMessages(1);

        Logger logger = (Logger) LoggerFactory.getLogger(LOGGER_NAME);
        logger.setLevel(Level.WARN);
        logger.addAppender(memoryAppender);

        memoryAppender.setContext((LoggerContext) LoggerFactory.getILoggerFactory());
        memoryAppender.start();

        final String queue = "test_max_message_log";
        rabbitOne.declareQueue(queue);
        rabbitOne.pushToQueue(queue, "dummy1");
        rabbitOne.pushToQueue(queue, "dummy2");

        rabbitOne.grabMessagesFromQueue(queue)
                .seeListHasExactlyCount(1);

        String expectedLog = String.format("""
                    Count of messages in queue <%s>: more than maxMessages(%d) in config
                    only last messages will be consumed (can be changed by .setMaxConsumeMessages(int) or config 'max-consumed-messages')""", queue, 1);

        assertThat(
                "Check consumed count WARN",
                memoryAppender.getLoggedEvents().toString(),
                StringContains.containsString(expectedLog));
    }
}

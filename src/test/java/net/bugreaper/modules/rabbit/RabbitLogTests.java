package net.bugreaper.modules.rabbit;

import ch.qos.logback.classic.Level;
import net.bugreaper.core.utils.LogWatcher;
import org.hamcrest.MatcherAssert;
import org.hamcrest.core.StringContains;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import testcontainers.RabbitMqContainerSetup;

import static org.junit.jupiter.api.Assertions.assertEquals;


@Isolated
class RabbitLogTests extends RabbitMqContainerSetup {

    private LogWatcher logWatcher;
    @BeforeEach
    void setup() {
        logWatcher = new LogWatcher("bugreaper-module-rabbit", Level.DEBUG);
    }

    @AfterEach
    void tearDown() {
        logWatcher.detach();
    }


    private final Rabbit rabbit = getRabbit();


    @Test
    void testCountConsumedMessagesLog() {

        String queue = "some_log_queue";

        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);


        rabbit.pushToQueue(queue, "test_message");
        rabbit.pushToQueue(queue, "test_message2");

        rabbit.grabMessagesFromQueue(queue)
                .seeListHasExactlyCount(2);

        assertEquals(
                String.format("""
                [[INFO] Messages consumed from queue '%s': %d]""", queue, 2),
                logWatcher.getLoggedEvents(Level.INFO).toString());

        MatcherAssert.assertThat(
                "reversed list",
                logWatcher.getLoggedEvents(Level.DEBUG).toString(),
                StringContains.containsString("""
                        List of messages: [
                        test_message2
                        
                        -----------
                        
                        test_message
                        ]"""));
    }

    @Test
    void testCountReadMessagesLog() {

        // setConsumerTimeoutMs ignored in readMessagesFromQueue
        Rabbit rabbitOne = rabbit.setMaxConsumeMessages(1).setConsumerTimeoutMs(1);

        String queue = "some_log_queue2";


        rabbitOne.declareQueue(queue);
        rabbitOne.purgeQueue(queue);
        rabbitOne.pushToQueue(queue, "test_message");
        rabbitOne.pushToQueue(queue, "test_message2");

        rabbitOne.readMessagesFromQueue(queue)
                .seeListHasExactlyCount(2);

        assertEquals(
                String.format("""
                [[INFO] Messages read from queue '%s': %d]""", queue, 2),
                logWatcher.getLoggedEvents(Level.INFO).toString());

        MatcherAssert.assertThat(
                "reversed full list",
                logWatcher.getLoggedEvents(Level.DEBUG).toString(),
                StringContains.containsString("""
                        List of messages: [
                        test_message2
                        
                        -----------
                        
                        test_message
                        ]"""));
    }

    @Test
    void testWarningLogOnMessageLimit() {

        Rabbit rabbitOne = rabbit.setMaxConsumeMessages(2);

        final String queue = "test_max_message_log";
        rabbitOne.declareQueue(queue);
        rabbitOne.pushToQueue(queue, "dummy1");
        rabbitOne.pushToQueue(queue, "dummy2");
        rabbitOne.pushToQueue(queue, "dummy3");

        rabbitOne.grabMessagesFromQueue(queue)
                .seeListHasExactlyCount(2)
                .seeListAnyEquals("dummy2")
                .seeListAnyEquals("dummy3");

        assertEquals(
                String.format("""
                [[WARN] Queue '%s' contains <3> messages, which exceeds the configured maxMessages(2).
                Only the latest messages will be consumed. Change the limit using .setMaxConsumeMessages(int) or the 'max-consumed-messages' configuration.]""",
                        queue),
                logWatcher.getLoggedEvents(Level.WARN).toString());

        assertEquals(
                String.format("""
                [[INFO] Messages consumed from queue '%s': %d]""", queue, 2),
                logWatcher.getLoggedEvents(Level.INFO).toString());

        MatcherAssert.assertThat(
                "reversed list",
                logWatcher.getLoggedEvents(Level.DEBUG).toString(),
                StringContains.containsString("""
                        List of messages: [
                        dummy3
                        
                        -----------
                        
                        dummy2
                        ]"""));
    }


    @Test
    void testCountReadMessagesLogNoReverse() {

        // setConsumerTimeoutMs ignored in readMessagesFromQueue
        Rabbit rabbitOne = rabbit.setMaxConsumeMessages(1).setReverseMessages(false);

        String queue = "some_log_queue2";


        rabbitOne.declareQueue(queue);
        rabbitOne.purgeQueue(queue);
        rabbitOne.pushToQueue(queue, "test_message");
        rabbitOne.pushToQueue(queue, "test_message2");

        rabbitOne.readMessagesFromQueue(queue)
                .seeListHasExactlyCount(2);

        assertEquals(
                String.format("""
                [[INFO] Messages read from queue '%s': %d]""", queue, 2),
                logWatcher.getLoggedEvents(Level.INFO).toString());

        MatcherAssert.assertThat(
                logWatcher.getLoggedEvents(Level.DEBUG).toString(),
                StringContains.containsString("""
                        List of messages: [
                        test_message
                        
                        -----------
                        
                        test_message2
                        ]"""));
    }

    @Test
    void testWarningLogOnMessageLimitNoReverse() {

        Rabbit rabbitOne = rabbit.setMaxConsumeMessages(2).setReverseMessages(false);

        final String queue = "test_max_message_log";
        rabbitOne.declareQueue(queue);
        rabbitOne.pushToQueue(queue, "dummy1");
        rabbitOne.pushToQueue(queue, "dummy2");
        rabbitOne.pushToQueue(queue, "dummy3");

        rabbitOne.grabMessagesFromQueue(queue)
                .seeListHasExactlyCount(2)
                .seeListAnyEquals("dummy2")
                .seeListAnyEquals("dummy3");


        assertEquals(
                String.format("""
                [[INFO] Messages consumed from queue '%s': %d]""", queue, 2),
                logWatcher.getLoggedEvents(Level.INFO).toString());

        MatcherAssert.assertThat(
                logWatcher.getLoggedEvents(Level.DEBUG).toString(),
                StringContains.containsString("""
                        List of messages: [
                        dummy2
                        
                        -----------
                        
                        dummy3
                        ]"""));
    }
}

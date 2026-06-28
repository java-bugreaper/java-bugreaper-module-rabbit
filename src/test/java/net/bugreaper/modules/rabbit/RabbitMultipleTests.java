package net.bugreaper.modules.rabbit;

import com.fasterxml.jackson.databind.JsonNode;
import net.bugreaper.core.utils.AllureAssert;
import net.bugreaper.core.utils.AllureResultLoader;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.parallel.Isolated;
import testcontainers.RabbitMqSetup;
import java.nio.file.Path;

import static org.hamcrest.Matchers.*;


@SuppressWarnings("squid:S2699")
@Isolated
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class RabbitMultipleTests {

    private final RabbitMqSetup setup = RabbitMqSetup.getInstance();
    private final Rabbit rabbit = setup.getRabbit().setAwaitMs(3000);

    @Test
    void testStringMatchers() {

        final String queue = "test_queue_matchers";
        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);


        rabbit.pushToQueue(queue, "test_message1");
        rabbit.pushToQueue(queue, "test_message2");

        rabbit.grabMessagesFromQueue(queue)
                .seeListAnyEquals("test_message2")
                .seeListAnyContains("test_")
                .seeListAnyMatcher(is("test_message1"))
                .seeListAnyMatcher(matchesRegex("...._message."))
                .seeListAnyMatcher(startsWithIgnoringCase("TEST"))
                .seeListAnyMatcher(stringContainsInOrder("test", "message"))
                .seeListAnyMatcher(containsString("test_message"));
    }

    @Test
    void testJsonEqualsTwoTimesInOneTestDirectAndFileAndOneMessageIsBroken() {
        Rabbit rabbitTree = rabbit.setMaxConsumeMessages(3);

        final String queue = "test_json_1";
        rabbitTree.declareQueue(queue);
        rabbitTree.purgeQueue(queue);


        rabbitTree.pushToQueue(queue, """
                {"status": 11}""");
        rabbitTree.pushToQueue(queue, """
                broken""");
        rabbitTree.pushToQueue(queue, """
                {"status": 12}""");
        rabbitTree.pushToQueue(queue, """
                {"status": 13}""");

        rabbitTree.seeMessagesHaveEqualJson(queue, """
                {"status": 13}""");


        rabbitTree.pushToQueue(queue, """
                {"status": 14}""");
        rabbitTree.pushToQueue(queue, """
                not test""");

        rabbitTree.grabMessagesFromQueue(queue)
                .seeListAnyContainsJson(Path.of("testdata/json_14.json"));
    }

    @Test
    void testJsonContains() {

        final String queue = "test_json_2";
        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);

        rabbit.pushToQueue(queue, """
                {"status": 11, "test": 1}""");
        rabbit.pushToQueue(queue, """
                {"status": 12, "test": 1}""");
        rabbit.pushToQueue(queue, """
                {"status": 13, "test": 1}""");

        rabbit.grabMessagesFromQueue(queue)
                .seeListAnyContainsJson(Path.of("testdata/json_13.json"));

    }

    @Test
    void testCountPushCount() {

        final String queue = "test_count";
        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);

        rabbit.pushToQueue(queue, "1");
        rabbit.pushToQueue(queue, "2");

        rabbit.seeQueueMessageCountIsExactly(queue, 2);

        rabbit.pushToQueue(queue, "3");

        rabbit.seeQueueMessageCountIsExactly(queue, 3);

    }

    @Test
    void testCountGrabCount() {

        final String queue = "test_count";
        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);

        rabbit.pushToQueue(queue, "1");
        rabbit.pushToQueue(queue, "2");

        rabbit.grabMessagesFromQueue(queue)
                .seeListHasExactlyCount(2);

        rabbit.pushToQueue(queue, "3");

        rabbit.seeQueueMessageCountIsExactly(queue, 1);

    }

    @Test
    void testJsonSchema() {

        final String queue = "test_jsonSchema_1";
        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);

        rabbit.pushToQueue(queue, """
                {"status": 11, "test": 1}""");
        //valid
        rabbit.pushToQueue(queue, """
                {"status": "12"}""");
        rabbit.pushToQueue(queue, """
                {"status": 13, "test": 1}""");

        rabbit.grabMessagesFromQueue(queue)
                .seeListAnyJsonMatchSchema("""
            {
                "type": "object",
                "properties": {
                     "status": {
                     "type": "string"
                     }
                },
                "additionalProperties": false
            }""");
    }

    @Test
    void testisJsonType() {

        final String queue = "test_jsonSchema_1";
        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);

        rabbit.pushToQueue(queue, "test");
        rabbit.pushToQueue(queue, """
                {"status": 11, "test": 1}""");

        rabbit.grabMessagesFromQueue(queue)
                .seeListAnyJsonType();
    }

    @Test
    void testReadFromQueue() {
        Rabbit rabbitOne = rabbit.setMaxConsumeMessages(1);

        final String queue = "test_read";
        rabbitOne.declareQueue(queue);
        rabbitOne.pushToQueue(queue, "dummy1");
        rabbitOne.pushToQueue(queue, "dummy2");

        rabbitOne.readMessagesFromQueue(queue)
                .seeListHasExactlyCount(2);

        rabbitOne.readMessagesFromQueue(queue)
                .seeListHasExactlyCount(2)
                .seeListAnyEquals("dummy1")
                .seeListAnyEquals("dummy2");
    }

    @Test
    @Order(1)
    void testGrabFromQueueOnlyLatAndCleanQueue() {
        Rabbit rabbitOne = rabbit.setMaxConsumeMessages(1);

        final String queue = "test_read2";
        rabbitOne.declareQueue(queue);
        rabbitOne.pushToQueue(queue, "dummy1");
        rabbitOne.pushToQueue(queue, "dummy2");

        rabbitOne.grabMessagesFromQueue(queue)
                .seeListHasExactlyCount(1)
                .seeListAnyEquals("dummy2");

        rabbitOne.seeQueueIsEmpty(queue);
    }

    @Test
    @Order(2)
    void allureForListCheck() {
        JsonNode result = AllureResultLoader.loadByTestName("testGrabFromQueueOnlyLatAndCleanQueue");

        AllureAssert.assertThat(result)
                .hasStep("(Rabbit) Declare Queue: <test_read2>")

                .hasStep("(Rabbit) Push message to Queue: <test_read2>")
                .hasAttachment("message", "dummy1")

                .hasStep("(Rabbit)[ASSERT] Queue: <test_read2> is empty");
    }

    @Test
    void testJsonSchemaFromFile() {

        final String queue = "test_jsonSchema_1";
        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);
        rabbit.pushToQueue(queue, "dummy");
        rabbit.pushToQueue(queue, """
                {"status": 11, "test": 1}""");

        rabbit.grabMessagesFromQueue(queue)
                .seeListAnyJsonMatchSchema(Path.of("testdata/json_13.json"));
    }


}

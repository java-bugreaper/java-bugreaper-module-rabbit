package io.bugreaper.modules.rabbit;

import org.junit.jupiter.api.Test;
import testcontainers.RabbitMqSetup;

import java.nio.file.Path;

import static io.bugreaper.core.assertable.stringlist.ListOperators.*;
import static org.hamcrest.Matchers.*;

@SuppressWarnings("squid:S2699")
class RabbitMultipleTests {

    private final RabbitMqSetup setup = RabbitMqSetup.getInstance();
    private final Rabbit rabbit = setup.getRabbit().withAwaitMs(3000);

    @Test
    void testStringMatchers() {

        final String queue = "test_queue_matchers";
        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);


        rabbit.pushToQueue(queue, "test_message1");
        rabbit.pushToQueue(queue, "test_message2");

        rabbit.grabMessagesFromQueue(queue)
                .verifyInList(stringEqual("test_message2"))
                .verifyInList(stringContains("test_"))
                .verifyInList(stringMatchesCustom(is("test_message2")))
                .verifyInList(stringMatchesCustom(matchesRegex("...._message.")))
                .verifyInList(stringMatchesCustom(startsWithIgnoringCase("TEST")))
                .verifyInList(stringMatchesCustom(stringContainsInOrder("test", "message")))
                .verifyInList(stringMatchesCustom(containsString("test_message")));
    }

    @Test
    void testJsonEqualsTwoTimesInOneTestDirectAndFileAndOneMessageIsBroken() {
        Rabbit rabbitTree = rabbit.withMaxConsumeMessages(3);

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
                .verifyInList(jsonEqual(Path.of("testdata/json_14.json")));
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
                .verifyInList(jsonContains(Path.of("testdata/json_13.json")));

    }

    @Test
    void testCountPushCount() {

        final String queue = "test_count";
        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);

        rabbit.pushToQueue(queue, "1");
        rabbit.pushToQueue(queue, "2");

        rabbit.seeCountMessagesInQueueExactly(queue, 2);

        rabbit.pushToQueue(queue, "3");

        rabbit.seeCountMessagesInQueueExactly(queue, 3);

    }

    @Test
    void testCountGrabCount() {

        final String queue = "test_count";
        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);

        rabbit.pushToQueue(queue, "1");
        rabbit.pushToQueue(queue, "2");

        rabbit.grabMessagesFromQueue(queue)
                .verifyInList(hasExactCount(2));

        rabbit.pushToQueue(queue, "3");

        rabbit.seeCountMessagesInQueueExactly(queue, 1);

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
                .verifyInList(jsonMatchesSchema("""
            {
                "type": "object",
                "properties": {
                     "status": {
                     "type": "string"
                     }
                },
                "additionalProperties": false
            }"""));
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
                .verifyInList(isJsonType());
    }

    @Test
    void testReadFromQueue() {
        Rabbit rabbitOne = rabbit.withMaxConsumeMessages(1);

        final String queue = "test_read";
        rabbitOne.declareQueue(queue);
        rabbitOne.pushToQueue(queue, "dummy1");
        rabbitOne.pushToQueue(queue, "dummy2");

        rabbitOne.readMessagesFromQueue(queue)
                .verifyInList(hasExactCount(2));

        rabbitOne.readMessagesFromQueue(queue)
                .verifyInList(hasExactCount(2));
    }

    @Test
    void testGrabFromQueueOnlyLatAndCleanQueue() {
        Rabbit rabbitOne = rabbit.withMaxConsumeMessages(1);

        final String queue = "test_read2";
        rabbitOne.declareQueue(queue);
        rabbitOne.pushToQueue(queue, "dummy1");
        rabbitOne.pushToQueue(queue, "dummy2");

        rabbitOne.grabMessagesFromQueue(queue)
                .verifyInList(hasExactCount(1))
                .verifyInList(stringEqual("dummy2"));

        rabbitOne.seeQueueIsEmpty(queue);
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
                .verifyInList(jsonMatchesSchema(Path.of("testdata/json_13.json")));
    }


}

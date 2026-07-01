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


@SuppressWarnings("squid:S2699")
@Isolated
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class RabbitTests {

    private final RabbitMqSetup setup = RabbitMqSetup.getInstance();
    private final Rabbit rabbit = setup.getRabbit();


    @Test
    void createQueue_pushMessageToQueue_checkNotEmpty_checkCount() {

        final String queue = "test_queue_1";

        rabbit.declareQueue(queue, false, false, false, null);
        rabbit.pushToQueue(queue, "test_message");
        rabbit.seeQueueIsNotEmpty(queue);
        rabbit.seeQueueMessageCountIsExactly(queue, 1);
    }

    @Test
    void createQueue_pushMessageToQueueThanPurgeQueue_checkNotEmpty_checkCount() {

        final String queue = "test_queue_2";

        rabbit.declareQueue(queue);
        rabbit.pushToQueue(queue, "test_message");
        rabbit.purgeQueue(queue);
        rabbit.seeQueueIsEmpty(queue);
        rabbit.seeQueueMessageCountIsExactly(queue, 0);
    }

    @Test
    void createDirectExchangeCreateQueuesThanBindQueues_pushToExchange_checkNotEmpty_checkEmpty() {

        final String exchange = "Exchange_AB";
        final String queue1 = "test_queue_a";
        final String queue2 = "test_queue_b";
        final String key1 = "r_key_1";
        final String key2 = "r_key_2";

        rabbit.declareExchange(exchange, "direct");

        rabbit.declareQueue(queue1);
        rabbit.declareQueue(queue2);

        rabbit.bindQueue(queue1, exchange, key1);
        rabbit.bindQueue(queue2, exchange, key2);

        rabbit.pushToExchange(exchange, key1,"test_message");

        rabbit.seeQueueIsNotEmpty(queue1);
        rabbit.seeQueueIsEmpty(queue2);
    }


    @Test
    void createQueue_pushMessageToQueue_checkLastMessageEqual() {

        final String queue = "test_queue_message_equal";
        final String lastMessage = "My testMessageToCheckEqual";

        rabbit.declareQueue(queue);
        rabbit.pushToQueue(queue, lastMessage);

        rabbit.seeMessagesHaveEqualText(queue, lastMessage);
    }

    @Test
    void testOneQueueMultipleTimesInOne() {

        final String queue = "test_multiple_times";

        rabbit.declareQueue(queue);

        rabbit.pushToQueue(queue, "test1");
        rabbit.seeMessagesHaveEqualText(queue, "test1");

        rabbit.pushToQueue(queue, "test2");
        rabbit.seeMessagesHaveEqualText(queue, "test2");
    }

    @Test
    void createQueue_pushMessageToQueue_checkLastMessageContains() {

        final String queue = "test_queue_message_contains";
        final String lastMessage = "My testMessageToCheckContains";

        rabbit.declareQueue(queue);
        rabbit.pushToQueue(queue, lastMessage);

        rabbit.seeMessagesContainText(queue, "MessageToCheck");
    }

    @Test
    void createQueue_pushMessageToQueue_checkLastMessageContainsJson() {

        final String queue = "test_queue_message_containsJson";
        final String lastMessage = """
                {
                  "status": 11,
                  "statusName": "Something",
                  "name": "Alex"
                }""";
        final String expectedPart = """
                {
                  "status": 11,
                  "name": "Alex"
                }""";

        rabbit.declareQueue(queue);
        rabbit.pushToQueue(queue, lastMessage);

        rabbit.seeMessagesContainJson(queue, expectedPart);
    }

    @Test
    void createQueue_pushMessageToQueue_checkLastMessageIsEqualJson() {

        final String queue = "test_queue_message_equalJson";
        final String lastMessage = """
                {
                  "status": 112,
                  "statusName": "Something3",
                  "name": "AlexNew"
                }""";

        rabbit.declareQueue(queue);
        rabbit.pushToQueue(queue, lastMessage);

        rabbit.seeQueueIsNotEmpty(queue);
        rabbit.seeQueueMessageCountIsExactly(queue, 1);

        rabbit.seeMessagesHaveEqualJson(queue, lastMessage);
    }

    @Test
    @Order(1)
    void grabAndJsonContainsExtendedTest() {
        String queue = "json_1";

        rabbit.declareQueue(queue);

        rabbit.pushToQueue(queue, "dummy_message");
        rabbit.pushToQueue(queue, """
                {"id": 15, "text": "some15"}""");

        rabbit.grabMessagesFromQueue(queue)
                .seeListAnyContainsExtendedJson("""
                        {
                            "id:>": 10,
                            "text:regex": "some.*"
                        }""");
    }

    @Test
    @Order(2)
    void allureForListCheck() {
        JsonNode result = AllureResultLoader.loadByTestName("grabAndJsonContainsExtendedTest");

        AllureAssert.assertThat(result)
                .hasStep("(Rabbit) Grab messages from queue: <json_1>")
                //list reversed!
                .hasAttachment("Messages(2) list:", """
                        [
                        {"id": 15, "text": "some15"}
                        
                        -----------
                        
                        dummy_message
                        ]""")

                .hasStep("(Assert) List have JSON CONTAINS (EXTENDED) part:")
                .hasAttachment("expected json with options", """
                        {
                            "id:>": 10,
                            "text:regex": "some.*"
                        }""");
    }

}

package io.bugreaper.modules.rabbit;

import io.bugreaper.core.assertable.AssertableStringList;
import io.bugreaper.core.config.ConfigLoader;
import io.bugreaper.core.config.YamlUtils;
import io.bugreaper.modules.rabbit.interfaces.RabbitConfig;
import io.bugreaper.modules.rabbit.interfaces.RabbitInt;
import io.bugreaper.modules.rabbit.setup.RabbitAbstract;
import io.qameta.allure.Step;

import java.text.MessageFormat;
import java.util.Map;

import static java.time.Duration.ofMillis;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;


/**
 * This class consists methods that operate with RabbitMq
 *
 * <p><b>Interaction:</b>
 * <p> Exchanges:
 * {@link Rabbit#declareExchange(String, String)},
 * {@link Rabbit#deleteExchange(String)},
 * {@link Rabbit#pushToExchange(String, String, String)},
 *
 * <p> Queues:
 * {@link Rabbit#declareQueue(String)},
 * {@link Rabbit#bindQueue(String, String, String)},
 * {@link Rabbit#purgeQueue(String)},
 * {@link Rabbit#deleteQueue(String)},
 * {@link Rabbit#pushToQueue(String, String)},
 *
 * <p><b>Get data:</b>
 * {@link Rabbit#getNumberOfMessagesInQueue(String)},
 * {@link Rabbit#grabMessagesFromQueue(String)},
 * {@link Rabbit#readMessagesFromQueue(String)},
 *
 * <p><b>Asserts:</b>
 * <p>Left messages in queue:
 * {@link Rabbit#seeQueueIsEmpty(String)},
 * {@link Rabbit#seeQueueIsNotEmpty(String)},
 * {@link Rabbit#seeCountMessagesInQueueExactly(String, int)},
 * <p>Consume messages from queue:
 * {@link Rabbit#seeMessagesContainsJson(String, String)},
 * {@link Rabbit#seeMessagesHaveEqualJson(String, String)},
 * {@link Rabbit#seeMessagesContainsText(String, String)},
 * {@link Rabbit#seeMessagesHaveEqualText(String, String)}
 *
 * <p> for testing recommended clean queues before test
 * <p> grab messages limited, by default {@link RabbitAbstract#maxConsumedMessages} (grab last messages) (can be changed by {@link Rabbit#withMaxConsumeMessages(int)})
 * <p> Await for first message, by default {@link RabbitAbstract#awaitMs} (can be changed by {@link Rabbit#withAwaitMs(int)})
 *
 * @author Oleksii Betin "ambu550"
 * @since 0.0.1
 */
@SuppressWarnings("squid:S5960")
public class Rabbit extends RabbitAbstract implements RabbitInt, RabbitConfig {

    /**
     * @param host     RabbitMQ ip\host
     * @param port     RabbitMQ port
     * @param username RabbitMQ username
     * @param password RabbitMQ password
     */
    public Rabbit(String host,
                  int port,
                  String username,
                  String password) {

        super(host, port, username, password);
    }

    /**
     * Constructs a rabbit client configuration.
     *
     * <p>Loads configuration values from a YAML file.</p>
     *
     * <p><b>Default file:</b> {@code bugreaper.yml}</p>
     * <p><b>Custom file:</b> using {@code -DbugreaperEnv=test} loads {@code bugreaper-test.yml}</p>
     *
     * <p><b>Required configuration keys:</b></p>
     * <ul>
     *     <li>{@code modules.rabbit.host}</li>
     *     <li>{@code modules.rabbit.port}</li>
     *     <li>{@code modules.rabbit.username}</li>
     *     <li>{@code modules.rabbit.password}</li>
     * </ul>
     *
     * <p><b>Optional configuration keys:</b></p>
     * <ul>
     *     <li>{@code modules.rabbit.await}</li>
     *     <li>{@code modules.rabbit.max-consumed-messages}</li>
     *     <li>{@code modules.rabbit.max-consumer-timeout}</li>
     * </ul>
     *
     * <p>Missing required keys will result in configuration errors.
     * Missing optional keys will fall back to predefined defaults.</p>
     */
    public Rabbit() {
        loadFromYaml();
    }

    private void loadFromYaml() {
        Map<String, Object> rawData = ConfigLoader.loadYaml();

        //required config fields
        this.host = YamlUtils.getStringValueByPath(rawData, "modules.rabbit.host");
        this.port = YamlUtils.getIntegerValueByPath(rawData, "modules.rabbit.port");
        this.username = YamlUtils.getStringValueByPath(rawData, "modules.rabbit.username");
        this.password = YamlUtils.getStringValueByPath(rawData, "modules.rabbit.password");

        //optional config fields
        Object awaitVal = YamlUtils.getValueByPath(rawData, "modules.rabbit.await", true);
        if (awaitVal instanceof Number number) {
            withAwaitMs(number.intValue());
        }
        Object maxConsumedMessagesVal = YamlUtils.getValueByPath(rawData, "modules.rabbit.max-consumed-messages", true);
        if (maxConsumedMessagesVal instanceof Number number) {
            withMaxConsumeMessages(number.intValue());
        }
        Object consumerTimeoutMsVal = YamlUtils.getValueByPath(rawData, "modules.rabbit.max-consumer-timeout", true);
        if (consumerTimeoutMsVal instanceof Number number) {
            withConsumerTimeoutMs(number.intValue());
        }
    }

    //setters

    public Rabbit withAwaitMs(int awaitMs) {
        if (awaitMs < 200){
            throw new IllegalArgumentException("awaitMs too small (can`t bee less 200ms)");
        }
        this.awaitMs = awaitMs;
        return this;
    }

    public Rabbit withMaxConsumeMessages(int maxMessages) {
        if (maxMessages < 1){
            throw new IllegalArgumentException("maxMessages too small (can`t bee less 1)");
        }
        this.maxConsumedMessages = maxMessages;
        return this;
    }

    public Rabbit withConsumerTimeoutMs(int consumerTimeoutMs) {
        if (consumerTimeoutMs < 1){
            throw new IllegalArgumentException("consumerTimeoutMs too small (can`t bee less 1ms)");
        }
        this.consumerTimeoutMs = consumerTimeoutMs;
        return this;
    }

    //getters

    public String getConfigSummary() {
        String info = String.format("""
        %s:
            host=%s
            port=%d
            username=%s
            password=%s
            awaitMs=%d
            maxConsumedMessages=%d
            consumerTimeoutMs=%d%n""",
                this.getClass().getSimpleName(), host, port, username, password,
                awaitMs, maxConsumedMessages, consumerTimeoutMs);

        logger.info(info);
        return info;
    }


    @Step("(Rabbit) Push message to Queue: <{queue}>")
    public void pushToQueue(String queue, String message) {
        pushToQueueMethod(queue, message);
    }

    @Step("(Rabbit) Push message to Exchange: <{exchange}> with routingKey: <{routingKey}>")
    public void pushToExchange(String exchange, String routingKey, String message) {
        pushToExchangeMethod(exchange, routingKey, message);
    }

    @Step("(Rabbit)[ASSERT] Queue: <{queue}> is empty")
    public void seeQueueIsEmpty(String queue) {
        assertEquals(
                0,
                getNumberOfMessagesInQueue(queue),
                MessageFormat.format("Queue <{0}> expected to be empty but contains messages", queue));
    }

    @Step("(Rabbit)[ASSERT] Queue: <{queue}> is NOT empty")
    public void seeQueueIsNotEmpty(String queue) {
        await().with()
                .atMost(ofMillis(awaitMs)).untilAsserted(() ->
                         assertNotEquals(
                                0,
                                getNumberOfMessagesInQueue(queue),
                                MessageFormat.format("Queue <{0}> expected to be not empty but contains no messages", queue)));
    }

    @Step("(Rabbit)[ASSERT] Queue: <{queue}> contains {expectedCount} messages")
    public void seeCountMessagesInQueueExactly(String queue, int expectedCount) {

        await().with()
                .atMost(ofMillis(awaitMs)).untilAsserted(() ->
                        assertEquals(
                                expectedCount,
                                getNumberOfMessagesInQueue(queue),
                                MessageFormat.format("Count messages from Queue <{0}> expected to be {1}", queue, expectedCount)));
    }

    @Step("(Rabbit)[ASSERT] Message in Queue: <{queue}> EQUALS")
    public void seeMessagesHaveEqualText(String queue, String expectedText) {
        grabMessagesFromQueue(queue)
                .seeListAnyEquals(expectedText);
    }

    @Step("(Rabbit)[ASSERT] Message in Queue: <{queue}> CONTAINS")
    public void seeMessagesContainsText(String queue, String expectedPart) {
        grabMessagesFromQueue(queue)
                .seeListAnyContains(expectedPart);
    }

    @Step("(Rabbit)[ASSERT] Message in Queue: <{queue}> JSON EQUALS")
    public void seeMessagesHaveEqualJson(String queue, String expectedJson) {
        grabMessagesFromQueue(queue)
                .seeListAnyEqualsJson(expectedJson);
    }

    @Step("(Rabbit)[ASSERT] Message in Queue: <{queue}> JSON CONTAINS")
    public void seeMessagesContainsJson(String queue, String expectedJsonPart) {
        grabMessagesFromQueue(queue)
                .seeListAnyContainsJson(expectedJsonPart);
    }

    public int getNumberOfMessagesInQueue(String queue) {
        return getNumberOfMessagesInQueueMethod(queue);
    }

    @Step("(Rabbit)Declare Queue: <{queue}>")
    public void declareQueue(String queue) {
        declareQueueMethod(queue, false, false, false, null);
    }


    @Step("Declare Queue: <{queue}>")
    public void declareQueue(String queue, boolean durable, boolean exclusive, boolean autoDelete, Map<String, Object> arguments) {
        declareQueueMethod(queue, durable, exclusive, autoDelete, arguments);
    }

    @Step("(Rabbit) Declare Exchange: <{exchange}>")
    public void declareExchange(String exchange, String exchangeType) {
        declareExchangeMethod( exchange, exchangeType);
    }

    @Step("(Rabbit) Bind Queue: <{queue}> to Exchange: <{exchange}> by key: <{routingKey}>")
    public void bindQueue(String queue, String exchange, String routingKey) {
        bindQueueMethod(queue, exchange, routingKey);
    }

    @Step("(Rabbit) Purge Queue: <{queue}>")
    public void purgeQueue(String queue) {
        purgeQueueMethod(queue);
    }

    @Step("(Rabbit) Delete Queue: <{queue}>")
    public void deleteQueue(String queue) {
        deleteQueueMethod(queue);
    }

    @Step("(Rabbit) Delete Exchange: <{exchange}>")
    public void deleteExchange(String exchange) {
        deleteExchangeMethod(exchange);
    }

    @Step("(Rabbit) Grab messages from queue: <{queue}>")
    public AssertableStringList grabMessagesFromQueue(String queue) {
        return grabMessagesFromQueueMethod(queue);
    }

    @Step("(Rabbit) Read messages from queue: <{queue}>")
    public AssertableStringList readMessagesFromQueue(String queue) {
        return readMessagesFromQueueMethod(queue);
    }

}

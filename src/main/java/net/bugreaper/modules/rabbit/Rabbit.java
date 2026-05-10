package net.bugreaper.modules.rabbit;

import net.bugreaper.core.assertable.AssertableStringList;
import net.bugreaper.core.config.YamlUtils;
import net.bugreaper.modules.rabbit.interfaces.RabbitAsserts;
import net.bugreaper.modules.rabbit.interfaces.RabbitConfig;
import net.bugreaper.modules.rabbit.interfaces.RabbitInt;
import net.bugreaper.modules.rabbit.setup.RabbitAbstract;
import io.qameta.allure.Step;

import java.util.Map;


/**
 * This class consists methods that operate with RabbitMq
 *
 * <p>For one instance run recommended: {@code Rabbit rabbit = Rabbit.getInstance()}</p>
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
 * {@link Rabbit#getQueueMessageCount(String)},
 * {@link Rabbit#grabMessagesFromQueue(String)},
 * {@link Rabbit#readMessagesFromQueue(String)},
 *
 * <p><b>Asserts:</b>
 * <p>Left messages in queue:
 * {@link Rabbit#seeQueueIsEmpty(String)},
 * {@link Rabbit#seeQueueIsNotEmpty(String)},
 * {@link Rabbit#seeQueueMessageCountIsExactly(String, int)},
 * <p>Consume messages from queue:
 * {@link Rabbit#seeMessagesContainJson(String, String)},
 * {@link Rabbit#seeMessagesHaveEqualJson(String, String)},
 * {@link Rabbit#seeMessagesContainText(String, String)},
 * {@link Rabbit#seeMessagesHaveEqualText(String, String)}
 *
 * <p> for testing recommended clean queues before test
 * <p> grab messages limited, by default {@link RabbitAbstract#maxConsumedMessages} (grab last messages) (can be changed by {@link Rabbit#setMaxConsumeMessages(int)})
 * <p> Await for first message, by default {@link #awaitMs} (can be changed by {@link Rabbit#setAwaitMs(int)})
 *
 * @author Oleksii Betin "ambu550"
 * @since 1.0.0
 */
public class Rabbit extends RabbitAbstract implements RabbitInt, RabbitAsserts, RabbitConfig {

    private static Rabbit instance;

    /**
     * specific ms await in specific assert (configure with {@link #withAwaitMs(int)})
     */
    private final ThreadLocal<Integer> specificAwaitMs = ThreadLocal.withInitial(() -> 0);

    /**
     * default ms await in tests
     */
    protected int awaitMs = 2000;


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
     * Returns the instance of {@link Rabbit} with config builder {@link #Rabbit()}.
     * <p>
     * This implementation is thread-safe using method-level synchronization.
     *
     * @return the singleton instance of {@link Rabbit}
     */
    public static synchronized Rabbit getInstance() {
        if (instance == null) {
            instance = new Rabbit();
        }

        return instance;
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

        //required config fields
        this.host = YamlUtils.getStringValueByPath("modules.rabbit.host");
        this.port = YamlUtils.getIntegerValueByPath("modules.rabbit.port");
        this.username = YamlUtils.getStringValueByPath("modules.rabbit.username");
        this.password = YamlUtils.getStringValueByPath("modules.rabbit.password");

        //optional config fields
        Object awaitVal = YamlUtils.getValueByPath("modules.rabbit.await", true);
        if (awaitVal instanceof Number number) {
            setAwaitMs(number.intValue());
        }
        Object maxConsumedMessagesVal = YamlUtils.getValueByPath("modules.rabbit.max-consumed-messages", true);
        if (maxConsumedMessagesVal instanceof Number number) {
            setMaxConsumeMessages(number.intValue());
        }
        Object consumerTimeoutMsVal = YamlUtils.getValueByPath("modules.rabbit.max-consumer-timeout", true);
        if (consumerTimeoutMsVal instanceof Number number) {
            setConsumerTimeoutMs(number.intValue());
        }
    }

    //setters

    @Override
    public Rabbit setAwaitMs(int awaitMs) {
        if (awaitMs < 200) {
            throw new IllegalArgumentException("awaitMs too small (can`t bee less 200ms)");
        }
        this.awaitMs = awaitMs;
        return this;
    }

    @Override
    public Rabbit withAwaitMs(int specificAwaitMs) {
        if (specificAwaitMs < 200) {
            throw new IllegalArgumentException("specificAwaitMs too small (can`t bee less 200ms)");
        }
        this.specificAwaitMs.set(specificAwaitMs);
        return this;
    }

    @Override
    public Rabbit setMaxConsumeMessages(int maxMessages) {
        if (maxMessages < 1) {
            throw new IllegalArgumentException("maxMessages too small (can`t bee less 1)");
        }
        this.maxConsumedMessages = maxMessages;
        return this;
    }

    @Override
    public Rabbit setConsumerTimeoutMs(int consumerTimeoutMs) {
        if (consumerTimeoutMs < 1) {
            throw new IllegalArgumentException("consumerTimeoutMs too small (can`t bee less 1ms)");
        }
        this.consumerTimeoutMs = consumerTimeoutMs;
        return this;
    }

    //getters

    @Override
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


    @Override
    @Step("(Rabbit) Push message to Queue: <{queue}>")
    public void pushToQueue(String queue, String message) {
        pushToQueueMethod(queue, message);
    }

    @Override
    @Step("(Rabbit) Push message to Exchange: <{exchange}> with routingKey: <{routingKey}>")
    public void pushToExchange(String exchange, String routingKey, String message) {
        pushToExchangeMethod(exchange, routingKey, message);
    }

    @Override
    @Step("(Rabbit)[ASSERT] Queue: <{queue}> is empty")
    public void seeQueueIsEmpty(String queue) {
        seeQueueIsEmptyMethod(queue, await());
    }

    @Override
    @Step("(Rabbit)[ASSERT] Queue: <{queue}> is NOT empty")
    public void seeQueueIsNotEmpty(String queue) {
        seeQueueIsNotEmptyMethod(queue, await());
    }

    @Override
    @Step("(Rabbit)[ASSERT] Queue: <{queue}> contains {expectedCount} messages")
    public void seeQueueMessageCountIsExactly(String queue, int expectedCount) {
        seeQueueMessageCountIsExactlyMethod(queue,expectedCount, await());
    }

    @Override
    @Step("(Rabbit)[ASSERT] Message in Queue: <{queue}> EQUALS expected text")
    public void seeMessagesHaveEqualText(String queue, String expectedText) {
        grabMessagesFromQueue(queue)
                .seeListAnyEquals(expectedText);
    }

    @Override
    @Step("(Rabbit)[ASSERT] Message in Queue: <{queue}> CONTAINS expected text")
    public void seeMessagesContainText(String queue, String expectedPart) {
        grabMessagesFromQueue(queue)
                .seeListAnyContains(expectedPart);
    }

    @Override
    @Step("(Rabbit)[ASSERT] Message in Queue: <{queue}> EQUALS expected JSON")
    public void seeMessagesHaveEqualJson(String queue, String expectedJson) {
        grabMessagesFromQueue(queue)
                .seeListAnyEqualsJson(expectedJson);
    }

    @Override
    @Step("(Rabbit)[ASSERT] Message in Queue: <{queue}> CONTAINS expected JSON")
    public void seeMessagesContainJson(String queue, String expectedJsonPart) {
        grabMessagesFromQueue(queue)
                .seeListAnyContainsJson(expectedJsonPart);
    }

    @Override
    public int getQueueMessageCount(String queue) {
        return getNumberOfMessagesInQueueMethod(queue);
    }

    @Override
    @Step("(Rabbit) Declare Queue: <{queue}>")
    public void declareQueue(String queue) {
        declareQueueMethod(queue, false, false, false, null);
    }


    @Override
    @Step("(Rabbit) Declare Queue: <{queue}>")
    public void declareQueue(String queue, boolean durable, boolean exclusive, boolean autoDelete, Map<String, Object> arguments) {
        declareQueueMethod(queue, durable, exclusive, autoDelete, arguments);
    }

    @Override
    @Step("(Rabbit) Declare Exchange: <{exchange}>")
    public void declareExchange(String exchange, String exchangeType) {
        declareExchangeMethod(exchange, exchangeType);
    }

    @Override
    @Step("(Rabbit) Bind Queue: <{queue}> to Exchange: <{exchange}> by key: <{routingKey}>")
    public void bindQueue(String queue, String exchange, String routingKey) {
        bindQueueMethod(queue, exchange, routingKey);
    }

    @Override
    @Step("(Rabbit) Purge Queue: <{queue}>")
    public void purgeQueue(String queue) {
        purgeQueueMethod(queue);
    }

    @Override
    @Step("(Rabbit) Delete Queue: <{queue}>")
    public void deleteQueue(String queue) {
        deleteQueueMethod(queue);
    }

    @Override
    @Step("(Rabbit) Delete Exchange: <{exchange}>")
    public void deleteExchange(String exchange) {
        deleteExchangeMethod(exchange);
    }

    @Override
    @Step("(Rabbit) Grab messages from queue: <{queue}>")
    public AssertableStringList grabMessagesFromQueue(String queue) {
        return grabMessagesFromQueueMethod(queue, await());
    }

    @Override
    @Step("(Rabbit) Read messages from queue: <{queue}>")
    public AssertableStringList readMessagesFromQueue(String queue) {
        return readMessagesFromQueueMethod(queue);
    }

    // private sub-methods

    private int await() {
        if (specificAwaitMs.get() != 0) {
            int result = specificAwaitMs.get();
            specificAwaitMs.remove();
            return result;
        } else {
            return awaitMs;
        }
    }

}

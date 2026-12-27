package net.bugreaper.modules.rabbit;

import com.rabbitmq.client.ConnectionFactory;
import net.bugreaper.core.assertable.AssertableStringList;
import net.bugreaper.core.config.YamlUtils;
import net.bugreaper.modules.rabbit.interfaces.RabbitAsserts;
import net.bugreaper.modules.rabbit.interfaces.RabbitConfig;
import net.bugreaper.modules.rabbit.interfaces.RabbitInt;
import net.bugreaper.modules.rabbit.setup.RabbitAbstract;
import io.qameta.allure.Step;
import net.bugreaper.modules.rabbit.setup.RabbitFactoryParams;

import java.util.Map;
import java.util.function.Consumer;

import static net.bugreaper.core.config.ConfigurationReader.formatConfiguration;


/**
 * RabbitMQ helper that provides a common API for operating with RabbitMQ
 *
 * <p>It is recommended to use a single instance:
 * {@code Rabbit rabbit = Rabbit.getInstance();}
 * </p>
 *
 * <p>For testing, it is recommended to clean queues before each test.</p>
 *
 * <p>Consumed messages are limited by default to
 * {@link #maxConsumedMessages} (latest messages are grabbed).
 * The limit can be changed using {@link #setMaxConsumeMessages(int)}.</p>
 *
 * <p>Assertions use the default await timeout
 * {@link #awaitMs} and wait for the first message.
 * The timeout can be changed using {@link #setAwaitMs(int)} or configuration:
 * {@code modules.rabbit.await}.</p>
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
     * Creates a RabbitMQ helper with the specified connection settings.
     *
     * @param host     RabbitMQ host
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
     * Returns the shared instance of {@link RabbitFactoryParams}
     * for configuring additional {@link ConnectionFactory} parameters.
     * <p>
     * Parameters must be configured before calling {@link #getInstance()}
     * to ensure they are applied during {@link Rabbit} initialization.
     *
     * @return the shared instance of {@link RabbitFactoryParams}
     *
     * @see RabbitFactoryParams#configure(Consumer)
     * @see #getInstance()
     */
    public static RabbitFactoryParams provideParam() {
        return RabbitFactoryParams.provideParam();
    }

    /**
     * Returns the instance of {@link Rabbit} with config builder
     * {@link #Rabbit()}.
     * <p>
     * Additional {@link ConnectionFactory} parameters can be provided
     * using {@link #provideParam()} before initializing the instance.
     * <p>
     * Example:
     * <pre>{@code
     * // optional
     * Rabbit rabbit = Rabbit.provideParam()
     *         .configure(factory -> factory.setAutomaticRecoveryEnabled(true))
     *         .configure(factory -> factory.setRequestedHeartbeat(10))
     *         .getInstance();
     *
     * // basic
     * Rabbit rabbit = Rabbit.getInstance();
     * }</pre>
     * <p>
     * This implementation is thread-safe using method-level synchronization.
     *
     * @return the shared instance of {@link Rabbit}
     *
     * @see #Rabbit() config setup
     * @see #provideParam() additional ConnectionFactory configuration
     *
     * @throws IllegalArgumentException if the configuration contains invalid values
     */
    public static synchronized Rabbit getInstance() {
        if (instance == null) {
            instance = new Rabbit();
        }

        return instance;
    }

    /**
     * Resets the shared instance of {@link Rabbit}.
     * <p>
     * This method closes the existing RabbitMQ connection, if present,
     * and clears the shared instance.
     * <p>
     * Previously configured {@link ConnectionFactory} parameters are also
     * reset using {@link RabbitFactoryParams#reset()}.
     * <p>
     * This implementation is thread-safe using method-level synchronization.
     */
    public static synchronized void resetInstance() {
        if (instance != null) {
            // close existing connection if needed
            instance = null;
        }

        RabbitFactoryParams.provideParam().reset();
    }

    /**
     * Constructs a RabbitMq client using YAML configuration.
     *
     * <p>Loads configuration values from a YAML file.</p>
     *
     * <p><b>Default file:</b> {@code bugreaper.yml}</p>
     * <p><b>Custom file:</b> using {@code -DbugreaperEnv=test} loads {@code bugreaper-test.yml}</p>
     *
     * <pre>
     * modules:
     *   rabbit:
     *     host: localhost
     *     port: 5673
     *     username: guest
     *     password: admin_pass
     *     await: 300 # (optional)
     *     max-consumed-messages: 15 # (optional)
     *     max-consumer-timeout: 1000 # (optional)
     *     reverse-messages: true # (optional)
     * </pre>
     *
     * <p>Missing required keys will result in configuration errors.
     * Missing optional keys will fall back to predefined defaults.</p>
     *
     * @throws IllegalArgumentException if the configuration contains invalid values
     */
    public Rabbit() {
        loadFromYaml();
        buildConnectionFactory();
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
        Object awaitPollIntervalVal = YamlUtils.getValueByPath("modules.rabbit.await-poll-interval", true);
        if (awaitPollIntervalVal instanceof Number number) {
            this.awaitPollInterval = number.intValue();
        }
        Object maxConsumedMessagesVal = YamlUtils.getValueByPath("modules.rabbit.max-consumed-messages", true);
        if (maxConsumedMessagesVal instanceof Number number) {
            setMaxConsumeMessages(number.intValue());
        }
        Object consumerTimeoutMsVal = YamlUtils.getValueByPath("modules.rabbit.max-consumer-timeout", true);
        if (consumerTimeoutMsVal instanceof Number number) {
            setConsumerTimeoutMs(number.intValue());
        }
        Object reverseVal = YamlUtils.getValueByPath("modules.rabbit.reverse-messages", true);
        if (reverseVal instanceof Boolean reverse) {
            setReverseMessages(reverse);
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

    @Override
    public Rabbit setReverseMessages(boolean reverseMessages) {
        this.reverseMessages = reverseMessages;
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
                            awaitPollInterval=%d
                            maxConsumedMessages=%d
                            consumerTimeoutMs=%d
                            reverseMessages=%b%n""",
                this.getClass().getSimpleName(), host, port, username, password,
                awaitMs, awaitPollInterval, maxConsumedMessages, consumerTimeoutMs, reverseMessages);

        logger.info(info);
        return info;
    }

    @Override
    public String getConnectionParameters() {

        String clientInfo = "%nRabbitMQ Connection parameters:%n%s".formatted(formatConfiguration(factory));

        logger.info(clientInfo);
        return clientInfo;
    }

    // interactions & asserts


    @Override
    @Step("(Rabbit) Push message to queue: '{queue}'")
    public void pushToQueue(String queue, String message) {
        pushToQueueMethod(queue, message);
    }

    @Override
    @Step("(Rabbit) Push message to Exchange: '{exchange}' with routingKey '{routingKey}'")
    public void pushToExchange(String exchange, String routingKey, String message) {
        pushToExchangeMethod(exchange, routingKey, message);
    }

    @Override
    @Step("(Rabbit)[ASSERT] Queue: '{queue}' is empty")
    public void seeQueueIsEmpty(String queue) {
        seeQueueIsEmptyMethod(queue, await());
    }

    @Override
    @Step("(Rabbit)[ASSERT] Queue: '{queue}' is NOT empty")
    public void seeQueueIsNotEmpty(String queue) {
        seeQueueIsNotEmptyMethod(queue, await());
    }

    @Override
    @Step("(Rabbit)[ASSERT] Queue: '{queue}' contains EXACTLY <{expectedCount}> messages")
    public void seeMessagesCountInQueueExactly(String queue, int expectedCount) {
        seeQueueMessageCountIsExactlyMethod(queue,expectedCount, await());
    }

    @Override
    @Step("(Rabbit)[ASSERT] Queue: '{queue}' has a message EQUALS expected text")
    public void seeMessagesHaveEqualText(String queue, String expectedText) {
        grabMessagesFromQueue(queue)
                .seeListAnyEquals(expectedText);
    }

    @Override
    @Step("(Rabbit)[ASSERT] Queue: '{queue}' has a message CONTAINS expected text")
    public void seeMessagesContainText(String queue, String expectedPart) {
        grabMessagesFromQueue(queue)
                .seeListAnyContains(expectedPart);
    }

    @Override
    @Step("(Rabbit)[ASSERT] Queue: '{queue}' has a message EQUALS expected JSON")
    public void seeMessagesHaveEqualJson(String queue, String expectedJson) {
        grabMessagesFromQueue(queue)
                .seeListAnyEqualsJson(expectedJson);
    }

    @Override
    @Step("(Rabbit)[ASSERT] Queue: '{queue}' has a message CONTAINS expected JSON")
    public void seeMessagesContainJson(String queue, String expectedJsonPart) {
        grabMessagesFromQueue(queue)
                .seeListAnyContainsJson(expectedJsonPart);
    }

    @Override
    public int getMessagesCountInQueue(String queue) {
        return getNumberOfMessagesInQueueMethod(queue);
    }

    @Override
    @Step("(Rabbit) Declare queue: '{queue}'")
    public void declareQueue(String queue) {
        declareQueueMethod(queue, true, false, false, null);
    }


    @Override
    @Step("(Rabbit) Declare queue: '{queue}'")
    public void declareQueue(String queue, boolean durable, boolean exclusive, boolean autoDelete, Map<String, Object> arguments) {
        declareQueueMethod(queue, durable, exclusive, autoDelete, arguments);
    }

    @Override
    @Step("(Rabbit) Declare exchange: '{exchange}'")
    public void declareExchange(String exchange, String exchangeType) {
        declareExchangeMethod(exchange, exchangeType);
    }

    @Override
    @Step("(Rabbit) Bind queue: '{queue}' to exchange '{exchange}' by key '{routingKey}'")
    public void bindQueue(String queue, String exchange, String routingKey) {
        bindQueueMethod(queue, exchange, routingKey);
    }

    @Override
    @Step("(Rabbit) Purge queue: '{queue}'")
    public void purgeQueue(String queue) {
        purgeQueueMethod(queue);
    }

    @Override
    @Step("(Rabbit) Delete queue: '{queue}'")
    public void deleteQueue(String queue) {
        deleteQueueMethod(queue);
    }

    @Override
    @Step("(Rabbit) Delete exchange: '{exchange}'")
    public void deleteExchange(String exchange) {
        deleteExchangeMethod(exchange);
    }

    @Override
    @Step("(Rabbit) Grab messages from queue: '{queue}'")
    public AssertableStringList grabMessagesFromQueue(String queue) {
        return grabMessagesFromQueueMethod(queue, await());
    }

    @Override
    @Step("(Rabbit) Read messages from queue: '{queue}'")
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

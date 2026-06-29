package net.bugreaper.modules.rabbit.interfaces;

import net.bugreaper.modules.rabbit.Rabbit;

/**
 * Interface that defines helper configuration methods for helper operations.
 * Validates that all required methods are implemented.
 */
public interface RabbitConfig {

    /**
     * Configure global await for asserts with await or consumers
     *
     * @param awaitMs ms wait for first message
     * @return this instance for method chaining
     * @throws IllegalArgumentException on invalid setup
     */
    Rabbit setAwaitMs(int awaitMs);

    /**
     * Configure await for next assert (or consumer) with await (than await rollback to global)
     * global {@link #setAwaitMs(int)} will be ignored
     *
     * @param awaitMs ms await
     * @return this instance for method chaining
     * @throws IllegalArgumentException on invalid setup
     */
    Rabbit withAwaitMs(int awaitMs);


    /**
     * Overrides the maxConsumedMessages default
     * <p>Maximum number of messages consumed to list.
     * The consumer retrieves only the most recent messages up to the configured limit, discarding older messages beyond the threshold.</p>
     *
     * @param maxMessages max count of messages from end that will be consumed before break
     * @return this instance for method chaining
     * @throws IllegalArgumentException on invalid setup
     */
    Rabbit setMaxConsumeMessages(int maxMessages);

    /**
     * Overrides the consumerTimeoutMs default
     * <p>Brake consumer on time has run out</p>
     *
     * @param consumerTimeoutMs ms timeout for consumer
     * @return this instance for method chaining
     * @throws IllegalArgumentException on invalid setup
     */
    Rabbit setConsumerTimeoutMs(int consumerTimeoutMs);

    /**
     * Overrides the reverseMessages default
     * <p>Reverse consumed or read messages in list</p>
     *
     * @param reverseMessages true=reverse false=not reverse
     * @return this instance for method chaining
     */
    Rabbit setReverseMessages(boolean reverseMessages);

    /**
     * Returns and logs (at INFO level) a human-readable summary of all resolved
     * configuration values.
     * <p>
     * The summary includes values loaded from the YAML configuration file as well as
     * any fields overridden programmatically after construction. Optional fields that
     * were not present in the configuration and resolved via default values may also
     * be included.
     *
     * @return String with summary
     */
    String getConfigSummary();
}

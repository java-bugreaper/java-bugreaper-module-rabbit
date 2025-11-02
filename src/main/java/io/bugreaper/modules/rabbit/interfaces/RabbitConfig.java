package io.bugreaper.modules.rabbit.interfaces;

import io.bugreaper.modules.rabbit.Rabbit;

public interface RabbitConfig {

    /**
     * Overrides the awaitMs default
     * @param awaitMs ms wait for first message
     * @return this
     */
    Rabbit withAwaitMs(int awaitMs);

    /**
     * Overrides the maxConsumedMessages default
     * @param maxMessages max count of messages from end that will be consumed before break
     * @return this
     */
    Rabbit withMaxConsumeMessages(int maxMessages);

    /**
     * Overrides the consumerTimeoutMs default
     * @param consumerTimeoutMs ms timeout for consumer
     * @return this
     */
    Rabbit withConsumerTimeoutMs(int consumerTimeoutMs);
}

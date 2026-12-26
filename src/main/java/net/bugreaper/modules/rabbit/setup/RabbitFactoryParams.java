package net.bugreaper.modules.rabbit.setup;


import com.rabbitmq.client.ConnectionFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import net.bugreaper.modules.rabbit.Rabbit;


/**
 * Provides a fluent configuration builder for RabbitMQ {@link ConnectionFactory}
 * parameters.
 * <p>
 * This class allows configuring {@link ConnectionFactory} using
 * {@link Consumer} without implementing individual setter methods.
 * <p>
 * Configured parameters are applied to the {@link ConnectionFactory}
 * when {@link #apply(ConnectionFactory)} is called.
 * <p>
 * This implementation uses a shared instance to provide configuration
 * across all {@link Rabbit} instances.
 */
public class RabbitFactoryParams {

    private static final RabbitFactoryParams INSTANCE =
            new RabbitFactoryParams();

    private final List<Consumer<ConnectionFactory>> parameters =
            new ArrayList<>();

    private RabbitFactoryParams() {
    }

    /**
     * Returns the shared instance of {@link RabbitFactoryParams}.
     *
     * @return the shared instance of {@link RabbitFactoryParams}
     */
    public static RabbitFactoryParams provideParam() {
        return INSTANCE;
    }

    /**
     * Adds a {@link ConnectionFactory} configuration parameter.
     * <p>
     * The provided configuration is stored and applied when
     * {@link #apply(ConnectionFactory)} is called.
     * <p>
     * This method supports fluent configuration.
     *
     * @param parameter the configuration to apply to {@link ConnectionFactory}
     *
     * @return the current instance of {@link RabbitFactoryParams}
     *
     * @throws NullPointerException if {@code parameter} is {@code null}
     */
    public synchronized RabbitFactoryParams configure(
            Consumer<ConnectionFactory> parameter) {

        parameters.add(parameter);
        return this;
    }

    /**
     * Applies all configured parameters to the provided
     * {@link ConnectionFactory}.
     * <p>
     * Parameters are applied in the order in which they were configured.
     *
     * @param factory the {@link ConnectionFactory} to configure
     *
     * @throws NullPointerException if {@code factory} is {@code null}
     */
    synchronized void apply(ConnectionFactory factory) {
        parameters.forEach(parameter -> parameter.accept(factory));
    }

    /**
     * Resets the configuration parameters by removing all previously
     * configured parameters.
     * <p>
     * This method does not reset or modify an already configured
     * {@link ConnectionFactory}.
     */
    public synchronized void reset() {
        parameters.clear();
    }

    /**
     * Returns the shared instance of {@link Rabbit}.
     *
     * @return the shared instance of {@link Rabbit}
     * @see Rabbit#getInstance()
     */
    public Rabbit getInstance() {
        return Rabbit.getInstance();
    }

}
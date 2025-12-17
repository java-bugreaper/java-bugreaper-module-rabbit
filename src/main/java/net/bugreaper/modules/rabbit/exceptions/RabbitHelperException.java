package net.bugreaper.modules.rabbit.exceptions;

/**
 *  Exception for Rabbit helper
 */
public class RabbitHelperException extends RuntimeException {

    /**
     * Basic exception for Rabbit helper
     *
     * @param cause trace
     */
    public RabbitHelperException(Throwable cause) {
        super(cause);
    }

    /**
     * Basic exception for Rabbit helper
     *
     * @param message info
     * @param cause trace
     */
    public RabbitHelperException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * Basic exception for Rabbit helper
     *
     * @param message info
     */
    public RabbitHelperException(String message) {
        super(message);
    }
}

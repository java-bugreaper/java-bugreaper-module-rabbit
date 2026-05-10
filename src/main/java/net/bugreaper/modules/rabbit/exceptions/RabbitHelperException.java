package net.bugreaper.modules.rabbit.exceptions;

/**
 *  Exception for Rabbit helper
 */
public class RabbitHelperException extends RuntimeException {

    /**
     * Basic exception for Rabbit helper
     *
     * @param cause The underlying cause that triggered this exception
     */
    public RabbitHelperException(Throwable cause) {
        super(cause);
    }

    /**
     * Basic exception for Rabbit helper
     *
     * @param message A descriptive message explaining the error
     * @param cause The underlying cause that triggered this exception
     */
    public RabbitHelperException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * Basic exception for Rabbit helper
     *
     * @param message A descriptive message explaining the error
     */
    public RabbitHelperException(String message) {
        super(message);
    }
}

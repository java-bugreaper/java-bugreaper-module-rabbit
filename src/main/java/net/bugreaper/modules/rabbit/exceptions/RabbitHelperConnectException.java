package net.bugreaper.modules.rabbit.exceptions;

/**
 *  Connections exception for Rabbit helper
 */
public class RabbitHelperConnectException extends RuntimeException {

    /**
     * Basic connections exception for Rabbit helper
     *
     * @param cause The underlying cause that triggered this exception
     */
    public RabbitHelperConnectException(Throwable cause) {
        super(cause);
    }

    /**
     * Basic connections exception for Rabbit helper
     *
     * @param message A descriptive message explaining the error
     * @param cause The underlying cause that triggered this exception
     */
    public RabbitHelperConnectException(String message, Throwable cause) {
        super(message, cause);
    }

}

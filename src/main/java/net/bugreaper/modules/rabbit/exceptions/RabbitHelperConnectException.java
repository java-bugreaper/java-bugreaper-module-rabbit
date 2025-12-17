package net.bugreaper.modules.rabbit.exceptions;

/**
 *  Connections exception for Rabbit helper
 */
public class RabbitHelperConnectException extends RuntimeException {

    /**
     * Basic connections exception for Rabbit helper
     *
     * @param cause
     */
    public RabbitHelperConnectException(Throwable cause) {
        super(cause);
    }

    /**
     * Basic connections exception for Rabbit helper
     *
     * @param message
     * @param cause
     */
    public RabbitHelperConnectException(String message, Throwable cause) {
        super(message, cause);
    }

}

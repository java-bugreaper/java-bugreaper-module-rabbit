package net.bugreaper.modules.rabbit.setup;

import com.rabbitmq.client.Connection;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class RabbitAbstractShutdownHookTest {

    @Test
    void createShutdownHookHasExpectedName() {
        TestRabbit rabbit = new TestRabbit();

        Thread shutdownHook = rabbit.createShutdownHook();

        assertEquals("rabbit-connection-shutdown", shutdownHook.getName());
    }

    @Test
    void createShutdownHookClosesOpenConnection() throws Exception {
        TestRabbit rabbit = new TestRabbit();
        ConnectionSpy connection = new ConnectionSpy(true);
        setConnection(rabbit, connection.proxy());

        rabbit.createShutdownHook().run();

        assertEquals(1, connection.closeCount());
    }

    @Test
    void createShutdownHookDoesNotCloseAlreadyClosedConnection() throws Exception {
        TestRabbit rabbit = new TestRabbit();
        ConnectionSpy connection = new ConnectionSpy(false);
        setConnection(rabbit, connection.proxy());

        rabbit.createShutdownHook().run();

        assertEquals(0, connection.closeCount());
    }

    @Test
    void createShutdownHookHandlesCloseException() throws Exception {
        TestRabbit rabbit = new TestRabbit();
        ConnectionSpy connection = new ConnectionSpy(true);
        connection.throwOnClose();
        setConnection(rabbit, connection.proxy());

        rabbit.createShutdownHook().run();

        assertEquals(1, connection.closeCount());
    }

    @Test
    void createShutdownHookDoesNothingWhenConnectionIsNull() {
        TestRabbit rabbit = new TestRabbit();

        assertDoesNotThrow(() -> rabbit.createShutdownHook().run());
    }

    private static void setConnection(RabbitAbstract rabbit, Connection connection) throws Exception {
        Field connectionField = RabbitAbstract.class.getDeclaredField("connection");
        connectionField.setAccessible(true);
        connectionField.set(rabbit, connection);
    }

    private static class TestRabbit extends RabbitAbstract {
    }

    private static class ConnectionSpy implements InvocationHandler {

        private final AtomicBoolean open;
        private final AtomicInteger closeCount = new AtomicInteger();
        private boolean throwOnClose;

        ConnectionSpy(boolean open) {
            this.open = new AtomicBoolean(open);
        }

        Connection proxy() {
            return (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    this);
        }

        void throwOnClose() {
            throwOnClose = true;
        }

        int closeCount() {
            return closeCount.get();
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            return switch (method.getName()) {
                case "isOpen" -> open.get();
                case "close" -> close();
                case "toString" -> "ConnectionSpy";
                default -> defaultValue(method.getReturnType());
            };
        }

        private Object close() throws Exception {
            closeCount.incrementAndGet();
            open.set(false);
            if (throwOnClose) {
                throw new Exception("close failed");
            }
            return null;
        }

        private Object defaultValue(Class<?> returnType) {
            if (!returnType.isPrimitive()) {
                return null;
            }
            if (returnType == boolean.class) {
                return false;
            }
            if (returnType == char.class) {
                return '\0';
            }
            return 0;
        }
    }
}

package net.bugreaper.modules.rabbit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import testcontainers.RabbitMqSetup;

import java.util.concurrent.CompletableFuture;

import static java.lang.Thread.sleep;


@SuppressWarnings("squid:S2699")
@Execution(ExecutionMode.CONCURRENT)
class RabbitParallelTests {

    private final RabbitMqSetup setup = RabbitMqSetup.getInstance();
    private final Rabbit rabbit = setup.getRabbit().setAwaitMs(200);

    private final Rabbit rabbitConfig = Rabbit.getInstance();


    @Test
    void testParallel1() {
        final String queue = "parallel_1";

        rabbitConfig.declareQueue(queue);
        rabbitConfig.purgeQueue(queue);

        CompletableFuture<Void> future1 = CompletableFuture.runAsync(() -> rabbitConfig.seeMessagesContainText(queue, "test"));

        CompletableFuture<Void> future2 = CompletableFuture.runAsync(() -> pushWithSleep(rabbitConfig, queue, "test_1"));
        CompletableFuture<Void> future3 = CompletableFuture.runAsync(() -> rabbitConfig.seeQueueMessageCountIsExactly(queue, 1));

        CompletableFuture.allOf(future1, future2, future3).join();
    }

    @Test
    void testParallel2() {
        final String queue = "parallel_2";

        rabbitConfig.declareQueue(queue);
        rabbitConfig.purgeQueue(queue);

        CompletableFuture<Void> future1 = CompletableFuture.runAsync(() -> rabbitConfig.seeMessagesContainText(queue, "test"));

        CompletableFuture<Void> future2 = CompletableFuture.runAsync(() -> pushWithSleep(rabbitConfig, queue, "test_1"));
        CompletableFuture<Void> future3 = CompletableFuture.runAsync(() -> rabbitConfig.seeQueueIsNotEmpty(queue));

        CompletableFuture.allOf(future1, future2, future3).join();
    }

    @Test
    void testParallel() {
        final String queue = "parallel_obj";

        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);

        CompletableFuture<Void> future1 = CompletableFuture.runAsync(() -> rabbit.withAwaitMs(1000).seeQueueIsNotEmpty(queue));
        CompletableFuture<Void> future2 = CompletableFuture.runAsync(() -> pushWithSleep(rabbit, queue, "test_2"));
        CompletableFuture<Void> future3 = CompletableFuture.runAsync(() -> rabbit.withAwaitMs(800).seeQueueIsNotEmpty(queue));
        CompletableFuture.allOf(future1, future2, future3).join();
    }

    @SuppressWarnings("squid:S2925")
    private void pushWithSleep(Rabbit object, String queue, String message) {
        try {
            sleep(400);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        object.pushToQueue(queue, message);
    }

}

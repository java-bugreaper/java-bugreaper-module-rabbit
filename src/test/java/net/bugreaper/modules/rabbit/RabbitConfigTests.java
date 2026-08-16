package net.bugreaper.modules.rabbit;

import net.bugreaper.core.config.YamlUtils;
import org.hamcrest.MatcherAssert;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import testcontainers.RabbitMqContainerSetup;

import java.util.Objects;

import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertEquals;


@SuppressWarnings("squid:S2699")
@Isolated
class RabbitConfigTests extends RabbitMqContainerSetup {

    private static final String CI = System.getenv("CI");
    private static final String PROPERTY = "bugreaperEnv";
    private String expectedHost;

    @BeforeEach
    void getCi(){
        YamlUtils.clearCache();
        if(Objects.equals(CI, "true")){
            this.expectedHost = "docker";
        }else {
            this.expectedHost = "localhost";
        }
    }

    private final Rabbit rabbit = getRabbit();

    @Test
    void testOldConstructorAndDefaultValues() {
        if(Objects.equals(CI, "true")){
            System.setProperty(PROPERTY, "docker");
        }else {
            System.clearProperty(PROPERTY);
        }

        String queue = "config_queue";
        rabbit.declareQueue(queue);
        rabbit.purgeQueue(queue);

        rabbit.pushToQueue(queue, "test_text");
        rabbit.pushToQueue(queue, "test_text");
        rabbit.seeMessagesCountInQueueExactly(queue, 2);

        MatcherAssert.assertThat(
                "getMessagesCount and assert",
                rabbit.getMessagesCountInQueue(queue),
                is(2));


        assertEquals(String.format("""
                        Rabbit:
                            host=%s
                            port=5673
                            username=guest
                            password=admin_pass
                            awaitMs=2000
                            awaitPollInterval=100
                            maxConsumedMessages=10
                            consumerTimeoutMs=5000
                            reverseMessages=true
                        """, expectedHost),
                rabbit.getConfigSummary());
    }

    @Test
    void testConfigWithAllFields() {
        if(Objects.equals(CI, "true")){
            System.setProperty(PROPERTY, "docker");
        }else {
            System.clearProperty(PROPERTY);
        }

        Rabbit rabbitConfig = Rabbit.getInstance();

        String queue = "config_queue";
        rabbitConfig.declareQueue(queue);
        rabbitConfig.purgeQueue(queue);

        rabbitConfig.pushToQueue(queue, "test_text");
        rabbitConfig.pushToQueue(queue, "test_text");
        rabbitConfig.seeMessagesCountInQueueExactly(queue, 2);

        MatcherAssert.assertThat(
                "getMessagesCount and assert",
                rabbitConfig.getMessagesCountInQueue(queue),
                is(2));

        assertEquals(String.format("""
                        Rabbit:
                            host=%s
                            port=5673
                            username=guest
                            password=admin_pass
                            awaitMs=1200
                            awaitPollInterval=200
                            maxConsumedMessages=15
                            consumerTimeoutMs=1000
                            reverseMessages=false
                        """, expectedHost),
                rabbitConfig.getConfigSummary());
    }

    @Test
    void testConfigWithRequiredFieldsOnly() {
        if(Objects.equals(CI, "true")){
            System.setProperty(PROPERTY, "docker-noopt");
        }else {
            System.setProperty(PROPERTY, "noopt");
        }

        Rabbit rabbitConfig = new Rabbit();

        assertEquals(String.format("""
                        Rabbit:
                            host=%s
                            port=5673
                            username=guest
                            password=pass
                            awaitMs=2000
                            awaitPollInterval=100
                            maxConsumedMessages=10
                            consumerTimeoutMs=5000
                            reverseMessages=true
                        """, expectedHost),
                rabbitConfig.getConfigSummary());
    }

}

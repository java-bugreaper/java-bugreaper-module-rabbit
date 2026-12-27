package net.bugreaper.modules.rabbit;

import org.hamcrest.MatcherAssert;
import org.hamcrest.core.StringContains;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.parallel.Isolated;
import testcontainers.RabbitMqContainerSetup;

@Isolated
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class RabbitParamsTests extends RabbitMqContainerSetup {

    @BeforeEach
    void closePrevious() {
        Rabbit.resetInstance();
    }

    @AfterEach
    void tearDown() {
        Rabbit.resetInstance();
    }

    @Test
    void testProvideParams1() {


        Rabbit rabbit = Rabbit.provideParam()
                .configure(factory -> factory.setAutomaticRecoveryEnabled(true))
                .configure(factory -> factory.setRequestedFrameMax(131072))
                .configure(factory -> factory.setRequestedHeartbeat(10))
                .getInstance();

        String config = rabbit.getConnectionParameters();

        String queue = "config_queue_param";
        rabbit.declareQueue(queue);

        MatcherAssert.assertThat(
                config,
                StringContains.containsString("automaticRecoveryEnabled=true"));
        MatcherAssert.assertThat(
                config,
                StringContains.containsString("requestedFrameMax=131072"));
        MatcherAssert.assertThat(
                config,
                StringContains.containsString("requestedHeartbeat=10"));
    }

    @Test
    void testProvideParams2() {


        Rabbit rabbit = Rabbit.provideParam()
                .configure(factory -> factory.setAutomaticRecoveryEnabled(false))
                .configure(factory -> factory.setRequestedHeartbeat(12))
                .getInstance();

        String config = rabbit.getConnectionParameters();

        MatcherAssert.assertThat(
                config,
                StringContains.containsString("automaticRecoveryEnabled=false"));
        MatcherAssert.assertThat(
                config,
                StringContains.containsString("requestedFrameMax=0"));
        MatcherAssert.assertThat(
                config,
                StringContains.containsString("requestedHeartbeat=12"));
    }

    @Test
    void testProvideParamsOverride() {

        Rabbit rabbit = Rabbit.provideParam()
                .configure(factory -> factory.setUsername("dummy-user"))
                .configure(factory -> factory.setHost("dummy-host"))
                .getInstance();

        String config = rabbit.getConnectionParameters();

        MatcherAssert.assertThat(
                config,
                StringContains.containsString("username=dummy-user"));
        MatcherAssert.assertThat(
                config,
                StringContains.containsString("host=dummy-host"));
    }

}

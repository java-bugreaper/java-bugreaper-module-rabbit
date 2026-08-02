package testcontainers;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import net.bugreaper.modules.rabbit.Rabbit;
import org.testcontainers.rabbitmq.RabbitMQContainer;

import java.util.Objects;


public class RabbitMqContainerSetup {

    private static final String STABLE_VERSION = "rabbitmq:3.8-management";
    private static final String LATEST_VERSION = "rabbitmq:4.3.4";

    private static final String DOCKER_IMAGE = resolveDockerImage();

    private static final RabbitMQContainer RABBITMQ_CONTAINER = new RabbitMQContainer(DOCKER_IMAGE)
            .withExposedPorts(5672)
            .withAdminPassword("admin_pass")
            .withCreateContainerCmdModifier(cmd -> Objects.requireNonNull(cmd.getHostConfig()).withPortBindings(
                    new PortBinding(Ports.Binding.bindPort(5673), new ExposedPort(5672))
            ));


    static {
        System.out.printf("""
                \u001B[32m
                ============================================
                >>> TESTS RUNNING ON ON DOCKER IMAGE: %s <<<
                ============================================
                \u001B[0m
                %n""", DOCKER_IMAGE);

        RABBITMQ_CONTAINER.start();
    }

    private static String resolveDockerImage() {
        String dockerVersion = System.getProperty("dockerTestVersion");

        if ("latest".equalsIgnoreCase(dockerVersion)) {
            return LATEST_VERSION;
        }

        return STABLE_VERSION;
    }

    public synchronized Rabbit getRabbit() {
        return new Rabbit(
                RABBITMQ_CONTAINER.getHost(),
                RABBITMQ_CONTAINER.getMappedPort(5672),
                "guest",
                "admin_pass");
    }
}

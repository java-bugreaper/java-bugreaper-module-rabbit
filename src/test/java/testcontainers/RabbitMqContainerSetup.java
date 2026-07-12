package testcontainers;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import net.bugreaper.modules.rabbit.Rabbit;
import org.testcontainers.rabbitmq.RabbitMQContainer;

import java.util.Objects;


public class RabbitMqContainerSetup {

    private static final RabbitMQContainer RABBITMQ_CONTAINER = new RabbitMQContainer("rabbitmq:3.8-management")
            .withExposedPorts(5672)
            .withAdminPassword("admin_pass")
            .withCreateContainerCmdModifier(cmd -> Objects.requireNonNull(cmd.getHostConfig()).withPortBindings(
                    new PortBinding(Ports.Binding.bindPort(5673), new ExposedPort(5672))
            ));


    static {
        RABBITMQ_CONTAINER.start();
    }

    public synchronized Rabbit getRabbit() {
        return new Rabbit(
                RABBITMQ_CONTAINER.getHost(),
                RABBITMQ_CONTAINER.getMappedPort(5672),
                "guest",
                "admin_pass");
    }
}

package testcontainers;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import net.bugreaper.modules.rabbit.Rabbit;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.Objects;


public class RabbitMqSetup {

    private static final DockerImageName RABBITMQ_IMAGE = DockerImageName.parse("rabbitmq:3.8-management");
    RabbitMQContainer container = new RabbitMQContainer(RABBITMQ_IMAGE)
            .withExposedPorts(5672)
            .withAdminPassword("admin_pass")
            .withCreateContainerCmdModifier(cmd -> {
                Objects.requireNonNull(cmd.getHostConfig()).withPortBindings(
                        new PortBinding(Ports.Binding.bindPort(5673), new ExposedPort(5672))
                );
            });
    private static RabbitMqSetup instance;


    public RabbitMqSetup() {
        container.start();
    }

    public static synchronized RabbitMqSetup getInstance() {
        if (instance == null) {
            instance = new RabbitMqSetup();
        }

        return instance;
    }

    public synchronized Rabbit getRabbit() {
        return new Rabbit(
                container.getHost(),
                container.getMappedPort(5672),
                "guest",
                "admin_pass");
    }
}

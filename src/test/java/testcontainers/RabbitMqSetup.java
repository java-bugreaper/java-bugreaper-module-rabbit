package testcontainers;

import io.bugreaper.modules.rabbit.Rabbit;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.utility.DockerImageName;


public class RabbitMqSetup {

    private static final DockerImageName RABBITMQ_IMAGE = DockerImageName.parse("rabbitmq:3.8-management");
    RabbitMQContainer container = new RabbitMQContainer(RABBITMQ_IMAGE);
    private static RabbitMqSetup instance;


    public RabbitMqSetup() {
        container.start();
    }

    public static RabbitMqSetup getInstance() {
        if (instance == null) {
            instance = new RabbitMqSetup();
        }

        return instance;
    }

    public Rabbit getRabbit() {
        return new Rabbit(
                container.getHost(),
                container.getMappedPort(5672),
                "guest",
                "guest");
    }
}

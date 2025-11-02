# BUGREAPER: module-rabbit

for interact with the RabbitMQ

## [apiDOC](https://bug-reaper.gitlab.io/java-bugreaper-module-rabbit)

### [EXAMPLES.md](EXAMPLES.md)

### Requirements:

    JAVA >= 17
    Allure server >= 2.15

### Logging:

    <logger name="bugreaper-module-rabbit" level="INFO"/>

### Tested with:

    rabbitmq:3.8-management

## Real examples here:
- ### [Report-rabbit](https://bug-reaper.gitlab.io/java-bugreaper-sandbox/#behaviors)
- ### [Tests](https://gitlab.com/bug-reaper/java-bugreaper-sandbox/-/tree/main/java-test-brokers)

### Dependencies
| Lib                                                                                   | Version   | Description          |
|---------------------------------------------------------------------------------------|-----------|----------------------|
| [bugreaper-core](https://mvnrepository.com/artifact/io.gitlab.ambu550/bugreaper-core) | 0.0.6-rc2 | bugreaper CORE       |
| [RabbitMQ](https://mvnrepository.com/artifact/com.rabbitmq/amqp-client)               | 5.21.0    | RabbitMQ Java client |


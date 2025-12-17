package net.bugreaper.modules.rabbit;

import org.junit.jupiter.api.Test;

import static net.bugreaper.core.utils.AllureStepsValidator.validateAllSteps;

class AllureStepsValidationTest {

    @Test
    void testStepsRabbit() {
        validateAllSteps("net.bugreaper.modules.rabbit.Rabbit");
    }

}

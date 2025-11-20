package io.bugreaper.modules.rabbit;

import org.junit.jupiter.api.Test;

import static io.bugreaper.core.utils.AllureStepsValidator.validateAllSteps;

class AllureStepsValidationTest {

    @Test
    void testStepsArtemis() {
        validateAllSteps("io.bugreaper.modules.rabbit.Rabbit");
    }

}

package com.zifang.z.etl.starter;

import com.zifang.z.etl.web.api.EtlJobController;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class EtlAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(EtlAutoConfiguration.class));

    @Test
    void disabledPropertySkipsComponentScan() {
        runner.withPropertyValues("z.etl.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean(EtlJobController.class));
    }
}

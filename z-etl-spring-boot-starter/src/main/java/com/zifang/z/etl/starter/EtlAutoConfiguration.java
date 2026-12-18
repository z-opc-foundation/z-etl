package com.zifang.z.etl.starter;

import com.zifang.z.etl.web.ZEtlWebApplication;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.FilterType;

@AutoConfiguration
@ConditionalOnProperty(prefix = "z.etl", name = "enabled", havingValue = "true", matchIfMissing = true)
@ComponentScan(
        basePackages = "com.zifang.z.etl.web",
        excludeFilters = @ComponentScan.Filter(type = FilterType.ASSIGNABLE_TYPE, classes = ZEtlWebApplication.class))
public class EtlAutoConfiguration {
}

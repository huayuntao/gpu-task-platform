package com.jobprep.gputask;

import org.apache.ibatis.annotations.Mapper;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@ConfigurationPropertiesScan
@MapperScan(basePackages = "com.jobprep.gputask", annotationClass = Mapper.class)
public class GpuTaskApplication {

    public static void main(String[] args) {
        SpringApplication.run(GpuTaskApplication.class, args);
    }
}

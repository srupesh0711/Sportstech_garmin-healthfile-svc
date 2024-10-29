package com.sportstech.garmin.config;

import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@Configuration
@ComponentScan(basePackages = { "com.sportstech.config" })
@EnableJpaRepositories(basePackages = { "com.sportstech.garmin.repository" })
public class ApplicationConfig {}

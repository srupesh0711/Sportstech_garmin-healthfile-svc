package com.sportstech.garmin.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@Configuration
@EnableJpaRepositories(basePackages = { "com.sportstech.garmin.repository" })
public class ApplicationConfig {}

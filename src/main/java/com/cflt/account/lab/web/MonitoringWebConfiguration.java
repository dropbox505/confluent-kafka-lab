package com.cflt.account.lab.web;

import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration
public class MonitoringWebConfiguration implements WebMvcConfigurer {

	private final ApiLatencyInterceptor apiLatencyInterceptor;

	public MonitoringWebConfiguration(ApiLatencyInterceptor apiLatencyInterceptor) {
		this.apiLatencyInterceptor = apiLatencyInterceptor;
	}

	@Override
	public void addInterceptors(InterceptorRegistry registry) {
		registry.addInterceptor(apiLatencyInterceptor).addPathPatterns("/api/**");
	}
}

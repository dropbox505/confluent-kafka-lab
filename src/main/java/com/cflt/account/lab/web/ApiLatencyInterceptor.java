package com.cflt.account.lab.web;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

import com.cflt.account.lab.kafka.monitor.MonitoringMetricsService;

@Component
public class ApiLatencyInterceptor implements HandlerInterceptor {

	private static final String START_NANOS_ATTRIBUTE = ApiLatencyInterceptor.class.getName() + ".startNanos";

	private final MonitoringMetricsService metricsService;

	public ApiLatencyInterceptor(MonitoringMetricsService metricsService) {
		this.metricsService = metricsService;
	}

	@Override
	public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
		request.setAttribute(START_NANOS_ATTRIBUTE, System.nanoTime());
		return true;
	}

	@Override
	public void afterCompletion(
			HttpServletRequest request,
			HttpServletResponse response,
			Object handler,
			Exception exception) {
		Object startedAt = request.getAttribute(START_NANOS_ATTRIBUTE);
		if (startedAt instanceof Long startNanos) {
			metricsService.recordApiLatency(System.nanoTime() - startNanos);
		}
	}
}

package com.cflt.account.lab.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;

import com.cflt.account.lab.kafka.monitor.MonitoringMetricsService;

class ApiLatencyInterceptorTest {

	@Test
	void recordsLatencyBetweenPreHandleAndCompletion() {
		MonitoringMetricsService metrics = mock(MonitoringMetricsService.class);
		ApiLatencyInterceptor interceptor = new ApiLatencyInterceptor(metrics);
		HttpServletRequest request = mock(HttpServletRequest.class);
		HttpServletResponse response = mock(HttpServletResponse.class);

		assertThat(interceptor.preHandle(request, response, new Object())).isTrue();
		var captor = org.mockito.ArgumentCaptor.forClass(Object.class);
		verify(request).setAttribute(org.mockito.ArgumentMatchers.anyString(), captor.capture());
		org.mockito.Mockito.when(request.getAttribute(org.mockito.ArgumentMatchers.anyString()))
				.thenReturn(captor.getValue());
		interceptor.afterCompletion(request, response, new Object(), null);
		verify(metrics).recordApiLatency(org.mockito.ArgumentMatchers.longThat(value -> value >= 0));
	}

	@Test
	void ignoresRequestsWithoutRecordedStartTimeAndRegistersApiInterceptor() {
		MonitoringMetricsService metrics = mock(MonitoringMetricsService.class);
		ApiLatencyInterceptor interceptor = new ApiLatencyInterceptor(metrics);
		HttpServletRequest request = mock(HttpServletRequest.class);
		interceptor.afterCompletion(request, mock(HttpServletResponse.class), new Object(), null);
		verify(metrics, org.mockito.Mockito.never()).recordApiLatency(org.mockito.ArgumentMatchers.anyLong());

		InterceptorRegistry registry = new InterceptorRegistry();
		new MonitoringWebConfiguration(interceptor).addInterceptors(registry);
	}
}

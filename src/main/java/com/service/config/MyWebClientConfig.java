package com.service.config;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

@Configuration
@Slf4j
@RequiredArgsConstructor
public class MyWebClientConfig {


  @Bean(name = "myWebclient")
  public WebClient myWebClient3(WebClient.Builder webClientBuilder,
      io.micrometer.tracing.Tracer tracer) {
    return webClientBuilder
        .baseUrl("http://localhost:9999")
        .filter((request, next) -> Mono.defer(() -> {
          var s = tracer.currentSpan();
          String traceId = (s == null) ? "NULL" : s.context().traceId();
          log.info("myWebclient3 request2: {} traceId={}", request.url(), traceId);
          return next.exchange(request);
        }))
        .build();
  }
}

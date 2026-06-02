package com.service.impl;

import com.service.IMyService;
import io.micrometer.tracing.Tracer;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

@Slf4j
@Service
public class MyServiceImpl implements IMyService {

  @Autowired
  @Qualifier("myWebclient")
  private WebClient myWebClient;

  @Autowired
  Tracer tracer;

  @Autowired
  @Override
  public void doMyJob() {
    String userId = "is me";
    MDC.put("userId", userId);

    tracer.startScopedSpan("doMyJob");

    log.info("Starting soon");

    Mono<String> b =
        webGetString("AAA111")
            .flatMap(c -> webGetString("AAA222"))
            .thenReturn("Hello World!");

    b.then(getString("AAA333"))
        .then(Mono.just("HELLO"));

    log.info("Ending soon");

    b.contextCapture().subscribe();
  }

  public Mono<String> getString(String msg) {
    return Mono.fromRunnable(() -> log.info("getString: {}", msg))
        .thenReturn(msg)
        .doOnError(stringSignal -> log.info("getString error: {}", msg))
        .doOnSuccess(string -> log.info("getString success: {}", msg));
  }

  public Mono<String> webGetString(String msg) {
    return myWebClient.get()
        .uri(uriBuilder -> uriBuilder.path("/dummy").queryParam("params", msg).build()).retrieve()
        .bodyToMono(String.class)
        .doOnError(stringSignal -> log.info("webGetString error: {}", msg))
        .doOnSuccess(string -> log.info("webGetString success: {}", msg));
  }
}
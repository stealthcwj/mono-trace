package com.service.impl;

import com.service.IMyService;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.util.Date;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;

@Slf4j
@Service
public class MyServiceImpl implements IMyService {

  @Autowired
  @Qualifier("myWebclient")
  private WebClient myWebClient;

  @Autowired
  ObservationRegistry observationRegistry;

  @Override
  public void doMyJob(String id) {
    String userId = "is me " + id;

    Observation observation = Observation.createNotStarted("doMyJob", observationRegistry)
        .start();

    log.info("Starting soon");

    Mono<Void> pipeline =
        webGetString("AAA111")
            .flatMap(c -> webGetString("AAA222"))
            .then(getString("AAA333"))
            .then()
            .doOnError(e -> {
              observation.error(e);
              log.error("Pipeline failed", e);
            })
            .doFinally(sig -> observation.stop());

    try (Observation.Scope scope = observation.openScope()) {
      Disposable a = withUserId(pipeline)
          .contextWrite(ctx -> ctx.put("userId", userId))
          .contextCapture()
          .doFinally(sig -> {
            log.info("clearing userId");
//            MDC.remove("userId");
          })
          .subscribe();

      while (!a.isDisposed()) {
        Thread.sleep(1000L);
      }

    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  private <T> Mono<T> withUserId(Mono<T> mono) {
    return mono
        .doOnEach(signal -> {
          String userId = signal.getContextView().getOrDefault("userId", null);
          if (userId != null) {
            MDC.put("userId", userId);  // runs on reactor thread for every signal
          }
        });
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
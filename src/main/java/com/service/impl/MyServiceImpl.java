package com.service.impl;

import brave.baggage.BaggageField;
import com.service.IMyService;
import io.micrometer.observation.ObservationRegistry;
import java.util.Optional;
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

  static String userIdKey = "userId";

  @Override
  public void doMyJob(String id) throws InterruptedException {
    String userId = "is me " + id;

    log.info("Starting soon");

    Mono<Void> pipeline =
        webGetString("AAA111")
            .flatMap(c -> webGetString("AAA222"))
            .then(getString("AAA333"))
            .then()
            .doOnError(e -> {
              observationRegistry.getCurrentObservation().error(e);
              log.error("Pipeline failed", e);
            })
//            .doFinally(sig -> observation.stop())
            ;

    Optional.ofNullable(BaggageField.getByName("myUserId"))
        .ifPresent(bag -> bag.updateValue(userId));
//      BaggageField.getByName("userId3").updateValue(userId);

    Disposable a = withUserId(pipeline)
        .contextWrite(ctx -> ctx.put(userIdKey, userId))
        .doFinally(sig -> {
          log.info("clearing userId");
//            MDC.remove(userIdKey);
        })
        .contextCapture()
        .subscribe();

    while (!a.isDisposed()) {
      Thread.sleep(1000L);
    }
  }

  private <T> Mono<T> withUserId(Mono<T> mono) {
    return mono
        .doOnEach(signal -> {
          String userId = signal.getContextView().getOrDefault(userIdKey, null);
          if (userId != null) {
            MDC.put(userIdKey, userId);  // runs on reactor thread for every signal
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
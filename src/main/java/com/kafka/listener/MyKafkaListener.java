package com.kafka.listener;

import brave.baggage.BaggageField;
import com.service.IMyService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@Slf4j
@EnableKafka
@RequiredArgsConstructor
public class MyKafkaListener {

  private final IMyService myService;

  @KafkaListener(topics = "ABC", groupId = "my-group")
  public void myTopicListener(String message) throws InterruptedException {
    log.info("listener start");
    log.info(BaggageField.create("userId").getValue());
    myService.doMyJob("1");
  }
}

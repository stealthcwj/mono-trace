package com.service;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest
@Slf4j
class MyServiceTest {

  @Autowired
  private IMyService myService;

  @Test
  void monoTest() throws InterruptedException {
    myService.doMyJob("1");
    myService.doMyJob("2");
    Thread.sleep(2000L);
  }
}
> **Phase 5 — Kafka 비동기 후처리로 주문 응답시간 분리**
>
> 작성일: 2026-04-19
> 대상 브랜치: feat/12

---

# 1. 개요

Phase 3·4에서 재고 차감과 쿠폰 발급의 동시성 문제를 해결했다.
그러나 주문이 완료된 후에도 처리해야 할 작업이 남는다.

```
주문 완료
  → 알림 발송  (구매 확정 푸시/이메일)
  → 정산 처리  (매출 집계, 정산 테이블 기록)
```

이 후처리를 **동기로 처리하면 두 가지 문제**가 발생한다.

**문제 1 — 응답 시간 증폭**
알림(150ms) + 정산(100ms) = 250ms가 주문 API 응답 시간에 직접 합산된다.
100명이 동시에 주문하면 각 스레드가 250ms씩 Tomcat 스레드를 점유하고,
뒤에 오는 요청은 스레드가 반납될 때까지 대기한다.
이 큐잉 효과로 P99가 수초 단위까지 증폭된다.

**문제 2 — 장애 전파**
`@Transactional` 메서드 안에서 알림 서비스가 예외를 던지면
Spring이 트랜잭션 전체를 롤백한다.
알림 서버 장애 → 주문 실패. 독립적이어야 할 두 도메인이 결합된 것이다.

Phase 5의 목표는 다음과 같다.
1. 동기 후처리 → 응답 시간 증폭과 커넥션 풀 포화를 수치로 재현한다
2. Kafka 비동기 후처리 → 응답 시간 분리와 커넥션 반환을 수치로 확인한다
3. Kafka 신뢰성 보장(at-least-once, 멱등성, 순서, DLT)을 실제 코드에 반영한다

---

# 2. 구현

## 2-1. 핵심 흐름 비교

**문제 재현 — 동기 후처리 (`POST /orders/sync-post`)**

```
주문 요청
  → [TX 시작]
  → Redis 재고 차감 (DECR)
  → DB 주문 저장 (INSERT)
  → notificationService.notify()   ← 150ms 블로킹
  → settlementService.record()     ← 100ms 블로킹 + DB INSERT
  → [TX 커밋]
  → 응답 (총 ~300ms+)
```

DB 커넥션이 notify + record 실행 동안 점유된다.
Hibernate는 트랜잭션 시작 시점에 커넥션을 즉시 획득하고
`AFTER_TRANSACTION` 모드로 커밋 완료 시까지 반환하지 않기 때문이다.

**해결 — Kafka 비동기 후처리 (`POST /orders/async-post`)**

```
주문 요청
  → [TX 시작]
  → Redis 재고 차감 (DECR)
  → DB 주문 저장 (INSERT)
  → [TX 커밋]  ← DB 커넥션 반환
  → afterCommit() 콜백: Kafka order-created 이벤트 발행
  → 응답 (즉시)

  (별도 Consumer)
  → notify() + record() 비동기 처리
```

주문 API는 DB 저장 후 즉시 응답한다.
후처리는 Consumer가 독립적으로 처리하므로 주문 흐름에 영향을 주지 않는다.

## 2-2. `afterCommit()` — 트랜잭션 커밋 후 이벤트 발행

이벤트를 트랜잭션 커밋 이전에 발행하면 치명적인 정합성 문제가 생긴다.
Consumer가 이벤트를 수신해 처리를 시작했는데,
이후 DB 트랜잭션이 롤백되면 존재하지 않는 주문에 대한 후처리가 실행된다.

`TransactionSynchronization.afterCommit()` 콜백을 사용하면
DB 커밋이 완료된 시점에만 이벤트가 발행된다.
롤백 시 콜백이 실행되지 않으므로 "DB에 없는 주문의 이벤트"가 발행되는 상황이 원천 차단된다.

```java
@Transactional
public OrderResponse placeOrderWithAsyncPost(OrderCreateRequest request) {
    // ...재고 차감 + 주문 저장...

    if (TransactionSynchronizationManager.isSynchronizationActive()) {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                orderEventPublisher.publish(event);  // 커밋 후에만 발행
            }

            @Override
            public void afterCompletion(int status) {
                if (status == STATUS_ROLLED_BACK) {
                    stockService.increase(productId, quantity);  // 롤백 시 Redis 재고 복구
                }
            }
        });
    }
    return OrderResponse.from(order);
}
```

`isSynchronizationActive()` 체크는 단위 테스트 환경(활성 트랜잭션 없음)에서
`registerSynchronization()`의 `IllegalStateException`을 방지하기 위한 안전 장치다.

> Spring Javadoc:
> "Register a new transaction synchronization for the current thread.
> Typically called by resource management code."
> "`@throws IllegalStateException` if synchronization is not active"
>
> — [TransactionSynchronizationManager :: Spring Framework Javadoc](https://docs.spring.io/spring-framework/docs/current/javadoc-api/org/springframework/transaction/support/TransactionSynchronizationManager.html)

## 2-3. at-least-once + Consumer 멱등성

Kafka의 기본 전달 보장은 **at-least-once**다.
Consumer 재시작이나 리밸런싱 과정에서 동일한 메시지가 두 번 이상 전달될 수 있다.
exactly-once는 트랜잭션 API(`enable.idempotence + transactional.id`)로 구현할 수 있지만,
Producer → Broker 구간에서만 중복을 제거하며 Consumer 측 중복은 별도로 처리해야 한다.

이 프로젝트에서는 **Consumer 측 멱등성**으로 충분하다고 판단했다.
`processed_order_events` 테이블에 `(order_id, consumer_group)` UNIQUE 제약을 두어
이미 처리된 이벤트를 DB 레벨에서 스킵한다.

```java
@Transactional
public void record(OrderCreatedEvent event) {
    if (processedOrderEventRepository.existsByOrderIdAndConsumerGroup(
            event.orderId(), CONSUMER_GROUP)) {
        log.warn("[정산] 중복 이벤트 스킵 — orderId={}", event.orderId());
        return;
    }
    processedOrderEventRepository.save(
        ProcessedOrderEvent.of(event.orderId(), CONSUMER_GROUP));
    // ... 정산 처리
}
```

at-least-once + 멱등성을 선택한 근거:
- exactly-once는 구현 복잡도가 높다 (Kafka 트랜잭션 API + 모든 Consumer 정렬)
- 정산처럼 "한 번만 처리해야 하는" 요구사항은 Consumer 측 멱등성만으로 충분히 보장된다
- 이미 Kafka 클라이언트 수준에서 idempotent producer(`enable.idempotence=true`)로
  Producer → Broker 중복을 줄이고 있다

## 2-4. Producer 신뢰성 설정

```yaml
spring.kafka.producer:
  acks: all                                   # ISR 전체 수신 확인 후 ACK
  retries: 3
  properties:
    enable.idempotence: true                  # PID + sequence로 브로커 레벨 중복 제거
    max.in.flight.requests.per.connection: 5  # idempotence 활성화 시 최대값
```

`acks=all`: Leader 브로커뿐 아니라 ISR(In-Sync Replica) 전체가 메시지를 수신해야 ACK를 반환한다.
리더 장애 시에도 메시지 유실이 없다.

`enable.idempotence=true`: Producer가 재시도할 때 브로커가 PID(Producer ID)와 시퀀스 번호로
중복 쓰기를 감지해 거부한다. `acks=all` + `retries>0`과 함께 사용해야 의미가 있다.

`max.in.flight.requests.per.connection=5`: idempotent producer 활성화 시 허용되는 최대값이다.
5를 초과하면 `ConfigException`이 발생한다.

## 2-5. 파티션 키 — 같은 상품의 이벤트 순서 보장

```java
public void publish(OrderCreatedEvent event) {
    String partitionKey = event.productId().toString();
    kafkaTemplate.send(ORDER_CREATED, partitionKey, event);
}
```

`productId`를 파티션 키로 사용하면 같은 상품의 주문 이벤트가 항상 동일 파티션에 쌓인다.
Kafka는 파티션 내 메시지 순서를 보장하므로,
Consumer가 같은 상품에 대한 정산을 순서대로 처리할 수 있다.

## 2-6. Dead Letter Topic — Consumer 장애 격리

```java
@RetryableTopic(
    attempts = "3",
    backoff = @Backoff(delay = 1000, multiplier = 2.0),
    topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
    dltTopicSuffix = "-dlt",
    autoCreateTopics = "false"
)
@KafkaListener(topics = KafkaTopicConfig.ORDER_CREATED, groupId = "order-processor")
public void consume(OrderCreatedEvent event) {
    notificationService.notify(event);
    settlementService.record(event);
}
```

처리에 3번 실패하면 메시지를 `order-created-dlt` 토픽으로 격리한다.
Consumer 장애가 주문 흐름에 영향을 주지 않고, 운영팀이 DLT를 별도로 모니터링해
재처리 여부를 결정할 수 있다.

지수 백오프(1s → 2s): 일시적인 외부 서비스 장애에서 즉시 재시도보다 효과적이다.

`autoCreateTopics = "false"`: Spring Kafka가 retry 토픽을 자동 생성하지 않도록 비활성화한다.
대신 `KafkaTopicConfig`에 retry 토픽(`order-created-retry-0`, `order-created-retry-1`)을 `NewTopic` 빈으로
명시적으로 선언한다. 토픽 파티션 수(3)와 복제 인수(1)를 주 토픽과 통일하기 위함이다.
Kafka 브로커의 `auto.create.topics.enable=true`에 암묵적으로 의존하면 기본값(파티션 1)으로 생성되어
주 토픽과 설정이 불일치할 수 있다.

## 2-7. 단일 노드 Kafka — `offsets.topic.replication.factor` 설정

Confluent Platform 이미지의 `__consumer_offsets` 토픽 기본 복제 인수는 3이다.
브로커가 1개인 로컬 환경에서는 `INVALID_REPLICATION_FACTOR` 오류로
`__consumer_offsets` 생성에 실패하고 Consumer group 자체가 동작하지 않는다.

```yaml
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
```

단일 노드 개발 환경에서는 세 값을 모두 1로 설정해야 한다.
환경 변수명은 Confluent 컨벤션: `KAFKA_` 접두사 + 원래 속성명 대문자 + 점 → 언더스코어.

---

# 3. 검증

## 3-1. 단위 테스트

**OrderServiceTest — 트랜잭션 없는 환경에서 이벤트 비발행 검증**

```java
@Test
void placeOrderWithAsyncPost_success() {
    // ...given...
    orderService.placeOrderWithAsyncPost(request);

    // 단위 테스트 환경은 isSynchronizationActive() == false
    // afterCommit() 콜백 미등록 → publish() 호출 없음
    verify(orderEventPublisher, never()).publish(any());
}
```

이 테스트는 `isSynchronizationActive()` 가드가 실제로 동작함을 증명한다.

**SettlementServiceTest — 멱등성 검증**

```java
@Test
void record_duplicate_skipsWithoutSaving() {
    given(repository.existsByOrderIdAndConsumerGroup(1L, "order-processor"))
        .willReturn(true);

    settlementService.record(event);

    verify(repository, never()).save(any());  // 중복 이벤트는 저장하지 않는다
}
```

**OrderCreatedConsumerTest — 장애 시 예외 전파 검증**

```java
@Test
void consume_notifyFails_propagatesException() {
    doThrow(new RuntimeException("알림 서비스 장애")).when(notificationService).notify(any());

    assertThatThrownBy(() -> consumer.consume(event))
        .isInstanceOf(RuntimeException.class);
    // 예외가 전파되어야 Kafka가 재시도 또는 DLT 라우팅을 수행한다
}
```

---

## 3-2. JMeter 부하 테스트 결과

**설정**: 100 스레드 / Ramp-up 5s / 50 loops / 상품 1개 / 회원 500명

### 수치 비교

| 항목 | 동기 후처리 (`/sync-post`) | Kafka 비동기 (`/async-post`) | 개선 |
|------|--------------------------|------------------------------|------|
| P99 (Grafana) | **~5s** | **105ms** | 47x |
| Avg (Grafana) | **2.6s** | **20.9ms** | 124x |
| Avg (JMeter) | **2332ms** | **179ms** | 13x |
| Throughput (Grafana) | **39 req/s** | **225 req/s** | 5.8x |
| Throughput (JMeter) | **40.7/s** | **369.7/s** | 9x |
| HikariCP Pending | **90 (테스트 내내 지속)** | **13 (15초 내 복구)** | |
| JVM Live Thread | **~190 (지속)** | **178 (1분 내 복구)** | |
| Error % | 0% | 0% | |

### jp@gc — Transactions per Second

- **동기 후처리**: 약 40 TPS, 에러 없이 전 구간 지속 — 후처리 블로킹으로 스루풋이 제한됨

![phase5-1 jmeter jp@gc](https://github.com/user-attachments/assets/a4abff3a-d264-4ce2-84d2-19e6c80d5b27)

- **Kafka 비동기**: 약 370 TPS, 동기 대비 ~9배 — 후처리를 Consumer에 분리해 주문 API가 즉시 반납됨

![phase5-2 jmeter jp@gc](https://github.com/user-attachments/assets/b488a3cc-5d50-4b6a-bbbd-d46a6d8743c6)

---

## 3-3. Grafana 모니터링

- 동기 후처리

![phase5-1 grafana](https://github.com/user-attachments/assets/e11067f1-80ed-4e76-a15a-8e7122f9b676)

- Kafka 비동기

![phase5-2 grafana](https://github.com/user-attachments/assets/7e9e0603-81eb-4675-8362-02737d145c6f)

### 응답시간 P99 비교

| 단계 | P99 |
|------|-----|
| 동기 후처리 (`/sync-post`) | 4초 후반 ~ 5초 중반 |
| Kafka 비동기 (`/async-post`) | **105ms** |

---

### HikariCP 커넥션

**동기 후처리**:
- Pending 90 / Active 10 / Idle 0 — 테스트 내내 지속
- Tomcat 스레드가 notify + record 실행 동안 DB 커넥션을 들고 있어
  풀 전체가 포화 상태를 유지한다

**Kafka 비동기**:
- Pending 13 / Active 10 / Idle 0 — 약 15초 후 Pending 0으로 복구
- DB 커넥션은 저장 직후 반납된다
  후처리를 Consumer가 담당하므로 주문 API 스레드는 커넥션을 오래 점유하지 않는다

---

### Kafka Consumer Lag

Kafka 비동기 테스트 중 Consumer Lag이 최대 1,980까지 적체됐다.

Consumer 1개가 `notify(150ms) + record(100ms)` = 250ms/건을 처리하므로
소비 속도는 약 4건/s다.
225건/s로 발행되는 동안 자연스럽게 적체가 쌓인다.

이것이 Kafka의 핵심 가치다.
**주문 API(Producer)는 Consumer 처리 속도에 전혀 영향받지 않는다.**
Consumer는 자신의 속도대로 처리하고, 테스트 종료 후 적체된 메시지를 소진한다.

---

### JVM Thread Count

| 단계 | 피크 Live Thread | 복구 시간 |
|------|----------------|---------|
| 동기 후처리 | ~190 (지속) | 테스트 종료 후 약 1분 |
| Kafka 비동기 | 178 | 약 1분 |

동기 후처리에서 Tomcat max thread(200)에 근접한 수준이 테스트 내내 유지됐다.
커넥션과 스레드를 오래 점유하는 동기 구조의 부작용이다.

---

# 4. 측정 결과 해석

## 4-1. 동기 후처리 — 응답 시간이 왜 2.3초까지 올라갔나

비즈니스 로직(Redis 재고 차감 + DB 저장)은 수십 ms 수준이다.
나머지는 `notify(150ms) + record(100ms)` = 250ms가 트랜잭션 안에서 동기로 실행된 것에
100 스레드가 겹친 결과다.

각 스레드가 Tomcat 스레드를 250ms씩 점유하므로
뒤에 오는 요청은 스레드가 반납될 때까지 큐에서 대기한다.
이 큐잉 효과가 누적되어 Avg 2.3s, P99 5s까지 증폭된다.

HikariCP Pending 90 / Tomcat Live Thread ~190이 이를 직접 보여준다.

## 4-2. Kafka 비동기 — P99 47x 개선의 원인

주문 API의 응답 경로가 "Redis 차감 + DB 저장 + Kafka 발행"으로 단축됐다.
후처리 250ms가 완전히 제거됐고, 스레드 점유 시간이 극적으로 줄었다.

HikariCP Pending이 15초 내에 복구되는 것은 커넥션이 DB 저장 직후 반납되기 때문이다.
동기 버전에서는 notify + record가 끝날 때까지 커넥션을 들고 있었다.

## 4-3. Grafana Avg와 JMeter Avg의 차이

Grafana `http_server_requests_seconds`는 서버 내부 처리 시간만 측정한다.
JMeter는 클라이언트 기준 왕복 시간(TCP 연결, 네트워크, 응답 수신 포함)이라 더 높다.
둘 다 정상 수치로, 관점의 차이다.

## 4-4. Consumer Lag과 at-least-once 전달 보장의 관계

Consumer가 처리 중 장애를 겪고 재시작되면,
오프셋이 커밋되지 않은 메시지는 다시 전달된다(at-least-once).
이 경우 알림이 두 번 발송되거나 정산이 두 번 기록될 수 있다.

정산은 `(order_id, consumer_group)` UNIQUE 제약으로 중복을 방지했다.
알림은 멱등성을 보장하기 어려운 특성이 있다(이메일, 푸시).
운영 환경에서는 알림 발송 이력 테이블을 두거나 exactly-once를 적용해야 한다.
이 프로젝트에서는 시뮬레이션(Thread.sleep)으로 처리했으므로 at-least-once + 정산 멱등성으로 충분하다.

---

# 5. 배운 점

## 5-1. Kafka는 설정이 절반이다

코드보다 인프라 설정 문제에 더 많은 시간을 쏟았다.
`confluentinc/cp-kafka` 이미지에서 `__consumer_offsets` 기본 복제 인수가 3이라
단일 브로커 환경에서 Consumer group 자체가 동작하지 않는 문제가 있었다.
Producer는 5,000건을 전송했지만 Consumer는 0건을 처리한 채로 테스트가 끝났다.

로그를 보기 전까지 원인을 몰랐다. `INVALID_REPLICATION_FACTOR` 에러가 브로커 로그에 찍혀 있었고,
이것을 발견한 후 `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1` 외 2개 설정을 추가하자 해결됐다.

배운 것: **Kafka 문제의 절반은 브로커 로그에 있다.** Spring/애플리케이션 로그부터 보는 습관을 버려야 한다.

## 5-2. `afterCommit()`은 직관적이지 않다

처음엔 `@TransactionalEventListener(phase = AFTER_COMMIT)`과의 차이를 몰랐다.
조사해보니 `@TransactionalEventListener`는 Spring의 `ApplicationEvent` 시스템과 통합된 높은 수준의 추상화이고,
`TransactionSynchronization.afterCommit()`은 스프링 트랜잭션 인프라의 저수준 콜백이다.

이 프로젝트에서는 이미 `placeOrder()`에서 롤백 보상용 `afterCompletion()` 콜백을 쓰고 있었기 때문에
같은 `registerSynchronization()` 블록 안에 `afterCommit()`과 `afterCompletion()`을 함께 구현하는 것이
더 자연스러웠다.

배운 것: 추상화 레벨을 맞추는 것이 중요하다.
같은 트랜잭션 콜백 안에서 두 가지 처리를 조율할 때는 저수준 API가 더 직관적이다.

## 5-3. Consumer Lag은 결함이 아니라 설계다

테스트 중 Consumer Lag이 1,980까지 치솟자 처음엔 문제가 생긴 줄 알았다.
그러나 주문 API P99는 105ms를 유지했고, 에러율은 0%였다.

Producer(225 req/s)와 Consumer(4 건/s, notify 150ms + record 100ms)의 속도 차이가 당연히 쌓인 것이다.
테스트 종료 후 Consumer는 자신의 속도대로 적체를 소진했다.

이것이 Kafka의 핵심 가치다. **주문 흐름은 Consumer 처리 속도에 전혀 영향받지 않는다.**
동기 버전에서 Tomcat 스레드 190개가 포화됐던 것과 극명하게 대비된다.

## 5-4. at-least-once를 선택하는 것도 설계 결정이다

처음에는 exactly-once를 고려했다.
Kafka Transactional API(`enable.idempotence + transactional.id`)로 Producer → Broker 구간을 보장하고,
Consumer 측에서도 별도 처리를 추가하면 된다.

하지만 조사할수록 exactly-once는 구현 복잡도 대비 이 시나리오에서 얻는 게 적었다.
Producer → Broker 중복 제거는 이미 `enable.idempotence=true`로 처리됐고,
Consumer 측 중복은 어차피 별도 처리가 필요하다.

at-least-once를 수용하되, 중복 처리가 치명적인 정산만 `(order_id, consumer_group)` UNIQUE 제약으로 막았다.
알림은 이 프로젝트에서 시뮬레이션이므로 허용했다.

배운 것: 정합성 보장 수준을 "가장 강한 것"으로 선택하는 것이 항상 옳지 않다.
**어떤 데이터가 중복 처리에 민감한지 분류하고**, 그것에만 멱등성을 적용하는 것이 현실적이다.

## 5-5. 수치를 먼저 재현하지 않으면 개선이 증명되지 않는다

이 프로젝트 전체를 관통하는 교훈이다.
Phase 5에서도 동기 후처리(`sync-post`)를 먼저 측정하지 않았다면,
"Kafka로 P99가 47배 개선됐다"는 말은 근거 없는 주장이 된다.

`placeOrderWithSyncPost()`를 별도 엔드포인트로 유지하고 JMeter로 측정값을 확보한 뒤
비동기 버전과 나란히 비교한 것이 이 프로젝트의 핵심 방법론이다.

---

# 6. 참고 자료

## Apache Kafka

- [Kafka Documentation — Producer Configs](https://kafka.apache.org/documentation/#producerconfigs)
  — `acks`, `enable.idempotence`, `max.in.flight.requests.per.connection` 공식 설명
- [Kafka Documentation — Exactly Once Semantics](https://kafka.apache.org/documentation/#semantics)
  — at-least-once / exactly-once 전달 보장 범위 정의
- [Kafka KIP-98 — Exactly Once Delivery and Transactional Messaging](https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging)
  — Idempotent Producer (PID + sequence number) 내부 구현 설명

## Spring Kafka

- [Spring Kafka — RetryableTopic](https://docs.spring.io/spring-kafka/reference/retrytopic.html)
  — `@RetryableTopic`, DLT, 재시도 백오프 설정 공식 레퍼런스
- [Spring Kafka — Seek To Current Error Handler](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html)
  — Consumer 오류 처리 전략

## Spring Framework

- [TransactionSynchronizationManager :: Spring Framework Javadoc](https://docs.spring.io/spring-framework/docs/current/javadoc-api/org/springframework/transaction/support/TransactionSynchronizationManager.html)
  — `registerSynchronization()` IllegalStateException 조건, `afterCommit()` 콜백 명세
- [TransactionSynchronization :: Spring Framework Javadoc](https://docs.spring.io/spring-framework/docs/current/javadoc-api/org/springframework/transaction/support/TransactionSynchronization.html)
  — `STATUS_ROLLED_BACK = 1` 상수 정의

## Hibernate / HikariCP

- [PhysicalConnectionHandlingMode :: Hibernate ORM Javadoc](https://docs.hibernate.org/stable/orm/javadocs/org/hibernate/resource/jdbc/spi/PhysicalConnectionHandlingMode.html)
  — 기본값 `AFTER_TRANSACTION`: 트랜잭션 종료 시까지 커넥션 보유

## Confluent / Kafka Docker

- [Confluent Platform Docker Configuration Reference](https://docs.confluent.io/platform/current/installation/docker/config-reference.html)
  — 환경 변수 컨벤션: `KAFKA_` 접두사 + 대문자 + 점 → 언더스코어
- [Configure and Monitor KRaft :: Confluent Documentation](https://docs.confluent.io/platform/current/kafka-metadata/config-kraft.html)
  — 단일 노드 KRaft 구성, `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1` 필요성

# 1. 개요

Phase 2의 목표는 두 가지다.

1. `SELECT FOR UPDATE`(비관적 락)으로 Phase 1의 두 문제 — lost update와 InnoDB 데드락 — 를 해소한다.
2. DB 락이 고동시 환경에서 어떤 성능 비용을 발생시키는지 수치로 기록한다.

"DB 락으로 정합성을 보장할 수 있다"는 이론적 이해에 그치지 않고,
실제 측정값으로 한계를 증명한 뒤 다음 단계의 근거로 삼는다.

---

# 2. 구현 — SELECT FOR UPDATE 적용

## 2-1. 핵심 흐름

```
POST /orders
  → OrderService.placeOrder()
      1. 회원 조회 (SELECT)
      2. 상품 조회 + 배타 락 획득 (SELECT ... FOR UPDATE)  ← Phase 2 변경점
      3. 판매 시작 여부 확인
      4. 재고 확인 (if stockQuantity < quantity → throw OutOfStockException)
      5. 재고 차감 (stockQuantity -= quantity)
      6. 주문 저장 (INSERT)
      7. Commit → 상품 UPDATE + 주문 INSERT → 락 해제
```

2단계에서 product row에 배타 락을 획득한다.
다른 트랜잭션은 7단계 COMMIT 이후에야 같은 row에 접근할 수 있으므로, read-modify-write가 직렬화된다.

## 2-2. 주요 코드

**ProductRepository.java**
```java
@Lock(LockModeType.PESSIMISTIC_WRITE)
@Query("SELECT p FROM Product p WHERE p.id = :id")
Optional<Product> findByIdWithLock(Long id);
```

**OrderService.java**
```java
@Transactional
public OrderResponse placeOrder(OrderCreateRequest request) {
    Product product = productRepository.findByIdWithLock(request.productId())
            .orElseThrow(ProductNotFoundException::new);  // ← SELECT ... FOR UPDATE

    if (product.getStockQuantity() < request.quantity()) {
        throw new OutOfStockException();
    }
    product.decreaseStock(request.quantity());

    Order order = Order.create(member, product, request.quantity());
    return OrderResponse.from(orderRepository.save(order));
}
```

## 2-3. 직렬화 원리

Phase 1에서 두 트랜잭션이 같은 재고 값을 동시에 읽고 덮어쓰는 것이 lost update의 본질이었다.
`SELECT FOR UPDATE`는 **읽는 시점에** row 전체를 잠근다.
Tx A가 product row를 FOR UPDATE로 읽는 순간, Tx B의 같은 row에 대한 SELECT FOR UPDATE는 Tx A가 COMMIT할 때까지 블로킹된다.

> "SELECT ... FOR UPDATE ... **sets an exclusive lock on each row it reads.**
> Thus, it sets the same locks a searched SQL UPDATE would set on the rows.
> **Other transactions are blocked from updating those rows**, from doing SELECT ... FOR SHARE,
> or from reading the data in certain transaction isolation levels."
>
> — [Locking Reads :: MySQL 8.0 Reference Manual](https://dev.mysql.com/doc/refman/8.0/en/innodb-locking-reads.html)

```
시각   Thread A (Tx1)                   Thread B (Tx2)
─────────────────────────────────────────────────────────
t1     SELECT ... FOR UPDATE (락 획득)
t2                                       SELECT ... FOR UPDATE → 블로킹
t3     check: 100 >= 1 → pass
t4     UPDATE stock = 99
t5     COMMIT → 락 해제
t6                                       락 획득, stock = 99 읽음
t7                                       check: 99 >= 1 → pass
t8                                       UPDATE stock = 98
t9                                       COMMIT
─────────────────────────────────────────────────────────
결과: 주문 2건 생성, 재고 차감 2건 (100 → 98) — 정합성 보장
```

---

# 3. 검증

## 3-1. 방법 1 — 동시성 통합 테스트 (`OrderConcurrencyTest`)

**목적**: 비관적 락 적용 후 데이터 정합성을 코드 레벨에서 증명  
**방식**: `ExecutorService` + `CountDownLatch`로 200개 스레드 동시 실행

```java
@Test
@DisplayName("SELECT FOR UPDATE(비관적 락)으로 200개 동시 요청을 처리하면 주문 수와 재고 차감량이 일치한다.")
void 비관적_락_적용_시_데이터_정합성_보장() throws InterruptedException {
    // 200개 스레드 동시에 placeOrder 호출 (재고 100개)
    // 검증: orderRepository.count() == (initialStock - finalStock)
}
```

**검증 핵심**: 성공한 주문 수 = 실제 차감된 재고 수, 최종 재고 ≥ 0

### 결과

```
=== Phase 2 비관적 락 결과 ===
초기 재고        : 100
총 요청 수       : 200
성공 주문 수(앱)  : 100
실패 주문 수(앱)  : 100
최종 재고        : 0
실제 차감된 재고  : 100
DB 주문 건수     : 100
주문 건수 == 차감량 : 100 == 100 → 일치 (정합성 보장)
```

> **해석**: 재고(100개)만큼 정확히 주문이 생성되고, 나머지 100개 요청은 `OutOfStockException`으로 거부됐다.
> Phase 1에서 38건 주문 / 19개 차감이던 2:1 불일치가 완전히 해소됐다.

---

## 3-2. 방법 2 — JMeter 부하 테스트

**목적**: Phase 1과 동일한 조건에서 TPS, 응답시간, 에러율 비교  
**설정**:
- 스레드 수: 200
- Ramp-up: 5초
- Loop: 10회 (총 2,000 요청)
- 엔드포인트: `POST /orders {"memberId":1, "productId":1, "quantity":1}`
- 재고: 10,000개 (테스트 중 소진되지 않는 충분한 수량)

### Summary Report 결과

| 항목 | Phase 1 | Phase 2 | 변화 |
|------|---------|---------|------|
| Throughput | 177.7 req/s | **81.1 req/s** | -54% |
| Average 응답시간 | 734 ms | **2,075 ms** | +2.8배 |
| Error % | 82.95% | **0%** | 데드락 해소 ✅ |

---

### jp@gc - Transactions per Second 결과

- 테스트 전 구간에서 실패 0, 성공 트랜잭션만 기록
- 중후반부 안정 구간에서 약 120 tx/sec 유지
- Phase 1의 실패 급등 패턴이 완전히 사라짐

![phase2-jp-gc](https://github.com/user-attachments/assets/9738111d-4020-4ba5-bf61-035e99592446)

---

## 3-3. 방법 3 — Grafana 모니터링

**대시보드**: FlashDeal - Phase Comparison  
**측정 시점**: JMeter 테스트 실행 중

### HTTP Throughput (req/s)

- 최대: 107 req/s (JMeter 집계 81.1/sec와의 차이는 순간 피크 vs 전체 평균)

![phase2-grafana](https://github.com/user-attachments/assets/ffba5634-864b-4b32-b277-023bd67fad91)

---

### HTTP Response Time

| 지표 | Phase 1 | Phase 2 | 변화 |
|------|---------|---------|------|
| P99 | 81.8 ms | **5.36 s** | +65배 |
| P95 | 45.8 ms | **3.33 s** | +73배 |
| Avg | 19.4 ms | **1.78 s** | +92배 |

<!-- 스크린샷: HTTP Response Time 패널 (Phase 2) -->

---

### HikariCP Connections

| 지표 | Phase 1          | Phase 2 |
|------|------------------|---------|
| Active | ≈ 0 | **10** (풀 전체 사용) |
| Pending | ≈ 0 | **187** (피크) |

<!-- 스크린샷: HikariCP Connections 패널 (Phase 2) -->

---

### HikariCP Connection Acquire Time (ms)

| 지표 | 측정값 |
|------|--------|
| Max | 6.32 ms |
| Avg | 1.69 ms |

> **주의**: `hikaricp_connections_acquire_seconds`는 스레드가 `getConnection()`을 호출한 시점부터 실제 커넥션을 획득할 때까지의 **전체 대기 시간**을 측정한다. (큐 대기 포함)
>
> HikariCP 소스코드(`MicrometerMetricsTracker`)의 `recordConnectionAcquiredNanos(elapsedAcquiredNanos)` 메서드에서
> `connectionObtainTimer`에 나노초 단위로 기록된다. 이 값이 크면 풀 포화 상태를 의미한다.
>
> — [HikariCP MicrometerMetricsTracker.java](https://github.com/brettwooldridge/HikariCP/blob/dev/src/main/java/com/zaxxer/hikari/metrics/micrometer/MicrometerMetricsTracker.java)
>
> Max 6.32ms는 pending 187과 직관적으로 모순처럼 보인다.
> 이는 Prometheus 스크레이프 간격(15s)이 피크 순간을 포착하지 못했기 때문일 가능성이 높다.
> 실제 블로킹 대기 시간의 근거는 이 수치보다 **HTTP 응답시간(Grafana avg 1.78s)** 과 **hikaricp_connections_pending 피크 187**이 더 신뢰할 수 있는 지표다.

<!-- 스크린샷: HikariCP Acquire Time 패널 (Phase 2) -->

---

### HTTP Error Rate

- **0%** — 데드락 및 DB 오류 완전 해소

<!-- 스크린샷: HTTP Error Rate 패널 (Phase 2) -->

---

### JVM CPU Usage

| 지표 | 측정값 |
|------|--------|
| System CPU (피크) | 44.3% |
| Process CPU (피크) | 5.75% |

> System CPU 44.3%는 WSL2 환경 전체 CPU 사용률로, JMeter가 같은 머신에서 실행 중이므로 포함된 수치다.
> Process CPU 5.75%는 Spring Boot 프로세스 자체의 CPU 점유율로, 락 대기(I/O wait)가 주된 병목임을 간접적으로 보여준다.

<!-- 스크린샷: JVM CPU Usage 패널 (Phase 2) -->

---

# 4. 측정 결과 해석

## 4-1. 에러율 0%의 의미

Phase 1에서 82.95%의 실패를 유발하던 InnoDB 데드락이 완전히 사라졌다.

Phase 1의 데드락 메커니즘:
```
INSERT orders → product row에 S lock 획득 (FK 제약 체크)
COMMIT 시 product UPDATE → X lock 요구
두 트랜잭션이 동시에 S lock 보유 + X lock 대기 → 순환 대기 → 데드락
```

`SELECT FOR UPDATE`는 이 순환을 끊는다.
트랜잭션 시작 시점에 product row에 X lock을 선점하므로,
이후 INSERT와 UPDATE 모두 같은 트랜잭션 안에서 이미 보유한 락으로 진행된다.
다른 트랜잭션은 COMMIT 전까지 같은 row의 FOR UPDATE에서 블로킹되어 경쟁 자체가 없어진다.

---

## 4-2. TPS 54% 하락, P99 65배 증가의 원인

Phase 2의 성능 비용은 **직렬화**에서 온다.

Phase 1에서는 200개 트랜잭션이 동시에 product row를 읽고 동시에 UPDATE를 시도했다.
대부분은 데드락으로 실패했지만, 성공한 트랜잭션들은 빠르게 처리됐다 — Grafana avg 19.4ms가 이를 보여준다.

Phase 2에서는 X lock을 보유한 트랜잭션이 COMMIT하기 전까지 나머지 모두가 줄을 선다.
HikariCP pending 187은 이 대기열을 수치로 보여준다.

여기서 중요한 구조적 특징이 있다: **HikariCP 커넥션 큐와 InnoDB row lock 큐는 사실상 동일한 직렬화 지점**이다.

```
트랜잭션 A: HikariCP 커넥션 획득
            → SELECT ... FOR UPDATE (X lock 획득)
            → UPDATE + INSERT
            → COMMIT (X lock 해제 + 커넥션 반환)
                ↓
트랜잭션 B: 커넥션 획득 → 즉시 X lock 획득 가능 (A가 이미 해제)
```

A가 COMMIT하면 커넥션과 X lock을 동시에 놓는다.
B는 커넥션을 잡으면 곧바로 X lock도 잡을 수 있다.
따라서 "커넥션 대기"가 곧 "lock 대기"이며, pending 187 = 187개 트랜잭션이 직렬 큐에서 차례를 기다리고 있다는 의미다.

```
커넥션 풀 크기:    10
동시 요청:        200
풀 대기 스레드:   187 (피크, Grafana 측정값)

트랜잭션 1건 소요 시간 추정:
  TPS = 커넥션 수 / 트랜잭션당 소요 시간
  → 81.1 req/s = 10 / T  →  T ≈ 123ms

대기 위치 k번째 스레드의 예상 대기 시간 ≈ k × 123ms
  k=1  → 123ms
  k=10 → 1.23s  ≈ Grafana avg 1.78s (선두~중간 평균)
  k=20 → 2.46s
  k=40 → 4.92s  ≈ P99 5.36s (후미)
```

P99 5.36s는 대기열 후미 요청이 앞선 40여 개의 트랜잭션이 순차 완료될 때까지 기다린 결과로, 측정값과 계산이 부합한다.

---

## 4-3. Grafana avg 1.78s ≈ JMeter avg 2.075s

Phase 1에서는 JMeter avg(734ms) - Grafana avg(19ms) = **715ms**의 큰 차이가 있었다.
Phase 2에서는 JMeter avg(2,075ms) - Grafana avg(1,780ms) = **295ms**로 격차가 대폭 줄었다.

이 차이가 좁혀진 이유:

Phase 1에서 715ms는 주로 HikariCP 대기 + Tomcat 큐 + 네트워크 오버헤드였다.
Grafana는 Tomcat이 요청을 수신한 **이후**를 측정하므로, Tomcat 큐 대기와 네트워크 구간은 포함되지 않는다.
그러나 HikariCP 대기는 요청 처리 도중 발생하므로 Grafana 측정 범위 **안**에 포함된다.

Phase 1에서 Grafana avg가 19ms로 낮았던 이유는 **빠른 실패** 때문이다 — 데드락 발생 시 InnoDB가 즉시 롤백하므로 응답이 빠르게 반환됐다. 반면 Phase 2에서는 전 요청이 성공하면서 각각 락 대기 시간 전부가 Grafana 측정값에 포함됐다.

Phase 2의 나머지 295ms는 Tomcat accept queue 대기, WSL2 네트워크, JMeter 클라이언트 처리 시간이다.

---

## 4-4. Phase 1 vs Phase 2 수치 요약

| 지표 | Phase 1 | Phase 2 | 변화 |
|------|---------|---------|------|
| TPS | 177.7/s | **81.1/s** | -54% |
| Avg 응답시간 (JMeter) | 734 ms | **2,075 ms** | +2.8배 |
| P99 응답시간 (Grafana) | 81.8 ms | **5.36 s** | +65배 |
| 에러율 | 82.95% | **0%** | 해소 ✅ |
| HikariCP Pending 피크 | ≈ 0 | **187** | 병목 가시화 ✅ |
| 데이터 정합성 | 불일치 | **일치** | 보장 ✅ |

---

# 5. 문제 정리

Phase 2에서 정합성 문제와 데드락은 해소됐다. 그러나 새로운 병목이 생겼다.

| # | 문제 | 분류 |
|---|------|------|
| 1 | TPS 54% 하락 (177.7 → 81.1/s) | 성능 |
| 2 | P99 응답시간 65배 증가 (81.8ms → 5.36s) | 성능 |
| 3 | HikariCP Pending 187 — 커넥션 풀이 병목 | 성능 |

이 수치들은 공통적으로 같은 원인에서 비롯된다: **DB 락이 트랜잭션을 직렬화하면서 커넥션 풀 10개가 대기열을 소화하는 속도가 전체 처리량의 상한이 된다**.

풀 크기를 늘려도 DB row 락의 직렬화 자체는 해소되지 않는다.
근본 해결은 **DB에서 재고 차감을 원자적으로 처리하는 연산** 또는 **DB 외부에서 재고를 관리하는 구조**로 옮겨가는 것이다.

---

# 6. 개선 방향

## 6-1. Phase 3 — Redis DECR 원자 연산

**접근 방법**

```
재고를 Redis에 캐싱.
주문 시 DB 락 없이 Redis DECR 한 번으로 재고 확인 + 차감을 원자적으로 처리.
DECR 결과 < 0이면 INCR로 되돌리고 OutOfStockException.
```

Redis의 단일 스레드 이벤트 루프는 DECR를 원자 연산으로 보장한다.
여러 클라이언트가 동시에 DECR를 요청해도 내부에서 순차 처리되므로 락 없이도 정합성이 유지된다.
메모리 기반 연산이라 DB FOR UPDATE 대비 응답 속도가 압도적으로 빠르다.

**예상 효과**
- DB 락 제거 → HikariCP Pending 급감
- TPS Phase 1 수준 이상 회복
- P99 응답시간 대폭 단축

**예상 Trade-off**
- Redis 장애 시 재고 데이터 유실 위험 → AOF/RDB 설정 또는 정기 DB 동기화 필요
- DB와 Redis 간 일시적 불일치 가능성 (재고 차감과 DB 반영 사이 gap)
- 구조 복잡도 증가

---

## 6-2. 단계별 비교 전략

각 Phase에서 동일 JMeter 설정(200 threads × 10 loops)으로 측정하고, 아래 항목을 나란히 비교한다.

| 지표 | Phase 1 (기준) | Phase 2 (DB lock) | Phase 3 (Redis) |
|------|--------------|-------------------|-----------------|
| TPS | 177.7/s | **81.1/s** | ? |
| P99 응답시간 | 81.8ms | **5.36s** | ? |
| 에러율 | 82.95% | **0%** | ? |
| HikariCP Pending 피크 | ≈ 0 | **187** | ? |
| 데이터 정합성 | 불일치 | **일치** | 일치 |

---

# 7. 참고 자료

## MySQL

- [Locking Reads :: MySQL 8.0 Reference Manual](https://dev.mysql.com/doc/refman/8.0/en/innodb-locking-reads.html)
  — `SELECT ... FOR UPDATE`는 읽은 각 row에 배타 락을 설정하며, 다른 트랜잭션은 해당 row의 락 획득이 블로킹된다

## HikariCP

- [HikariCP MicrometerMetricsTracker.java](https://github.com/brettwooldridge/HikariCP/blob/dev/src/main/java/com/zaxxer/hikari/metrics/micrometer/MicrometerMetricsTracker.java)
  — `recordConnectionAcquiredNanos(elapsedAcquiredNanos)`: `getConnection()` 호출 시점부터 커넥션 획득까지 전체 대기 시간을 `hikaricp_connections_acquire_seconds`로 기록
- [HikariCP README — maximumPoolSize](https://github.com/brettwooldridge/HikariCP#frequently-used)
  — 기본값 `maximumPoolSize = 10`

## Hibernate / Spring

- [PhysicalConnectionHandlingMode :: Hibernate ORM Javadoc](https://docs.hibernate.org/stable/orm/javadocs/org/hibernate/resource/jdbc/spi/PhysicalConnectionHandlingMode.html)
  — 기본값 `AFTER_TRANSACTION`: 커넥션이 트랜잭션 종료까지 보유됨 (락 대기 포함)

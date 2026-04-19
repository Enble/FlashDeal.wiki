> **Phase 1 — 오버셀 문제 분석 및 개선 방향**
> 
> 작성일: 2026-04-15  
> 대상 브랜치: feat/3

---

# 1. 개요

Phase 1의 목표는 **동시성 제어를 적용하지 않은 상태에서 어떤 문제가 발생하는지 직접 재현하고 수치로 기록하는 것**이다.
"오버셀이 발생할 수 있다"는 이론적 이해에 그치지 않고, 실제 코드와 측정값으로 문제를 증명한 뒤 다음 단계의 근거로 삼는다.

---

# 2. 구현 — 동시성 제어 없는 주문 처리

## 2-1. 핵심 흐름

```
POST /orders
  → OrderService.placeOrder()
      1. 회원 조회 (SELECT)
      2. 상품 조회 (SELECT)
      3. 판매 시작 여부 확인
      4. 재고 확인 (if stockQuantity < quantity → throw OutOfStockException)
      5. 재고 차감 (stockQuantity -= quantity)
      6. 주문 저장 (INSERT)
      7. Commit → 상품 UPDATE + 주문 INSERT
```

## 2-2. 주요 코드

**OrderService.java**
```java
@Transactional
public OrderResponse placeOrder(OrderCreateRequest request) {
    Product product = productRepository.findById(request.productId()).orElseThrow();

    if (product.getStockQuantity() < request.quantity()) {
        throw new OutOfStockException();  // ← 재고 확인 시점
    }

    product.decreaseStock(request.quantity());  // ← 재고 차감 시점 (check와 update 사이 gap 존재)
    Order order = Order.create(member, product, request.quantity());
    return OrderResponse.from(orderRepository.save(order));
}
```

**Product.java**
```java
public void decreaseStock(int quantity) {
    this.stockQuantity -= quantity;  // 의도적으로 guard 없음 (Phase 1)
}
```

## 2-3. 의도적인 설계 결함

`@Transactional`이 적용되어 있더라도 이 구현은 안전하지 않다.
트랜잭션 격리 수준이 `READ COMMITTED`(MySQL 기본값)일 때, `SELECT`와 `UPDATE` 사이의 gap에서 다른 트랜잭션이 끼어들 수 있다.
`@Transactional`은 단일 트랜잭션의 원자성을 보장할 뿐, **복수의 트랜잭션 간 read-modify-write 원자성은 보장하지 않는다.**

> MySQL READ COMMITTED 격리 수준에서 각 SELECT는 그 시점의 커밋된 스냅샷만 읽는다(Dirty Reads = No).
> 같은 트랜잭션 내 두 번의 SELECT가 서로 다른 결과를 반환할 수 있다(Non-Repeatable Reads = Yes).
> 따라서 한 트랜잭션의 `SELECT` 이후 `UPDATE` 사이에 다른 트랜잭션이 동일 row를 변경하고 커밋하면,
> 첫 번째 트랜잭션은 이를 인식하지 못한 채 덮어쓴다.
>
> — [InnoDB Transaction Isolation Levels :: MySQL 8.0 Reference Manual](https://dev.mysql.com/doc/refman/8.0/en/innodb-transaction-isolation-levels.html)

---

# 3. 문제 정의 — 왜 오버셀이 발생하는가

## 3-1. Lost Update (갱신 손실)

```
시각   Thread A (Tx1)              Thread B (Tx2)
──────────────────────────────────────────────────
t1     SELECT stock = 100
t2                                 SELECT stock = 100
t3     check: 100 >= 1 → pass
t4                                 check: 100 >= 1 → pass
t5     UPDATE stock = 99
t6     COMMIT
t7                                 UPDATE stock = 99  ← 100에서 읽은 값으로 덮어씀
t8                                 COMMIT
──────────────────────────────────────────────────
결과: 주문 2건 생성, 실제 재고 차감 1건 (100 → 99)
```

두 트랜잭션이 같은 재고 값을 읽고 동일한 값으로 덮어쓰기 때문에, 주문 건수보다 재고 차감이 적게 일어난다.
이것이 **데이터 정합성 오류**의 본질이다: 주문 기록과 실제 재고 수치가 불일치한다.

## 3-2. MySQL InnoDB Deadlock

동시 트랜잭션이 많아지면 단순한 lost update를 넘어 **데드락**이 발생한다.

InnoDB는 FK 제약 체크 시 부모 row에 공유 락(S lock)을 암묵적으로 획득한다.
`orders`가 `product`를 FK로 참조하므로, INSERT와 UPDATE가 같은 트랜잭션 안에 묶이면 다음 흐름이 된다:

> "When a FOREIGN KEY constraint is defined, **any INSERT, UPDATE, or DELETE that requires constraint checking sets shared record-level locks on records examined to verify the constraint**, even if the constraint check fails."
>
> — [InnoDB Locks Set by Different SQL Statements :: MySQL 8.4 Reference Manual](https://dev.mysql.com/doc/refman/8.4/en/innodb-locks-set.html)

```
1. INSERT INTO orders → InnoDB, product row에 S lock 획득 (FK 제약 체크)
2. COMMIT 직전 JPA dirty checking → product row UPDATE → X lock 필요
3. Tx A와 Tx B가 동시에 같은 product row에 S lock 보유
   → 둘 다 X lock 요구 → 서로 상대의 S lock 해제를 기다림
   → InnoDB 데드락 감지 → 한쪽 강제 롤백 → 500 에러
```

고동시 환경에서는 lost update보다 이 데드락으로 인한 실패가 더 많이 발생한다.
이는 데이터 정합성 문제뿐만 아니라 **처리 성공률 자체를 크게 낮추는** 원인이 된다.

## 3-3. HikariCP Connection Contention

HikariCP 기본 풀 크기는 10이다(`maximumPoolSize` 기본값). 200개 스레드가 동시에 요청을 보내면:

> "This property controls the maximum size that the pool is allowed to reach... **Default: 10**"
>
> — [HikariCP README — maximumPoolSize](https://github.com/brettwooldridge/HikariCP#frequently-used)
- 10개 스레드만 즉시 DB 커넥션을 획득
- 190개 스레드는 커넥션을 기다림
- 대기 중 트랜잭션이 길어질수록 queue가 쌓이고 전체 응답시간이 늘어남

---

# 4. 검증

## 4-1. 방법 1 — 동시성 통합 테스트 (`OrderConcurrencyTest`)

**목적**: race condition의 존재를 코드 레벨에서 증명  
**방식**: `ExecutorService` + `CountDownLatch`로 200개 스레드 동시 실행

```java
@Test
@DisplayName("동시성 제어 없이 200개 요청을 동시에 처리하면 주문 수와 재고 차감량이 불일치한다.")
void 동시_주문_시_데이터_정합성_오류_발생() throws InterruptedException {
    // 200개 스레드 동시에 placeOrder 호출
    // 검증: orderRepository.count() > (initialStock - finalStock)
}
```

**검증 핵심**: 성공한 주문 수 > 실제 차감된 재고 수

### 결과

```
=== Phase 1 동시성 오류 재현 결과 ===
초기 재고        : 100
총 요청 수       : 200
성공 주문 수(앱)  : 38
실패 주문 수(앱)  : 162
최종 재고        : 81
실제 차감된 재고  : 19
DB 주문 건수     : 38
주문 건수 > 차감량 : 38 > 19 → 불일치 (race condition 발생)
```

> **해석**: 38건의 주문이 생성됐지만 실제로 차감된 재고는 19개다.
> 즉 19건의 주문은 재고를 차감하지 않고 order record만 남긴 셈이다.
> 이것이 lost update로 인한 데이터 정합성 오류의 직접적인 증거다.

## 4-2. 방법 2 — JMeter 부하 테스트

**목적**: 실제 HTTP 서버 환경에서 TPS, 응답시간, 에러율 측정 (Phase 간 비교 기준값 확보)  
**설정**:
- 스레드 수: 200
- Ramp-up: 5초
- Loop: 10회 (총 2,000 요청)
- 엔드포인트: `POST /orders {"memberId":1, "productId":1, "quantity":1}`

### Summary Report 결과

| 항목 | 측정값 |
|------|--------|
| Throughput | 177.7 req/s |
| Average 응답시간 | 734 ms |
| Error % | 82.95% |

<!-- 스크린샷: JMeter Summary Report -->

### jp@gc - Transactions per Second 결과

- 트랜잭션 실패가 성공에 비해 눈에 띄게 상승하는 그래프 확인

<!-- 스크린샷: jp@gc TPS 그래프 -->

## 4-3. 방법 3 — Grafana 모니터링

**대시보드**: FlashDeal - Phase Comparison  
**측정 시점**: JMeter 테스트 실행 중

### HTTP Throughput (req/s)

- 전체: 172 req/s, 성공: 62 req/s, 실패: 110 req/s

<!-- 스크린샷: HTTP Throughput 패널 -->

### HTTP Response Time

| 지표 | 측정값 |
|------|--------|
| P99 | 81.8 ms |
| P95 | 45.8 ms |
| Avg | 19.4 ms |

> **참고**: Grafana는 서버 내부 처리 시간만 측정하고, JMeter는 클라이언트 왕복 시간을 측정한다.
> JMeter Avg(734ms) - Grafana Avg(19.4ms) = **약 715ms**가 서버 외부에서 소비된 시간이다.
> 이 715ms는 주로 HikariCP 커넥션 획득 대기 시간이다.

<!-- 스크린샷: HTTP Response Time 패널 -->

### HikariCP Connections

- Idle: 10으로 고정 (Prometheus 스크레이프 간격 15s로 인해 피크 순간을 놓침)
- Active: 측정 구간 동안 ≈ 0
- **Acquire Max: 118ms** (테스트 후 약 3분간 유지) → 실제 커넥션 대기가 발생했음을 간접 증명

<!-- 스크린샷: HikariCP Connections 패널 -->

### HTTP Error Rate

- 측정 시점: **63.7%**

> **JMeter(82.95%)와 Grafana(63.7%) 에러율 차이**:  
> JMeter는 Spring Boot에 도달하지 못한 요청(Tomcat accept queue 초과 등)까지 포함.  
> Grafana는 Spring Boot가 수신한 요청 기준. 약 19%p 차이가 서버 진입 전 실패에 해당한다.

<!-- 스크린샷: HTTP Error Rate 패널 -->

### JVM CPU Usage

- 거의 변동 없음

---

# 5. 측정 결과 해석

## 5-1. 82.95% 에러율의 원인

### 왜 데드락이라고 보는가

초기 재고가 10,000개이므로 2,000건 요청에서 재고 부족(OutOfStockException)은 발생하지 않는다.
그럼에도 82.95%가 실패한다는 것은 비즈니스 로직 오류가 아니라 **DB 레벨의 오류(500)** 임을 의미한다.
별도로 실행한 통합 테스트(200개 스레드, 재고 100개)에서도 162/200 = 81%가 실패했으며,
이 패턴은 재고 상태와 무관하게 동시 요청 수에 비례해 실패율이 결정됨을 의미한다.
이는 재고 소진이나 비즈니스 규칙이 아닌 **동시 트랜잭션 간 락 충돌**이 원인임을 뒷받침한다.

### 실제 락 충돌 메커니즘

InnoDB는 외래 키 제약을 검사할 때 부모 row에 **공유 락(S lock)** 을 획득한다.
이 구현에서 `orders` 테이블은 `product`를 FK로 참조하므로:

```
1. INSERT INTO orders → InnoDB가 참조 대상 product row에 S lock 획득
2. JPA dirty checking → COMMIT 시점에 product row를 UPDATE → X lock 필요
3. 두 트랜잭션이 동시에 같은 product row에 S lock을 보유한 채 X lock을 요구
   → 서로 상대방의 S lock이 해제되길 기다림
   → InnoDB 데드락 감지 → 한쪽 강제 롤백 → 500 에러
```

핵심은 `SELECT FOR UPDATE` 없이도 **FK 제약 체크가 S lock을 암묵적으로 획득**하며,
이후 같은 row에 X lock을 요구하면 다른 트랜잭션과 순환 대기가 발생한다는 점이다.
이것은 MySQL 공식 문서에서 설명하는 알려진 패턴이다
([MySQL 8.4 Ref — 17.7.5 Deadlocks in InnoDB](https://dev.mysql.com/doc/refman/8.4/en/innodb-deadlocks.html)).

> **실제 확인**: JMeter 테스트 후 `SHOW ENGINE INNODB STATUS`의 `LATEST DETECTED DEADLOCK`을 조회한 결과,
> 위 메커니즘이 그대로 기록되어 있었다.
>
> ```
> Tx A: HOLDS product id=1 에 S lock  /  WAITING X lock
>        → UPDATE product SET stock_quantity=9645 WHERE id=1
> Tx B: HOLDS product id=1 에 S lock  /  WAITING X lock
>        → UPDATE product SET stock_quantity=9645 WHERE id=1
> ```
>
> 두 트랜잭션이 동일한 product row에 S lock을 보유한 채 X lock을 요구하다 데드락이 발생했다.
> 또한 양쪽이 `stock_quantity=9645`로 **동일한 값을 쓰려 했다**는 점에서 lost update도 동시에 확인된다.

---

## 5-2. JMeter Avg 734ms vs Grafana Avg 19.4ms

서버 내부 처리 시간은 19ms에 불과하지만 클라이언트가 응답을 받기까지 734ms가 걸렸다.
이 **715ms 차이는 단일 원인이 아니라 여러 대기 레이어의 합산**이다.

| 대기 레이어 | 추정 기여 | 설명 |
|------------|----------|------|
| **HikariCP 커넥션 대기** | ~150–360ms | 풀 10개에 200 스레드 경합. 이론값: `(대기 스레드 수 / 풀 크기) × 처리 시간` |
| **Tomcat 스레드 풀 큐** | ~100–200ms | maxThreads=200이지만, 이미 처리 중인 요청이 스레드를 점유하면 신규 요청이 대기 |
| **WSL2 네트워크 오버헤드** | ~10–50ms | JMeter(Windows) → WSL2 컨텍스트 스위칭 및 가상 네트워크 레이어 |
| **JVM/GC 오버헤드** | ~20–50ms | 고동시 환경에서 minor GC가 스레드를 일시 중단 |
| **JMeter 클라이언트 처리** | ~10–20ms | 요청 생성, 응답 파싱, 리스너 처리 |

HikariCP가 가장 큰 단일 기여 요인이지만 **전체 715ms의 20~50% 수준**이며,
나머지는 Tomcat 큐, WSL2 환경, JVM 오버헤드 등이 나눠 차지한다.

> Grafana의 `http_server_requests_seconds`는 Tomcat 스레드가 요청을 수신한 **이후**부터 응답을 반환할 때까지만 측정한다.
> 따라서 HikariCP 대기 시간은 Grafana 측정값에 포함되지만, Tomcat 큐 대기와 네트워크 오버헤드는 포함되지 않는다.
> 이것이 JMeter와 Grafana의 측정 범위 차이다.

## 5-3. Phase 1 Baseline 수치 요약

| 지표 | 값 | 비고 |
|------|-----|------|
| TPS (전체) | 177.7 req/s | 성공 + 실패 합산 |
| Avg 응답시간 (클라이언트) | 734 ms | JMeter 측정 |
| P99 응답시간 (서버 내부) | 81.8 ms | Grafana 측정 |
| 에러율 | 82.95% | 데드락 포함 |
| 성공률 | ~17% | |
| HikariCP Acquire Max | 118 ms | 피크 커넥션 대기 |
| 실제 재고 차감 / 성공 주문 | 19 / 38 | 통합 테스트 기준, 2:1 불일치 |

---

# 6. 문제 정리

| # | 문제 | 분류 |
|---|------|------|
| 1 | 주문 건수 > 실제 재고 차감 (lost update) | 데이터 정합성 |
| 2 | 동시 UPDATE 충돌로 대량 데드락 발생 → 82% 실패율 | 처리 안정성 |
| 3 | HikariCP 커넥션 경합 → 응답시간 734ms | 성능 |

---

# 7. 개선 방향

## 7-1. Phase 2 — DB 락 (`SELECT FOR UPDATE`)

**접근 방법**

```java
// 비관적 락으로 product row를 읽는 시점에 락 획득
@Lock(LockModeType.PESSIMISTIC_WRITE)
Optional<Product> findById(Long id);
```

`SELECT ... FOR UPDATE`를 사용하면 트랜잭션이 product row를 읽는 순간 배타 락을 획득한다.
다른 트랜잭션은 이 락이 해제(COMMIT/ROLLBACK)될 때까지 대기하므로, read-modify-write가 직렬화된다.

**예상 효과**
- 데드락 소멸 → 성공률 대폭 향상
- 데이터 정합성 보장 (주문 건수 = 재고 차감량)

**예상 Trade-off**

| 지표 | Phase 1 | Phase 2 예상 |
|------|---------|-------------|
| 에러율 | 82.95% | 낮아짐 |
| TPS | 177.7/s | 하락 예상 |
| 응답시간 P99 | 81.8ms | 상승 예상 |
| HikariCP Pending | ≈ 0 (측정 안 됨) | 급등 예상 |

DB 락은 트랜잭션이 product row를 점유하는 동안 다른 모든 트랜잭션을 블로킹한다.
커넥션 풀(10개)이 모두 락 대기 상태의 트랜잭션으로 채워지면, HikariCP Pending이 증가하고 TPS가 감소한다.
이것이 **"DB 락만으로는 고동시 환경을 감당하기 어렵다"는 근거**가 되고, Phase 3(Redis)로 넘어가는 정량적 이유가 된다.

---

## 7-2. Phase 3 — Redis DECR 원자 연산

**접근 방법**

```
재고를 Redis에 캐싱. 주문 시 DB 조회 없이 Redis DECR 한 번으로 재고 확인 + 차감을 원자적으로 처리.
DECR 결과가 0 미만이면 INCR로 되돌리고 OutOfStockException.
```

**예상 효과**
- DB 락 없이 원자적 재고 차감 → 데드락 없음
- 메모리 기반 연산이라 응답시간 대폭 단축
- TPS Phase 1 수준 이상 회복 기대

**예상 Trade-off**
- Redis 장애 시 재고 데이터 유실 위험 → AOF/RDB 설정 또는 정기 DB 동기화 필요
- DB와 Redis 간 일시적 불일치 가능 (재고를 Redis에서만 차감하고 DB 반영이 지연되는 구간)
- 구조 복잡도 증가

---

## 7-3. 단계별 비교 전략

각 Phase에서 동일 JMeter 설정(200 threads × 10 loops)으로 측정하고, 아래 항목을 나란히 비교한다.

| 지표 | Phase 1 (기준) | Phase 2 (DB lock) | Phase 3 (Redis) |
|------|--------------|-------------------|-----------------|
| TPS | 177.7/s | ? | ? |
| P99 응답시간 | 81.8ms | ? | ? |
| 에러율 | 82.95% | ? | ? |
| HikariCP Pending Max | ≈ 0 | ? | ? |

---

# 8. 참고 자료

## MySQL

- [InnoDB Transaction Isolation Levels :: MySQL 8.0 Reference Manual](https://dev.mysql.com/doc/refman/8.0/en/innodb-transaction-isolation-levels.html)
  — READ COMMITTED 격리 수준: Dirty Reads = No, Non-Repeatable Reads = Yes
- [InnoDB Locks Set by Different SQL Statements :: MySQL 8.4 Reference Manual](https://dev.mysql.com/doc/refman/8.4/en/innodb-locks-set.html)
  — FK 제약 체크 시 부모 row에 shared record-level lock 획득 (INSERT/UPDATE/DELETE 모두 해당)
- [Deadlocks in InnoDB :: MySQL 8.4 Reference Manual](https://dev.mysql.com/doc/refman/8.4/en/innodb-deadlocks.html)
  — InnoDB 데드락 감지 및 롤백 동작

## HikariCP

- [HikariCP README — maximumPoolSize](https://github.com/brettwooldridge/HikariCP#frequently-used)
  — 기본값 `maximumPoolSize = 10`

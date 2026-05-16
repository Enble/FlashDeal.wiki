# 1. 개요

Phase 3에서 Redis DECR 원자 연산으로 재고 차감 문제를 해결했다.
그러나 DECR은 단일 값을 원자적으로 증감하는 데 특화된 연산이다.
**복수 조건을 검증한 뒤 처리**하는 시나리오에는 적용할 수 없다.

쿠폰 발급이 그 전형적인 사례다.

```
1. 이미 발급받은 회원인지 확인     (existsByCouponIdAndMemberId)
2. 잔여 수량 확인                (countByCouponId >= totalQuantity)
3. 발급 처리                    (couponIssuanceRepository.save)
```

세 단계 사이에 다른 스레드가 끼어들면 수량 초과 발급(oversell)이 발생한다.
DECR로는 이 다단계 임계 구역을 보호할 수 없다.

Phase 4의 목표는 다음과 같다.
1. 동시성 제어 없이 쿠폰 발급 → oversell을 수치로 재현한다
2. Redisson 분산 락으로 임계 구역 보호 → 정확한 수량 제한을 수치로 확인한다
3. DB 락(`SELECT FOR UPDATE`) 대비 Redisson을 선택한 근거를 기록한다

---

# 2. 구현

## 2-1. 핵심 흐름

```
POST /coupons/{couponId}/issue-with-lock
  → CouponService.issueWithLock()
      1. Redisson RLock 획득 (tryLock, waitTime=3s, leaseTime=3s)
         → 획득 실패 시 CouponExhaustedException (대기 타임아웃)
      2. CouponIssueProcessor.issue() 호출 (@Transactional)
         ① 쿠폰 조회 (SELECT)
         ② 회원 조회 (SELECT)
         ③ 중복 발급 확인 (existsByCouponIdAndMemberId)
         ④ 잔여 수량 확인 (countByCouponId)
         ⑤ 발급 처리 (INSERT coupon_issuance)
      3. 락 해제 (lock.unlock)
```

## 2-2. `CouponIssueProcessor` 분리 — Spring AOP 자기 호출 문제

`CouponService`에서 `@Transactional` 메서드를 직접 호출하면 Spring AOP 프록시를 통하지 않아 트랜잭션이 시작되지 않는다.
`issueWithLock()`은 `@Transactional`이 없고, 내부에서 트랜잭션이 있는 `issue()`를 호출해야 한다.
이 경우 같은 빈 내부에서 호출하면 `this.issue()` 형태가 되어 프록시가 개입하지 못한다.

> Spring Framework 공식 문서:
> "In proxy mode (which is the default), **only external method calls** coming in through the proxy are intercepted.
> This means that self-invocation (in effect, a method within the target object calling another method of the target object)
> **does not lead to an actual transaction at runtime** even if the invoked method is marked with `@Transactional`."
>
> — [Using @Transactional :: Spring Framework Reference](https://docs.spring.io/spring-framework/reference/data-access/transaction/declarative/annotations.html)

해결: 트랜잭션이 필요한 임계 구역을 별도 Spring 컴포넌트(`CouponIssueProcessor`)로 추출.
공식 문서도 동일한 해결책을 권장한다: 호출 대상 메서드를 별도 빈으로 분리해 주입하면 호출이 반드시 프록시를 거친다.

```
락 획득 → [CouponIssueProcessor.issue() 호출 → TX 시작 → 조회/검증/저장 → TX 커밋] → 락 해제
```

이 순서가 중요하다. TX 커밋이 완료된 후 락을 해제해야 다음 스레드가 정합성이 반영된 상태를 읽을 수 있다.

## 2-3. 주요 코드

**CouponService.java — 락 적용 버전**
```java
private static final String COUPON_LOCK_PREFIX = "lock:coupon:";
private static final long WAIT_TIME = 3L;
private static final long LEASE_TIME = 3L;

public CouponIssueResponse issueWithLock(Long couponId, Long memberId) {
    RLock lock = redissonClient.getLock(COUPON_LOCK_PREFIX + couponId);
    try {
        if (!lock.tryLock(WAIT_TIME, LEASE_TIME, TimeUnit.SECONDS)) {
            throw new CouponExhaustedException();
        }
        return couponIssueProcessor.issue(couponId, memberId);
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new CouponExhaustedException();
    } finally {
        if (lock.isHeldByCurrentThread()) {
            lock.unlock();
        }
    }
}
```

**CouponIssueProcessor.java — 트랜잭션 임계 구역**
```java
@Transactional
public CouponIssueResponse issue(Long couponId, Long memberId) {
    Coupon coupon = couponRepository.findById(couponId).orElseThrow(CouponNotFoundException::new);
    Member member = memberRepository.findById(memberId).orElseThrow(MemberNotFoundException::new);
    if (couponIssuanceRepository.existsByCouponIdAndMemberId(couponId, memberId))
        throw new AlreadyIssuedException();
    long issuedCount = couponIssuanceRepository.countByCouponId(couponId);
    if (issuedCount >= coupon.getTotalQuantity())
        throw new CouponExhaustedException();
    CouponIssuance issuance = couponIssuanceRepository.save(CouponIssuance.create(coupon, member));
    return CouponIssueResponse.from(issuance);
}
```

## 2-4. `tryLock` 파라미터 설정 근거

| 파라미터 | 값 | 근거 |
|----------|----|------|
| `waitTime` | 3s | 락 경합이 심할 때 무한 대기 방지. 3초 초과 시 즉시 실패 반환 |
| `leaseTime` | 3s | WatchDog 비활성화 + 명시적 TTL. 앱 크래시 시 최대 3초 후 자동 해제 |

**WatchDog와 leaseTime의 관계**:
`leaseTime`을 -1로 설정하면 Redisson WatchDog가 활성화되어 락 TTL을 자동 연장한다.
`leaseTime`을 명시적으로 설정하면 WatchDog가 비활성화되고, 해당 시간 후 락이 자동 해제된다.
이 프로젝트의 임계 구역은 수십 ms 내에 완료되므로 WatchDog 없이 고정 TTL(3s)로 충분하다.
데드락 방지 측면에서도 leaseTime이 더 예측 가능한 동작을 제공한다.

> Redisson 공식 문서:
> "If Redisson instance which acquired lock crashes then such lock could hang forever in acquired state.
> To avoid this Redisson maintains lock watchdog, it prolongs lock expiration while lock holder Redisson instance is alive."
>
> "RLock object watchdog timeout in milliseconds.
> **This parameter is only used if an RLock object is acquired without the leaseTimeout parameter.**"
>
> "By default lock watchdog timeout is **30 seconds** and can be changed through Config.lockWatchdogTimeout setting."
> (내부적으로 WatchDog는 watchdogTimeout의 약 1/3 주기, 즉 기본 ~10초마다 TTL을 갱신한다.)
>
> "When a leaseTime parameter is specified during lock acquisition,
> after the specified time interval **locked lock will be released automatically**."
>
> — [Locks and Synchronizers :: Redisson Reference Guide](https://redisson.pro/docs/data-and-services/locks-and-synchronizers/)  
> — [Configuration :: Redisson Reference Guide](https://redisson.pro/docs/configuration/)

## 2-5. DB 락 vs Redisson 분산 락

| 구분 | DB 락 (SELECT FOR UPDATE) | Redisson 분산 락 |
|------|--------------------------|----------------|
| 락 보유 자원 | HikariCP 커넥션 (트랜잭션 종료까지) | Redis 키 (TTL 기반) |
| 커넥션 압박 | 락 대기 중에도 커넥션 점유 → Pending 급등 | 락 대기 중 커넥션 불필요 |
| 타임아웃 | 별도 설정 필요 | `tryLock(waitTime)` 기본 제공 |
| 데드락 방지 | 별도 설정 필요 | `leaseTime` TTL 자동 해제 |
| MSA 적용 | 동일 DB 인스턴스에 의존 | 분산 환경에서도 동작 |
| 복잡도 | 낮음 | 높음 (Redis 의존성 추가) |

**커넥션 압박이 핵심 근거**: DB 락은 락 대기 중에도 HikariCP 커넥션을 점유한다.
500개 스레드가 동시에 락 대기하면 Phase 2에서 확인했던 Pending 급등이 재발한다.
Redisson은 Redis에서 락을 관리하므로, DB 커넥션은 실제 INSERT 시점에만 획득한다.
Phase 4 측정 결과 이 차이가 HikariCP acquire time에서 직접 확인됐다 (122ms → 0.701ms).

> Spring/Hibernate 공식 동작:
> Hibernate는 트랜잭션 시작 시점에 DB 커넥션을 즉시(eagerly) 획득한다.
> 이는 auto-commit 모드를 비활성화하기 위해 반드시 필요한 동작이다.
> 기본 커넥션 반환 시점은 `AFTER_TRANSACTION` — 트랜잭션이 완전히 종료될 때까지 커넥션이 보유된다.
> 따라서 `SELECT FOR UPDATE`로 락을 기다리는 동안에도 HikariCP 커넥션은 반환되지 않는다.
>
> — [PhysicalConnectionHandlingMode :: Hibernate ORM Javadoc](https://docs.hibernate.org/stable/orm/javadocs/org/hibernate/resource/jdbc/spi/PhysicalConnectionHandlingMode.html)  
> — [Spring Transaction and Connection Management (Vlad Mihalcea)](https://vladmihalcea.com/spring-transaction-connection-management/)

---

# 3. 검증

## 3-1. 동시성 통합 테스트

### CouponConcurrencyTest — 락 없는 버전 oversell 재현

**설정**: 200 스레드, 쿠폰 한도 100, 스레드별 고유 memberId

```
=== 락 없는 버전 결과 ===
총 요청 수   : 200
실제 발급 건수 : 102  ← 한도 초과 (oversell)
```

`countByCouponId()` 체크와 INSERT 사이에 다른 스레드가 끼어들어 동시에 체크를 통과한다.

```java
assertThat(issuanceCount).isGreaterThan(TOTAL_QUANTITY);  // PASS
```

### CouponLockConcurrencyTest — Redisson 락 정합성 확인

**설정**: 200 스레드, 쿠폰 한도 100, `issueWithLock()` 사용

```
=== Redisson 락 적용 결과 ===
총 요청 수   : 200
실제 발급 건수 : 100  ← 정확히 한도
```

```java
assertThat(issuanceCount).isEqualTo(TOTAL_QUANTITY);  // PASS
```

---

## 3-2. JMeter 부하 테스트

**설정**: 스레드 500 / Ramp-up 5s / Loop 1회 / 쿠폰 한도 300 / 스레드별 고유 memberId

### Summary Report

| 항목 | 락 없는 버전 | Redisson 락 |
|------|------------|------------|
| Throughput | 100.1/sec | 93.8/sec |
| Average 응답시간 | **33 ms** | 672 ms |
| Error % | 39.8% | **40%** |

에러율이 동일한 이유: 양쪽 모두 한도 300을 초과하는 200건이 `CouponExhaustedException`으로 실패한다.
차이는 에러율이 아니라 **실제 발급 건수**다 (아래 Prometheus 확인).

### jp@gc — Transactions per Second

- **락 없는 버전**: 처음 2초 전부 success (~95 TPS), 3초부터 전부 failure

![phase4-1-jpgc](https://github.com/user-attachments/assets/fb251f2c-54d9-45a2-865a-d49007079a24)

- **Redisson 락**: 처음 3초 전부 success (~80 TPS), 4초부터 전부 failure

![phase4-2-jpgc](https://github.com/user-attachments/assets/a7ed7aaf-1796-48d6-9b1b-6544bfc835f5)

Redisson에서 성공 구간이 더 길고 TPS가 낮은 이유: 락 직렬화로 단위 시간당 처리 가능한 건수가 줄었기 때문이다.

---

## 3-3. Prometheus 실측 — 핵심 지표

Prometheus에서 직접 카운터를 확인해 발급 건수를 검증했다.

```
# 락 없는 버전 (/coupons/{couponId}/issue)
SUCCESS (201) : 301건  ← 한도 300 초과 (oversell 1건)
CLIENT_ERROR (400) : 199건

# Redisson 락 (/coupons/{couponId}/issue-with-lock)
SUCCESS (201) : 300건  ← 정확히 한도
CLIENT_ERROR (400) : 200건
```

---

## 3-4. Grafana 모니터링

- 락 없는 버전

![phase4-1-grafana](https://github.com/user-attachments/assets/096244f4-a35a-43ef-ba2b-1cccb36d53ce)

- Redisson 락

![phase4-2-grafana](https://github.com/user-attachments/assets/3c8a6bb0-9e1a-4777-8f65-4ebde1344d05)

### HTTP Throughput (req/s)

| 지표 | 락 없는 버전 | Redisson 락 |
|------|------------|------------|
| 피크 TPS | 8.80 req/s | 6.33 req/s |

---

### HTTP Response Time

| 지표 | 락 없는 버전 | Redisson 락 | 변화 |
|------|------------|------------|------|
| P99 | 59.1 ms | 1.89 s | +3,100% |
| P95 | 39.0 ms | 1.55 s | +3,875% |
| Avg (Grafana) | 19.2 ms | 831 ms | +4,228% |

응답시간 급등의 원인: Redisson 락이 요청을 직렬화하므로, 뒤늦게 합류한 스레드는 앞선 스레드의 임계 구역 실행을 기다린다.
쿠폰 소진 후 들어온 스레드들은 `waitTime(3s)` 동안 락 획득을 시도하다 타임아웃되어 P99가 1.89s까지 치솟는다.

<!-- 스크린샷: HTTP Response Time 패널 (Phase 4 — 락 없는 버전) -->
<!-- 스크린샷: HTTP Response Time 패널 (Phase 4 — Redisson 락) -->

---

### HikariCP Connections

양쪽 모두 active 0 / pending 0 유지. 쿠폰 발급은 SELECT + INSERT로 DB 커넥션을 매우 짧게 보유하므로 Prometheus 스크레이프 시점에 이미 반환된 상태다.

---

### HikariCP Connection Acquire Time (ms)

| 지표 | 락 없는 버전 | Redisson 락 |
|------|------------|------------|
| Max | **122 ms** | **0.701 ms** |
| Avg | 14.8 ms | 0.024 ms |

**이것이 Redisson의 가장 명확한 부수 효과다.**

락 없는 버전에서 500개 스레드가 동시에 DB를 직접 타격하면 커넥션 획득 경쟁이 발생해 max 122ms가 나왔다.
Redisson 락으로 직렬화하면 한 번에 1개 스레드만 DB에 접근하므로 커넥션을 즉시 획득할 수 있고 max 0.701ms로 떨어진다.

<!-- 스크린샷: HikariCP Acquire Time 패널 (Phase 4 — 비교) -->

---

### HTTP Error Rate

양쪽 모두 Grafana 패널에서 0% 표시. 이는 표시 이슈다.
`CouponExhaustedException`은 400(BAD_REQUEST)을 반환하고, Prometheus는 이를 `outcome="CLIENT_ERROR"`로 기록한다.
대시보드 에러율 수식이 `[30s]` rate 창과 테스트 종료 타이밍이 맞지 않아 0%로 표시됐다.
실제 에러율은 Prometheus 카운터로 직접 확인 (락 없음 39.8%, Redisson 40%).

---

### JVM Process CPU

| 버전 | Process CPU 피크 |
|------|----------------|
| 락 없는 버전 | 9.79% |
| Redisson 락 | 13.3% |

Redisson 버전이 CPU를 더 쓰는 이유는 Redis와의 락 획득/해제 통신이 추가되기 때문이라고 추측한다.
다만 로컬 환경에서의 측정이므로 실제 운영 환경에서는 네트워크 레이턴시와 Redis 서버 부하에 따라 CPU 사용량이 달라질 수 있다.

<!-- 스크린샷: JVM CPU 패널 (Phase 4) -->

---

# 4. 측정 결과 해석

## 4-1. oversell 발생 메커니즘 (락 없는 버전)

```
Thread A: countByCouponId() = 299  → 300 미만 → 통과
Thread B: countByCouponId() = 299  → 300 미만 → 통과 (A의 INSERT가 아직 커밋 전)
Thread A: INSERT coupon_issuance → 300번째 발급
Thread B: INSERT coupon_issuance → 301번째 발급 (oversell)
```

MySQL 기본 격리 수준(READ COMMITTED)에서 A의 INSERT가 커밋되기 전 B가 SELECT를 실행하면
B는 A의 행을 볼 수 없어 count=299로 동일하게 읽는다.

> MySQL 공식 문서 — READ COMMITTED 격리 수준 정의:
> Dirty Reads = **No** (커밋된 데이터만 읽힌다), Non-Repeatable Reads = **Yes**.
> 각 SELECT는 해당 시점의 fresh snapshot을 읽으므로, 아직 커밋되지 않은 다른 트랜잭션의 INSERT는 보이지 않는다.
>
> — [InnoDB Transaction Isolation Levels :: MySQL 8.0 Reference Manual](https://dev.mysql.com/doc/refman/8.0/en/innodb-transaction-isolation-levels.html)

## 4-2. Redisson 락이 oversell을 막는 원리

```
Thread A: tryLock("lock:coupon:1") → 획득 성공
Thread B: tryLock("lock:coupon:1") → 대기 (A가 보유 중)
Thread A: count=299 → INSERT → count=300 → COMMIT → unlock
Thread B: 락 획득 → count=300 → 300 >= 300 → CouponExhaustedException
```

락으로 직렬화하면 A의 커밋이 완료된 후 B가 SELECT를 실행하므로 정확한 count를 읽는다.

## 4-3. issuedQuantity 제거 — deadlock 방지

초기 설계에서는 `Coupon` 엔티티에 `issuedQuantity` 컬럼을 두고 발급 시마다 `+1` UPDATE를 했다.
500개 스레드가 동시에 같은 Coupon 행을 UPDATE하면 MySQL InnoDB X 락 경쟁으로 deadlock이 발생했다.
`CouponConcurrencyTest`에서 200스레드 테스트 시 49건만 성공한 것이 이 deadlock의 증거다.

해결: `issuedQuantity` 컬럼 제거, 수량 확인은 `countByCouponId()` 집계 쿼리로 대체.
Coupon 행 UPDATE가 없어지므로 행 락 경쟁 자체가 사라진다.

## 4-4. 전 단계 비교 요약

| 지표 | 락 없는 버전 | Redisson 락 |
|------|------------|------------|
| **실제 발급 건수 (한도 300)** | **301건 (oversell)** | **300건 (정확)** |
| Avg 응답시간 (JMeter) | 33 ms | 672 ms |
| P99 (Grafana) | 59.1 ms | 1.89 s |
| HikariCP acquire max | **122 ms** | **0.701 ms** |
| Error % (JMeter) | 39.8% | 40% |

락이 해결하는 것은 에러율이 아니라 **발급 정합성**이다.
500명이 300개 쿠폰을 경쟁하면 200명은 어느 방식이든 실패한다.
Redisson이 보장하는 것은 "정확히 300명만 성공한다"는 것이다.

---

# 5. 참고 자료

## Redisson

- [Locks and Synchronizers :: Redisson Reference Guide](https://redisson.pro/docs/data-and-services/locks-and-synchronizers/)
  — WatchDog 동작 원리, tryLock 파라미터, leaseTime 명시 시 WatchDog 비활성화
- [Configuration :: Redisson Reference Guide](https://redisson.pro/docs/configuration/)
  — `lockWatchdogTimeout` 기본값 30,000ms
- [Distributed locks and synchronizers :: Redisson GitHub Wiki](https://github.com/redisson/redisson/wiki/8.-Distributed-locks-and-synchronizers/)

## Spring Framework

- [Using @Transactional :: Spring Framework Reference](https://docs.spring.io/spring-framework/reference/data-access/transaction/declarative/annotations.html)
  — 프록시 모드에서 self-invocation은 트랜잭션이 시작되지 않음을 공식 명시
- [Proxying Mechanisms :: Spring Framework Reference](https://docs.spring.io/spring-framework/reference/core/aop/proxying.html)
  — `this.method()` 호출이 AOP 프록시를 우회하는 이유

## Hibernate / HikariCP

- [PhysicalConnectionHandlingMode :: Hibernate ORM Javadoc](https://docs.hibernate.org/stable/orm/javadocs/org/hibernate/resource/jdbc/spi/PhysicalConnectionHandlingMode.html)
  — 기본값 `AFTER_TRANSACTION`: 커넥션이 트랜잭션 종료까지 보유됨
- [Spring Transaction and Connection Management — Vlad Mihalcea](https://vladmihalcea.com/spring-transaction-connection-management/)
  — Hibernate eager connection acquisition 동작 설명
- [About Pool Sizing :: HikariCP Wiki](https://github.com/brettwooldridge/HikariCP/wiki/About-Pool-Sizing)
  — 락 경합 환경에서의 커넥션 풀 사이징 고려사항

## MySQL

- [InnoDB Transaction Isolation Levels :: MySQL 8.0 Reference Manual](https://dev.mysql.com/doc/refman/8.0/en/innodb-transaction-isolation-levels.html)
  — READ COMMITTED: Dirty Reads = No, Non-Repeatable Reads = Yes

## Spring Retry

- [Spring Retry — @Retryable](https://docs.spring.io/spring-retry/reference/)

# 1. 개요

Phase 3의 목표는 두 가지다.

1. Redis DECR 원자 연산으로 Phase 2의 HikariCP 병목(Pending 187, P99 5.36s)을 해소한다.
2. 재고 차감을 DB 외부(Redis)로 옮겼을 때 정합성이 유지되는지, 처리량이 어떻게 달라지는지 수치로 기록한다.

Phase 2가 "락으로 정합성을 지킬 수 있다"는 증명이었다면,
Phase 3는 "락 없이도 원자성을 보장할 수 있고 성능 비용이 없다"는 것을 측정으로 확인한다.

---

# 2. 구현 — Redis DECR 적용

## 2-1. 핵심 흐름

```
POST /orders
  → OrderService.placeOrder()
      1. 회원 조회 (SELECT)
      2. 상품 조회 (SELECT, 락 없음)             ← Phase 2에서 변경: FOR UPDATE 제거
      3. 판매 시작 여부 확인
      4. Redis DECR 재고 차감 시도               ← Phase 3 신규: 원자 연산
         → DECR 결과 < 0 → INCR 복구 + OutOfStockException
      5. 주문 저장 (INSERT)
```

Phase 2에서 `SELECT ... FOR UPDATE`가 담당하던 "읽기-수정-쓰기 직렬화"를 Redis DECR 한 번으로 대체한다.
DB 커넥션은 INSERT에만 사용되므로 락 대기 없이 즉시 반환된다.

## 2-2. 주요 코드

**StockService.java**
```java
@Service
@RequiredArgsConstructor
public class StockService {
    private static final String STOCK_KEY_PREFIX = "stock:";
    private final StringRedisTemplate redisTemplate;

    public void initStock(Long productId, int quantity) {
        redisTemplate.opsForValue().set(stockKey(productId), String.valueOf(quantity));
    }

    public boolean decrease(Long productId, int quantity) {
        Long remaining = redisTemplate.opsForValue().decrement(stockKey(productId), quantity);
        if (remaining == null || remaining < 0) {
            redisTemplate.opsForValue().increment(stockKey(productId), quantity);  // 복구
            return false;
        }
        return true;
    }
}
```

**OrderService.java (Phase 3)**
```java
@Transactional
public OrderResponse placeOrder(OrderCreateRequest request) {
    Member member = memberRepository.findById(request.memberId())
            .orElseThrow(MemberNotFoundException::new);
    Product product = productRepository.findById(request.productId())
            .orElseThrow(ProductNotFoundException::new);  // 락 없는 단순 SELECT
    if (!product.isSaleStarted()) throw new SaleNotStartedException();
    if (!stockService.decrease(request.productId(), request.quantity())) throw new OutOfStockException();
    Order order = Order.create(member, product, request.quantity());
    return OrderResponse.from(orderRepository.save(order));
}
```

## 2-3. 원자성 보장 원리

Redis 6.0 이후 I/O 스레드가 다중화됐지만 **명령 실행은 여전히 단일 스레드**에서 순차 처리된다.
클라이언트 100개가 동시에 DECR를 요청해도, Redis 내부에서는 한 번에 하나의 DECR가 실행된다.

> Redis 6.0 공식 블로그:
> "By delegating the time spent reading and writing to I/O sockets over to other threads,
> the Redis process can devote more cycles to manipulating, storing, and retrieving data.
> **This improvement retains the transactional characteristics of previous versions.**"
>
> — [Diving Into Redis 6.0 | Redis Blog](https://redis.io/blog/diving-into-redis-6/)

```
클라이언트 A: DECR stock:1  → Redis 내부 큐
클라이언트 B: DECR stock:1  → Redis 내부 큐
클라이언트 C: DECR stock:1  → Redis 내부 큐

Redis 실행 스레드:
  A: 100 → 99  (반환: 99)
  B: 99  → 98  (반환: 98)
  C: 98  → 97  (반환: 97)
```

read-modify-write가 Redis 내부에서 원자적으로 완료되므로,
DB의 SELECT FOR UPDATE처럼 외부 락 메커니즘 없이도 정합성이 유지된다.

---

# 3. 검증

## 3-1. 방법 1 — 동시성 통합 테스트 (`OrderConcurrencyTest`)

**목적**: Redis DECR 적용 후 데이터 정합성 코드 레벨 증명  
**방식**: 200개 스레드 동시 실행, 재고 100개

```
=== Phase 3 Redis DECR 결과 ===
초기 재고        : 100
총 요청 수       : 200
성공 주문 수(앱)  : 100
실패 주문 수(앱)  : 100
Redis 잔여 재고  : 0
Redis 차감량     : 100
DB 주문 건수     : 100
주문 건수 == Redis 차감량 : 100 == 100 → 일치 (정합성 보장)
```

재고(100개)를 초과하는 요청은 DECR 후 음수가 되는 즉시 INCR 복구 + OutOfStockException으로 거부됐다.
주문 건수 = Redis 차감량 = 초기 재고 — 오버셀 없음.

---

## 3-2. 방법 2 — JMeter 부하 테스트

**설정**: 스레드 200 / Ramp-up 5s / Loop 10회 (총 2,000 요청) / 재고 10,000개

### Summary Report 결과

| 항목 | Phase 1 | Phase 2 | Phase 3 | 변화 (vs P2) |
|------|---------|---------|---------|------------|
| Throughput | 177.7 req/s | 81.1 req/s | **389 req/s** | +380% (+4.8×) |
| Average 응답시간 | 734 ms | 2,075 ms | **44 ms** | -98% |
| Error % | 82.95% | 0% | **0%** | 유지 ✅ |

---

### jp@gc - Transactions per Second 결과

- 성공 트랜잭션이 완만히 상승하며 평균 **405 TPS** 유지
- 실패 0 — 에러 없는 안정적인 처리

![phase3-jpgc](https://github.com/user-attachments/assets/a4f7d104-2596-41db-9a49-b1324bcbc6f6)

---

## 3-3. 방법 3 — Grafana 모니터링

### HTTP Throughput (req/s)

- 피크: **268 req/s**

JMeter 집계 389/sec와 차이가 나는 이유:
JMeter는 전체 테스트 구간(~5초)의 평균 처리량을 보고하고,
Grafana는 Prometheus 15초 스크레이프 창 안에서의 순간 최대값을 보여준다.
총 요청 2,000건이 약 5초에 집중되면, 15초 창으로 평균을 내면 실제보다 낮게 측정된다.

![phase3-grafana](https://github.com/user-attachments/assets/e55cbb86-40cc-40d0-8910-6375355ab955)

---

### HTTP Response Time

| 지표 | Phase 1 | Phase 2 | Phase 3 | 변화 (vs P2) |
|------|---------|---------|---------|------------|
| P99 | 81.8 ms | 5.36 s | **44.2 ms** | -99.2% (~121×) |
| P95 | 45.8 ms | 3.33 s | **32.8 ms** | -99.0% |
| Avg | 19.4 ms | 1.78 s | **15.1 ms** | -99.2% |

> **Grafana avg(15.1ms) vs JMeter avg(44ms)**: 약 29ms 차이.
> Grafana `http.server.requests`는 Tomcat이 서블릿 스레드로 디스패치한 이후만 측정한다.
> JMeter 집계에는 Tomcat accept queue 대기 + 네트워크 + 클라이언트 처리 시간이 추가로 포함된다.
> Phase 2에서의 295ms 격차(JMeter 2,075ms - Grafana 1,780ms)가 29ms로 대폭 줄었다는 것은
> Tomcat 큐 대기 자체도 크게 줄었음을 의미한다 — HikariCP 병목이 제거되면서 서블릿 스레드가 빠르게 회전하기 때문이다.

<!-- 스크린샷: HTTP Response Time 패널 (Phase 3) -->

---

### HikariCP Connections

| 지표 | Phase 1 | Phase 2 | Phase 3 |
|------|---------|---------|---------|
| Active (피크) | ≈ 0 | **10** (풀 전체) | **≈ 0** |
| Pending (피크) | ≈ 0 | **187** | **≈ 0** |

Phase 2에서 풀 전체가 락 대기 상태였던 것과 달리,
Phase 3에서는 Grafana idle 10 / active 0이 계속 유지됐다.

`active 0`이 유지되는 이유:
Redis가 재고 게이트를 담당하므로 DB 커넥션은 INSERT에만 사용된다.
INSERT는 수 ms 내에 완료되므로 커넥션이 극히 짧게 보유된다.
테스트 구간이 약 5초에 불과한데, Prometheus가 15초 간격으로 스크레이프하면
측정 시점에 이미 커넥션이 반환된 상태일 가능성이 높다.

<!-- 스크린샷: HikariCP Connections 패널 (Phase 3) -->

---

### HikariCP Connection Acquire Time (ms)

| 지표 | Phase 2 | Phase 3 |
|------|---------|---------|
| Avg | 1.69 ms | **1.27 ms** |
| Max | 6.32 ms | **49.1 ms** |

Phase 3 max 49.1ms는 Phase 2 max 6.32ms보다 높지만, 이는 측정 맥락이 다르다.
Phase 2의 6.32ms는 앞서 설명했듯 Prometheus 스크레이프 타이밍으로 인한 피크 미포착 가능성이 있다.
Phase 3의 49.1ms는 초기 커넥션 연결 또는 Redis 응답 포함 시점의 일시적 spike일 가능성이 높다.
avg 1.27ms는 실제 운영 구간에서 커넥션 획득에 대기가 거의 없었음을 보여준다.

<!-- 스크린샷: HikariCP Acquire Time 패널 (Phase 3) -->

---

### HTTP Error Rate

- **0%** — 정합성 보장 상태에서 에러 없음

<!-- 스크린샷: HTTP Error Rate 패널 (Phase 3) -->

---

### JVM CPU Usage

| 지표 | Phase 2 | Phase 3 |
|------|---------|---------|
| System CPU (피크) | 44.3% | **50.2%** |
| Process CPU (피크) | 5.75% | **12.8%** |

Process CPU가 5.75% → 12.8%로 증가했다.
Phase 2에서는 대부분의 시간이 락 대기(I/O wait, CPU 비점유)였다.
Phase 3에서는 락 대기 없이 실제 연산(Redis 요청, DB INSERT, 직렬화)이 빠르게 처리되어
단위 시간당 CPU가 더 많이 사용됐다.
처리량 대비 CPU 사용률이 오른 것이 아니라, **응답이 빨라지면서 같은 시간에 더 많은 요청을 처리한 결과**다.

<!-- 스크린샷: JVM CPU Usage 패널 (Phase 3) -->

---

# 4. 측정 결과 해석

## 4-1. HikariCP 병목 해소 메커니즘

Phase 2의 병목 구조:

```
200개 요청
  → HikariCP 10개 커넥션 획득
  → SELECT ... FOR UPDATE (X lock)
  → 커넥션 + X lock을 COMMIT까지 계속 보유
  → 나머지 190개 스레드 대기 (Pending 187)
```

Phase 3의 구조:

```
200개 요청
  → Redis DECR (수십 μs, 단일 스레드 실행)
     └─ 재고 없으면 즉시 INCR 복구 → OutOfStockException (커넥션 획득 전 분기 가능)
     └─ 재고 있으면 통과
  → HikariCP 커넥션 획득 (대기 없음)
  → INSERT (수 ms)
  → COMMIT → 커넥션 반환
```

커넥션을 쥐고 있는 시간이 수백 ms → 수 ms로 줄었다.
TPS = 커넥션 수 / 트랜잭션 소요 시간이므로, 분모가 줄어든 만큼 TPS가 올라간다.

---

## 4-2. TPS가 Phase 1보다 높아진 이유

Phase 1은 정합성은 없었지만 락이 없어 TPS 177.7/s였다.
Phase 3는 정합성을 보장하면서도 TPS 389/s — Phase 1의 2.2배를 기록했다.

Phase 1에서 성능을 제약한 요인:
- InnoDB 데드락 → 롤백 + 재시도 오버헤드
- 82.95% 실패 → 실패 응답 처리 비용도 TPS에 포함

Phase 3에서 이 제약이 모두 사라졌다:
- Redis DECR 원자 연산 → 데드락 없음
- 전 요청 성공 → 낭비 없는 처리
- DB 락 없음 → 커넥션 풀 여유

결과적으로 "락도 없고 에러도 없는" 이상적인 구조에서 Phase 1보다 높은 TPS가 나왔다.

---

## 4-3. 전 단계 비교 요약

| 지표 | Phase 1 (오버셀) | Phase 2 (DB lock) | Phase 3 (Redis) |
|------|----------------|------------------|-----------------|
| TPS | 177.7/s | 81.1/s | **389/s** |
| P99 응답시간 (Grafana) | 81.8 ms | 5.36 s | **44.2 ms** |
| P95 응답시간 (Grafana) | 45.8 ms | 3.33 s | **32.8 ms** |
| Avg 응답시간 (JMeter) | 734 ms | 2,075 ms | **44 ms** |
| 에러율 | 82.95% | 0% | **0%** |
| HikariCP Pending 피크 | ≈ 0 | 187 | **≈ 0** |
| 데이터 정합성 | 불일치 | 일치 | **일치** |

---

# 5. DECR만으로 발생하는 불일치 문제와 해결

## 5-1. Redis 내부 DECR/INCR 사이의 원자성 결여

초기 `decrease()` 구현은 두 개의 독립된 Redis 명령으로 구성됐다.

```java
// 기존 구현 (2 commands)
Long remaining = redisTemplate.opsForValue().decrement(key, quantity);  // ① DECR
if (remaining < 0) {
    redisTemplate.opsForValue().increment(key, quantity);               // ② INCR 보상
    return false;
}
```

이 구조에는 두 가지 결함이 있다.

**결함 A: 앱 크래시 시 재고 영구 오염**

```
① DECR → remaining = -1 (재고 없음)
   ← 앱 프로세스 크래시 ←
② INCR 실행 안 됨
   → stock:1 = -1 영구 고착
```

DECR와 INCR는 별개의 TCP 왕복으로 처리된다.
① 직후 앱이 죽으면 ②가 실행되지 않고 Redis 재고는 음수로 남는다.
이 상태에서는 재고가 있어도 항상 음수 → 항상 OutOfStockException.

**결함 B: 중간 상태 노출**

① 이후 ② 이전 구간에서 다른 클라이언트가 `getStock()`을 호출하면 음수 값을 읽는다.

**해결: Lua script로 원자화**

```lua
-- stock-decrease.lua
local remaining = redis.call('DECRBY', KEYS[1], tonumber(ARGV[1]))
if remaining < 0 then
    redis.call('INCRBY', KEYS[1], tonumber(ARGV[1]))
    return -1
end
return remaining
```

Redis는 Lua script를 단일 스레드에서 중단 없이 실행한다.
DECRBY와 보상 INCRBY가 하나의 원자 블록이 되므로 중간 상태가 없고 크래시 시에도 반쪽 실행이 없다.

> "Redis guarantees the script's **atomic execution**.
> While executing the script, **all server activities are blocked during its entire runtime**.
> These semantics mean that all of the script's effects either have yet to happen or had already happen."
>
> — [Scripting with Lua :: Redis Docs](https://redis.io/docs/latest/develop/programmability/eval-intro/)

Java 코드는 script 실행 결과만 판단한다:

```java
public boolean decrease(Long productId, int quantity) {
    Long result = redisTemplate.execute(
            DECREASE_STOCK_SCRIPT,
            List.of(stockKey(productId)),
            String.valueOf(quantity)
    );
    return result != null && result >= 0;
}
```

---

## 5-2. DB-Redis 크로스 시스템 불일치

Lua script는 Redis 내부 원자성을 보장하지만, Redis와 DB는 서로 다른 시스템이다.

```
Redis DECR 성공 (stock: 100 → 99)
    → DB INSERT 실패 (예: 제약 위반, 타임아웃, 네트워크 오류)
    → @Transactional 롤백
    → 주문 없음, 재고는 99로 남음 — 1개 누수
```

**왜 이 문제가 생기나**

`@Transactional`은 RDBMS 트랜잭션을 관리한다.
Redis는 이 트랜잭션 범위 밖에 있으므로 DB 롤백이 발생해도 Redis 상태는 되돌아오지 않는다.

**해결: TransactionSynchronization 콜백으로 보상**

Spring은 트랜잭션 완료 시점에 호출되는 콜백 인터페이스를 제공한다.

`afterCompletion(int status)`: status가 `STATUS_ROLLED_BACK`(1)이면 롤백 완료를 의미한다.

> Spring Framework `TransactionSynchronization` 인터페이스에서 상수값 정의:
> `STATUS_COMMITTED = 0`, `STATUS_ROLLED_BACK = 1`, `STATUS_UNKNOWN = 2`
>
> — [TransactionSynchronization Javadoc :: Spring Framework](https://docs.spring.io/spring-framework/docs/current/javadoc-api/org/springframework/transaction/support/TransactionSynchronization.html)

```java
if (TransactionSynchronizationManager.isSynchronizationActive()) {
    TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
        @Override
        public void afterCompletion(int status) {
            if (status == STATUS_ROLLED_BACK) {
                stockService.increase(request.productId(), request.quantity());
            }
        }
    });
}
```

흐름:

```
Redis DECR 성공 (stock: 100 → 99)
    → TransactionSynchronization 콜백 등록
    → DB INSERT 실패 → @Transactional 롤백
    → afterCompletion(STATUS_ROLLED_BACK) 호출
    → stockService.increase() → Redis INCR (stock: 99 → 100)
    → 재고 복구 완료
```

정상 완료 시:

```
Redis DECR 성공 (stock: 100 → 99)
    → DB INSERT 성공 → COMMIT
    → afterCompletion(STATUS_COMMITTED) 호출
    → increase() 호출 안 됨 — 재고 유지
```

**`isSynchronizationActive()` 가드의 이유**

`registerSynchronization()`은 활성 트랜잭션이 없으면 `IllegalStateException`을 던진다.
`@Transactional` 환경에서는 항상 활성 상태지만, 트랜잭션 없이 호출하는 단위 테스트에서 예외 방지를 위해 가드를 추가했다.

> `TransactionSynchronizationManager.registerSynchronization()` 공식 Javadoc:
> "**Throws:** `IllegalStateException` — if transaction synchronization is not active"
>
> — [TransactionSynchronizationManager Javadoc :: Spring Framework](https://docs.spring.io/spring-framework/docs/current/javadoc-api/org/springframework/transaction/support/TransactionSynchronizationManager.html)

---

### 검증 — DB 롤백 시 Redis 재고 복구 통합 테스트

`OrderRollbackCompensationTest`: `@MockBean OrderRepository`로 DB INSERT 실패를 시뮬레이션한다.

```java
given(orderRepository.save(any())).willThrow(new RuntimeException("DB 장애 시뮬레이션"));

assertThatThrownBy(() -> orderService.placeOrder(...))
        .isInstanceOf(RuntimeException.class);

// 트랜잭션 롤백 → afterCompletion(ROLLED_BACK) → stockService.increase()
assertThat(stockService.getStock(testProduct.getId())).isEqualTo(100L);  // 복구 확인
```

**테스트 결과**: PASS — Redis 재고가 초기값(100)으로 복구됨.

---

## 5-3. Redis 영속성 — AOF 활성화

초기 구성(`--appendonly no`)은 Redis를 순수 인메모리 모드로 실행한다.
Redis 프로세스가 크래시되면 메모리의 재고 데이터가 전부 사라지고,
앱이 재시작되기 전까지 DataInitializer가 실행되지 않아 재고 키 자체가 없는 상태가 된다.

---

### Redis가 인메모리 DB임에도 영속성을 가질 수 있는 이유

Redis는 **쓰기를 메모리에 먼저 반영**하고 디스크에는 비동기로 기록한다.
"인메모리"라는 표현은 데이터의 기본 저장소가 메모리임을 의미하며,
디스크 I/O를 통한 내구성 레이어를 별도로 제공하는 것과 상충하지 않는다.

Redis가 제공하는 두 가지 영속성 메커니즘:

**RDB (Redis Database Backup)**
- 일정 주기마다 메모리 전체를 `.rdb` 파일로 스냅샷
- 부모 프로세스를 fork하여 자식 프로세스가 copy-on-write 방식으로 디스크에 기록
- 장점: 단일 파일, 컴팩트, 재시작 속도 빠름
- 단점: 마지막 스냅샷 이후 변경분은 크래시 시 유실

**AOF (Append Only File)**
- `SET`, `DECR`, `INCR` 등 모든 쓰기 명령을 `.aof` 파일에 순차 append
- 재시작 시 파일을 처음부터 재실행해 메모리 상태 재구성
- AOF 파일이 커지면 Redis가 자동으로 rewrite하여 최소 명령 집합으로 압축
- Redis 7.0부터 base file + incremental file + manifest 구조로 개선

fsync 정책 (`appendfsync`):

| 정책 | 동작 | 성능 | 최대 유실 |
|------|------|------|---------|
| `always` | 매 명령마다 fsync | 매우 느림 (~2,000–5,000 ops/s) | 0 |
| `everysec` | 매 초마다 fsync (기본값) | 빠름 (~100,000 ops/s) | 최대 1초 |
| `no` | OS가 결정 | 가장 빠름 (~200,000 ops/s) | OS 버퍼 크기에 따라 다름 |

> 벤치마크 출처: [Redis Persistence Dive Deep](https://engineeringatscale.substack.com/p/redis-persistence-aof-rdb-crash-recovery)

`everysec`는 fsync를 백그라운드 스레드에서 비동기로 수행하므로
메인 스레드의 응답 레이턴시에 거의 영향을 주지 않는다.
공식 문서도 "일반적으로 fsync set to every second 시 성능은 매우 높다"고 명시한다.

> 출처: [Redis Persistence — Redis 공식 문서](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)

---

### 적용 — docker-compose.yml

```yaml
redis:
  command: >
    redis-server
    --save ""
    --appendonly yes
    --appendfsync everysec
    --no-appendfsync-on-rewrite yes
  volumes:
    - redis-data:/data
```

- `--save ""`: RDB 스냅샷 비활성화 (AOF만 사용)
- `--appendonly yes`: AOF 활성화
- `--appendfsync everysec`: 매 초 fsync, 성능/내구성 균형
- `--no-appendfsync-on-rewrite yes`: AOF 재작성 중 fsync 대기를 건너뜀으로써 rewrite 중 레이턴시 스파이크 방지
- `volumes: redis-data:/data`: Docker 볼륨을 `/data`에 마운트 (Redis의 AOF 기본 저장 경로)

> 추가 참고: [Redis Latency Optimization — Redis 공식 문서](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/)

---

### DataInitializer와의 관계 — 보호 범위 명확화

AOF가 보호하는 시나리오와 그렇지 않은 시나리오가 다르다.

```
[AOF가 보호하는 시나리오]
앱 실행 중
  → Redis 프로세스 크래시 (OOM, OS kill 등)
  → Docker restart policy에 의해 Redis 자동 재시작
  → AOF replay → 재고 상태 복구
  → 앱은 계속 실행 중이므로 DataInitializer 재실행 없음 → 정합성 유지 ✅

[AOF가 보호하지 않는 시나리오]
앱 자체 재시작 (배포, 장애 등)
  → DataInitializer.initRedisStock() 실행
  → Redis 재고를 INITIAL_STOCK(10,000)으로 덮어씀 (의도된 동작)
  → AOF 이전 기록은 의미 없어짐
```

이 프로젝트에서 앱 재시작 시 재고를 초기화하는 것은 테스트/데모 환경의 의도된 설계다.
실제 프로덕션이라면 DataInitializer에서 Redis 키 존재 여부를 먼저 확인하고,
키가 없을 때만 DB stockQuantity로 초기화해야 한다.

---

## 5-4. DB `stockQuantity` — 설계 결정 명시화

`product.stockQuantity`는 판매 시작 전에 "이 상품에 몇 개를 할당할 것인가"를 DB에 기록하는 초기 할당량이다. Phase 3 이후 판매 중 실시간 재고는 Redis만 관리하며, DB 컬럼은 갱신되지 않는다.

### DB를 실시간 동기화하지 않는 이유

매 주문마다 `product.stockQuantity`를 함께 UPDATE하면 동시성 문제가 재발한다.

```
동시 요청 → product row UPDATE → lost update 재현 (Phase 1)
또는
SELECT FOR UPDATE → DB lock → HikariCP 병목 재현 (Phase 2)
```

Redis를 도입한 이유인 "DB 락 없이 원자 처리"가 의미를 잃는다.

### 역할 분리

| 저장소 | 역할 |
|--------|------|
| `product.stockQuantity` (DB) | 초기 할당량 — 판매 기획 시 설정, 이후 변경 없음 |
| `stock:{id}` (Redis) | 실시간 재고 — 판매 중 DECR/INCR로 관리 |
| `orders` (DB) | 판매 결과 감사 기록 — 실제로 몇 건이 체결됐는지의 진실 공급원 |

플래시 세일의 특성상 판매 종료 시점(Redis 재고 = 0)이 명확하다.
"몇 개가 팔렸는가"는 `orders` 테이블의 레코드 수로 확인할 수 있으며,
이것이 판매 결과의 진실 공급원이다. `product.stockQuantity`를 실시간으로 맞출 필요가 없다.

### 판매 종료 후 동기화가 필요한 경우

재고 현황 보고서, 감사, 또는 DB를 참조하는 외부 시스템이 있다면 판매 종료 후 동기화가 필요하다.

가장 단순한 방법은 Spring의 `@Scheduled`로 주기적으로 Redis 잔여 재고를 DB에 반영하는 것이다.
또는 판매 종료 이벤트 시점에 one-time 동기화 작업을 트리거할 수 있다.

이 프로젝트에서는 JMeter 부하 테스트 직후 DB `stockQuantity`는 초기값(10,000)을 그대로 유지한다.
이는 설계상 문제가 아니라 "Redis가 실시간 재고를 소유한다"는 결정의 결과다.

---

## 5-5. `increase()` 재시도 — @Retryable 적용

`afterCompletion()` 콜백에서 호출되는 `increase()`가 Redis 일시 장애로 실패하면 재고 누수가 발생한다.
Kafka 도입 없이 이 문제를 해결하는 방법을 검토한 결과, `@Retryable`이 이 문제에 더 적합한 해결책이다.

### Kafka vs @Retryable 비교

| 관점 | @Retryable | Kafka |
|------|-----------|-------|
| 내구성 | 인메모리 재시도 — 앱 재시작 시 보상 소실 | 브로커 영속화 — 앱 재시작 후에도 처리 |
| 처리 방식 | 동기 — 요청 스레드 내 재시도 | 비동기 — 별도 Consumer 스레드 |
| 실패 후 처리 | `@Recover`로 로그 기록 | DLT로 격리, 운영자 수동 재처리 가능 |
| 복잡도 | 어노테이션 추가 수준 | 브로커, Producer, Consumer, DLT 설정 필요 |
| 적합한 상황 | 일시적 Redis 오류 (수백 ms 수준) | Redis 장기 장애, 앱 재시작 잦은 환경 |

Kafka가 내구성 면에서 우위지만, `increase()`의 실패 시나리오는 Redis 프로세스 크래시 직후의 짧은 구간이 대부분이다.
AOF로 Redis가 자동 복구되는 구간 동안 재시도(100ms → 200ms)로 충분히 커버된다.
단순히 INCR 한 번을 위해 Kafka를 도입하는 것은 오버엔지니어링이다.
Kafka는 주문 이벤트 비동기 처리, 다운스트림 서비스 연동 같은 더 큰 목적이 있을 때 도입한다.

---

### 적용

```java
@Retryable(
        retryFor = Exception.class,
        maxAttempts = 3,
        backoff = @Backoff(delay = 100, multiplier = 2.0)
)
public void increase(Long productId, int quantity) {
    redisTemplate.opsForValue().increment(stockKey(productId), quantity);
}

@Recover
public void recoverIncrease(Exception e, Long productId, int quantity) {
    log.error("[재고 복구 최종 실패] stock:{} +{}개 복구 불가. 수동 확인 필요. cause={}",
              productId, quantity, e.getMessage());
}
```

3회 재시도(100ms → 200ms 백오프) 후 모두 실패하면 `@Recover`가 호출된다.
재고 누수는 여전히 발생하지만 ERROR 로그로 가시화되어 수동 대응이 가능하다.
`@Retryable`은 AOP 기반이므로 `@EnableRetry`가 활성화된 Spring 컨텍스트가 필요하다.

---

### 검증 — @Retryable 동작 통합 테스트 (`StockServiceRetryTest`)

```java
// 첫 번째 실패 → 재시도 성공
given(valueOps.increment(anyString(), anyLong()))
    .willThrow(new RuntimeException("일시 오류")).willReturn(100L);
assertThatNoException().isThrownBy(() -> stockService.increase(1L, 1));
verify(valueOps, times(2)).increment("stock:1", 1L);

// 3회 모두 실패 → @Recover 호출, 예외 전파 없음
given(valueOps.increment(anyString(), anyLong()))
    .willThrow(new RuntimeException("Redis 다운"));
assertThatNoException().isThrownBy(() -> stockService.increase(1L, 1));
verify(valueOps, times(3)).increment("stock:1", 1L);
```

**테스트 결과**: PASS — 재시도 성공 및 `@Recover` 호출 동작 모두 검증됨.

---

# 6. 참고 자료

## Redis

- [Diving Into Redis 6.0 | Redis Blog](https://redis.io/blog/diving-into-redis-6/)
  — Redis 6.0 threaded I/O 도입 후에도 명령 실행은 단일 스레드 유지 (트랜잭션 특성 보존)
- [Scripting with Lua :: Redis Docs](https://redis.io/docs/latest/develop/programmability/eval-intro/)
  — Lua script의 원자적 실행 보장: 스크립트 실행 중 모든 서버 활동이 블로킹됨
- [Redis Persistence :: Redis 공식 문서](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)
  — RDB vs AOF 영속성 메커니즘, fsync 정책
- [Redis Latency Optimization :: Redis 공식 문서](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/)
  — AOF 설정과 레이턴시 영향
- [Redis Persistence Dive Deep: AOF vs RDB](https://engineeringatscale.substack.com/p/redis-persistence-aof-rdb-crash-recovery)
  — fsync 정책별 성능 벤치마크

## Spring Framework

- [TransactionSynchronization Javadoc :: Spring Framework](https://docs.spring.io/spring-framework/docs/current/javadoc-api/org/springframework/transaction/support/TransactionSynchronization.html)
  — `STATUS_COMMITTED = 0`, `STATUS_ROLLED_BACK = 1`, `STATUS_UNKNOWN = 2`
- [TransactionSynchronizationManager Javadoc :: Spring Framework](https://docs.spring.io/spring-framework/docs/current/javadoc-api/org/springframework/transaction/support/TransactionSynchronizationManager.html)
  — `registerSynchronization()`: 활성 트랜잭션 없을 시 `IllegalStateException` 발생

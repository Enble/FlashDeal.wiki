# 1. 개요

Phase 1-5는 "문제를 수치로 재현하고 기술을 도입해 개선을 측정한다"는 흐름으로 진행했다.
Phase 6는 그 흐름과 다르다.

Phase 5까지 구성된 Kafka 비동기 파이프라인을 보면서,
Java/Spring 맥락에서 LLM API를 실제로 붙여보고 싶다는 생각이 들었다.
단순히 OpenAI API를 직접 호출하는 것이 아니라,
기존 파이프라인에 자연스럽게 녹아드는 구조로 연동하는 경험을 원했다.

**도메인 적합성**

플래시 세일은 스캘핑·어뷰징이 실제로 발생하는 도메인이다.
1인 1회가 원칙인데 짧은 시간 내 동일 회원이 반복 주문하는 패턴은 탐지 가치가 있다.
Kafka Consumer가 이미 모든 주문 이벤트를 처리하고 있으므로,
이 파이프라인 위에 이상 탐지를 얹는 것은 구조적으로 자연스럽다.
Spring AI로 이상 패턴 요약 리포트를 자동 생성하면 운영팀이 DB를 직접 조회할 필요가 없다.

**Phase 6는 성능 개선 Phase가 아니다.**
따라서 JMeter 부하 테스트와 Grafana 수치 비교는 수행하지 않는다.
검증 대상은 "AI 파이프라인이 주문 흐름을 방해하지 않는가"이며,
이는 아키텍처 설계(Consumer 내 try-catch 격리)와 단위 테스트로 확인한다.

Phase 6의 구현 범위:
1. 룰 기반 이상 탐지 — Kafka Consumer 내에서 주문 패턴을 검사한다
2. Spring AI 연동 — 이상 감지 시 OpenAI API를 호출해 자동 리포트를 생성한다
3. AI 파이프라인 격리 — AI 호출 실패가 주문 완료 흐름에 영향을 주지 않도록 한다

---

# 2. 구현

## 2-1. 전체 흐름

```
[Kafka order-created 이벤트]
  → OrderCreatedConsumer.consume()
      → notificationService.notify()    기존 처리
      → settlementService.record()      기존 처리
      → anomalyDetectionService.detect()  ← Phase 6 추가
            ↓
            OrderRepository.findRecentOrdersByMemberId()
            "최근 10분 내 이 회원의 주문 건수가 2건 이상인가?"
            ↓ (이상 없음)
            return  — 종료
            ↓ (이상 감지)
            AiReportGenerator.generate()  — OpenAI API 호출
            ↓
            AnomalyReportRepository.save()  — anomaly_reports 저장
```

`detect()` 호출은 Consumer 내에서 별도 try-catch로 감싼다.
AI 파이프라인 장애가 Consumer 실패로 이어지지 않도록 격리한다.

## 2-2. 룰 기반 탐지 — AnomalyDetectionService

```java
@Slf4j
@Service
@RequiredArgsConstructor
public class AnomalyDetectionService {

    static final int DETECTION_WINDOW_MINUTES = 10;
    static final int ANOMALY_THRESHOLD = 2;

    private final OrderRepository orderRepository;
    private final AnomalyReportRepository anomalyReportRepository;
    private final AiReportGenerator aiReportGenerator;

    public void detect(OrderCreatedEvent event) {
        LocalDateTime windowStart = event.occurredAt().minusMinutes(DETECTION_WINDOW_MINUTES);
        List<Order> recentOrders = orderRepository.findRecentOrdersByMemberId(
                event.memberId(), windowStart);

        if (recentOrders.size() < ANOMALY_THRESHOLD) {
            return;  // 정상 패턴
        }

        String reason = String.format("최근 %d분 내 %d건 주문 감지 (임계값: %d건)",
                DETECTION_WINDOW_MINUTES, recentOrders.size(), ANOMALY_THRESHOLD);

        log.warn("[이상 탐지] 비정상 패턴 감지 — memberId={}, {}", event.memberId(), reason);

        String aiSummary = null;
        AnomalyStatus status;

        try {
            aiSummary = aiReportGenerator.generate(event.memberId(), recentOrders);
            status = AnomalyStatus.AI_COMPLETED;
        } catch (Exception e) {
            log.error("[이상 탐지] AI 리포트 생성 실패 — memberId={}", event.memberId(), e);
            status = AnomalyStatus.AI_FAILED;
        }

        anomalyReportRepository.save(
                AnomalyReport.create(event.memberId(), event.orderId(),
                        reason, aiSummary, status));
    }
}
```

**임계값 선정 근거**:
플래시 세일은 1인 1회 구매가 원칙이다.
10분 내 동일 회원 2건 이상 주문은 스캘핑·다중 계정 어뷰징 의심 패턴으로 판단하기에 충분하다.

## 2-3. Spring AI 연동 — AiReportGenerator

```java
@Component
@RequiredArgsConstructor
public class AiReportGenerator {

    private static final int DETECTION_WINDOW_MINUTES = 10;
    private final ChatClient chatClient;

    public String generate(Long memberId, List<Order> recentOrders) {
        String orderList = recentOrders.stream()
                .map(o -> String.format("  - 주문ID: %d, 상품ID: %d, 수량: %d, 시각: %s",
                        o.getId(), o.getProduct().getId(), o.getQuantity(), o.getCreatedAt()))
                .collect(Collectors.joining("\n"));

        String prompt = String.format("""
                당신은 전자상거래 이상 거래 탐지 시스템입니다.

                아래 회원의 최근 주문 내역을 분석하여 이상 거래 여부와 권장 조치를
                한국어로 2~3문장으로 요약하세요.

                회원 ID: %d
                분석 시간 창: 최근 %d분
                주문 횟수: %d건

                주문 내역:
                %s

                플래시 세일 서비스 특성상 1인 1회 구매가 원칙입니다.
                짧은 시간 내 반복 구매는 비정상 패턴으로 판단합니다.
                """, memberId, DETECTION_WINDOW_MINUTES, recentOrders.size(), orderList);

        return chatClient.prompt()
                .user(prompt)
                .call()
                .content();
    }
}
```

`ChatClient`는 Spring AI가 자동 구성하는 `ChatClient.Builder`를 주입받아 빌드한다.

```java
// AiConfig.java
@Bean
ChatClient chatClient(ChatClient.Builder builder) {
    return builder.build();
}
```

```yaml
# application.yaml
spring:
  ai:
    openai:
      api-key: ${OPENAI_API_KEY:dummy}
      chat:
        options:
          model: gpt-4o-mini
```

기본값을 `dummy`로 설정한 이유: 빈 문자열이면 `@ConditionalOnProperty` 조건에 따라 Spring AI 빈이
생성되지 않아 애플리케이션 기동 자체가 실패할 수 있다.
`dummy` 문자열은 빈을 생성하지만 실제 API 호출 시점에만 인증 에러가 발생한다.

## 2-4. Spring AI vs 직접 HTTP 호출

`RestTemplate` / `WebClient`로 OpenAI API를 직접 호출하면
요청/응답 직렬화, HTTP 에러 처리, 모델 파라미터 관리를 직접 구현해야 한다.

Spring AI `ChatClient`는 단일 추상화로 이를 처리한다.
모델 전환(OpenAI → Anthropic 등) 시 코드 변경 없이 설정만 교체하면 된다.

이 프로젝트의 목적은 AI API 연동 경험이지 HTTP 클라이언트 구현이 아니므로 Spring AI를 선택했다.

## 2-5. AiReportGenerator 빈 분리 — 테스트 경계 설계

`ChatClient`의 fluent 체인을 `AnomalyDetectionService` 내부에 직접 두면
단위 테스트에서 4단계 체이닝을 모두 mock해야 한다.

```java
// 이렇게 하면 단위 테스트 불가
ChatClient.ChatClientRequestSpec requestSpec = mock(...);
ChatClient.CallResponseSpec callResponseSpec = mock(...);
given(chatClient.prompt()).willReturn(requestSpec);
given(requestSpec.user(anyString())).willReturn(requestSpec);
given(requestSpec.call()).willReturn(callResponseSpec);
given(callResponseSpec.content()).willReturn("...");
```

`AiReportGenerator` 빈으로 분리하면:

```java
// AnomalyDetectionServiceTest에서
@Mock AiReportGenerator aiReportGenerator;
given(aiReportGenerator.generate(eq(42L), any())).willReturn("AI 요약 내용");
```

mock 한 줄로 끝난다. 추상화 계층 선택은 "무엇을 감추는가"뿐 아니라
"테스트 경계를 어디에 둘 것인가"와도 직결된다.

## 2-6. AI 파이프라인 격리 — Consumer try-catch

```java
@KafkaListener(topics = KafkaTopicConfig.ORDER_CREATED, groupId = "order-processor")
public void consume(OrderCreatedEvent event) {
    notificationService.notify(event);
    settlementService.record(event);
    try {
        anomalyDetectionService.detect(event);      // 격리된 AI 파이프라인
    } catch (Exception e) {
        log.error("[Consumer] 이상 탐지 처리 실패 — orderId={}", event.orderId(), e);
    }
}
```

`notify()`, `record()`는 try-catch 없이 예외를 전파한다.
이쪽에서 예외가 발생하면 Kafka가 재시도하거나 DLT로 격리해야 하기 때문이다.

반면 `detect()`는 try-catch로 감싼다.
AI 호출 실패(네트워크 에러, API 한도 초과, 인증 오류)가 주문 완료 흐름에 영향을 주어서는 안 된다.
이상 탐지는 부가 기능이므로 AI 파이프라인 장애가 Consumer 실패로 이어지지 않도록 격리한다.

## 2-7. `@EntityGraph` — LazyInitializationException 방지

`AiReportGenerator.generate()`는 `Order`의 `product.getId()`와 `product.getCreatedAt()`에 접근한다.
`Order.product`는 `FetchType.LAZY`로 선언되어 있어 트랜잭션 밖에서 접근하면
`LazyInitializationException`이 발생한다.

```java
// OrderRepository
@EntityGraph(attributePaths = {"product"})
@Query("SELECT o FROM Order o WHERE o.member.id = :memberId " +
       "AND o.createdAt >= :windowStart ORDER BY o.createdAt DESC")
List<Order> findRecentOrdersByMemberId(@Param("memberId") Long memberId,
                                       @Param("windowStart") LocalDateTime windowStart);
```

`@EntityGraph`로 `product`를 쿼리 시점에 즉시 로딩한다.
쿼리가 반환된 이후에는 트랜잭션 없이도 `order.getProduct()`에 안전하게 접근할 수 있다.

---

# 3. 검증

## 3-1. AnomalyDetectionService 단위 테스트

Phase 6는 JMeter 성능 측정 대상이 아니다.
이상 탐지는 비동기 Consumer 내 부가 기능이며, 단위 테스트로 세 가지 경로를 검증했다.

**정상 패턴 — 탐지 건너뜀**

```java
@Test
@DisplayName("최근 10분 내 주문이 1건이면 이상 탐지를 건너뛴다.")
void detect_단건주문_저장안함() {
    given(orderRepository.findRecentOrdersByMemberId(eq(42L), any()))
            .willReturn(List.of(mock(Order.class)));

    anomalyDetectionService.detect(event);

    then(anomalyReportRepository).shouldHaveNoInteractions();
    then(aiReportGenerator).shouldHaveNoInteractions();
}
```

**이상 패턴 — AI 호출 후 리포트 저장**

```java
@Test
@DisplayName("최근 10분 내 2건 이상 주문 시 AI 리포트를 생성하고 저장한다.")
void detect_반복주문_리포트저장() {
    given(orderRepository.findRecentOrdersByMemberId(eq(42L), any()))
            .willReturn(List.of(mock(Order.class), mock(Order.class)));
    given(aiReportGenerator.generate(eq(42L), any())).willReturn("AI 요약 내용");

    anomalyDetectionService.detect(event);

    ArgumentCaptor<AnomalyReport> captor = ArgumentCaptor.forClass(AnomalyReport.class);
    then(anomalyReportRepository).should().save(captor.capture());
    AnomalyReport saved = captor.getValue();
    assertThat(saved.getMemberId()).isEqualTo(42L);
    assertThat(saved.getTriggerOrderId()).isEqualTo(10L);
    assertThat(saved.getStatus()).isEqualTo(AnomalyStatus.AI_COMPLETED);
    assertThat(saved.getAiSummary()).isEqualTo("AI 요약 내용");
}
```

**AI 실패 — AI_FAILED로 저장, 예외 미전파**

```java
@Test
@DisplayName("AI 호출 실패 시 status=AI_FAILED로 리포트를 저장한다.")
void detect_AI호출실패_AI_FAILED저장() {
    given(orderRepository.findRecentOrdersByMemberId(eq(42L), any()))
            .willReturn(List.of(mock(Order.class), mock(Order.class)));
    given(aiReportGenerator.generate(any(), any()))
            .willThrow(new RuntimeException("API error"));

    anomalyDetectionService.detect(event);  // 예외가 전파되지 않아야 한다

    ArgumentCaptor<AnomalyReport> captor = ArgumentCaptor.forClass(AnomalyReport.class);
    then(anomalyReportRepository).should().save(captor.capture());
    assertThat(captor.getValue().getStatus()).isEqualTo(AnomalyStatus.AI_FAILED);
    assertThat(captor.getValue().getAiSummary()).isNull();
}
```

## 3-2. AnomalyReportController — REST Docs 겸용 슬라이스 테스트

**목록 조회**

```java
@Test
@DisplayName("이상 거래 리포트 목록을 조회한다.")
void findAll() throws Exception {
    given(anomalyReportService.findAll()).willReturn(List.of(sampleReport()));

    mockMvc.perform(get("/admin/anomaly-reports"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$[0].memberId").value(42))
            .andDo(document("anomaly-report-list", responseFields(...)));
}
```

**단건 조회**

```java
@Test
@DisplayName("이상 거래 리포트를 단건 조회한다.")
void findById() throws Exception {
    given(anomalyReportService.findById(1L)).willReturn(sampleReport());

    mockMvc.perform(get("/admin/anomaly-reports/{id}", 1L))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.status").value("AI_COMPLETED"))
            .andDo(document("anomaly-report-get", pathParameters(...), responseFields(...)));
}
```

**존재하지 않는 리포트 — 404**

```java
@Test
@DisplayName("존재하지 않는 리포트 조회 시 404를 반환한다.")
void findById_notFound() throws Exception {
    given(anomalyReportService.findById(eq(999L)))
            .willThrow(new AnomalyReportNotFoundException());

    mockMvc.perform(get("/admin/anomaly-reports/{id}", 999L))
            .andExpect(status().isNotFound())
            .andExpect(jsonPath("$.code").value("ANOMALY_REPORT_NOT_FOUND"))
            .andDo(document("anomaly-report-not-found", responseFields(...)));
}
```

## 3-3. 테스트 결과

| 테스트 | 결과 |
|--------|------|
| `AnomalyDetectionServiceTest` (3건) | PASS |
| `AnomalyReportControllerTest` (3건) | PASS |

Phase 6는 성능 개선이 목적이 아니므로 JMeter 부하 테스트를 수행하지 않는다.
이상 탐지와 AI 호출은 Consumer 내에서 처리되므로 주문 API의 응답 경로에 포함되지 않는다.
"AI 파이프라인이 주문 흐름을 방해하지 않는가"는 아키텍처 설계(try-catch 격리)와 단위 테스트 수준에서 확인한다.

---

# 4. 한계와 개선 여지

현재 구현은 "API를 호출하는 것" 수준에 가깝다.
실제 프로덕션 수준과의 차이를 항목별로 정리한다.

| 항목 | 현재 구현 | 프로덕션 수준 |
|------|-----------|------------|
| **프롬프트** | user 메시지에 역할과 데이터 혼합 | system/user 분리, 출력 형식 강제(JSON), few-shot 예시 |
| **응답 파싱** | raw String 저장 | 구조화된 출력(심각도·권장 조치 필드), 파싱 실패 처리 |
| **에러 분류** | Exception 단일 catch | RateLimitException(재시도 가능) vs InvalidRequestException(불가) 분류 |
| **재시도** | 없음 | `@Retryable` + 지수 백오프 |
| **비용 모니터링** | 없음 | `response.getMetadata().getUsage()`로 토큰 사용량 로깅 |
| **입력 압축** | 없음 | 주문 건수 상한, 오래된 주문 요약 후 전달 |

---

# 5. 배운 점

## 5-1. 추상화 계층 선택은 테스트 경계와 직결된다

Spring AI `ChatClient`는 `RestTemplate`보다 추상화 수준이 높다.
추상화가 높을수록 내부 동작이 감춰지는 대신 테스트 어려움도 증가한다.
`ChatClient`의 fluent 체인은 4단계 mock이 필요한 구조다.

`AiReportGenerator` 빈으로 분리해 테스트 경계를 라이브러리 경계로 밀어냄으로써
서비스 단위 테스트를 단순하게 유지할 수 있었다.

추상화 레벨을 선택할 때는 "무엇을 감추는가"만이 아니라
"어디서 테스트를 끊을 것인가"를 함께 고려해야 한다.

## 5-2. AI 파이프라인은 핵심 흐름이 아니다

Phase 5에서 Kafka가 주문 후처리를 주문 흐름에서 분리했듯,
Phase 6에서도 AI 파이프라인은 주문 흐름과 분리되어야 한다.

AI API는 네트워크 지연, 서킷 브레이커, API 한도 초과 등 불안정 요소가 많다.
이 불안정성이 주문 완료 흐름으로 전파되면 안 된다.
`detect()`를 별도 try-catch로 감싼 것은 이 원칙의 직접적인 표현이다.

Kafka의 DLT 격리, Phase 3의 Redis 복구 재시도와 동일한 철학이다:
**핵심 흐름 보호, 부가 기능 격리**.

## 5-3. 룰 기반 + AI 조합 패턴

모든 주문 이벤트에 AI를 호출하면 비용과 레이턴시 문제가 생긴다.
룰 기반으로 먼저 의심 케이스를 선별하고, 그 경우에만 AI를 호출하는 패턴이
비용·속도 양면에서 현실적이다.

이 패턴은 실제 이상 탐지 시스템에서도 표준적으로 사용된다.
"1차 필터(룰 엔진) → 2차 분류(ML/LLM)"의 계층 구조가 그것이다.

---

# 6. 참고 자료

## Spring AI

- [Spring AI Reference Documentation](https://docs.spring.io/spring-ai/reference/index.html)
  — `ChatClient`, `ChatClient.Builder`, `ChatOptions` 공식 레퍼런스
- [Spring AI — OpenAI Chat](https://docs.spring.io/spring-ai/reference/api/chat/openai-chat.html)
  — OpenAI 연동 설정, 모델 파라미터, `spring.ai.openai.*` 속성 명세
- [Spring AI — Chat Client API](https://docs.spring.io/spring-ai/reference/api/chatclient.html)
  — `prompt().user().call().content()` fluent API 설명

## OpenAI

- [OpenAI API Reference — Chat Completions](https://platform.openai.com/docs/api-reference/chat)
  — 요청/응답 구조, 모델 파라미터, 에러 코드 명세
- [OpenAI Tokenizer](https://platform.openai.com/tokenizer)
  — 프롬프트 토큰 수 사전 추정 도구

## Spring Data JPA

- [Spring Data JPA — EntityGraph](https://docs.spring.io/spring-data/jpa/reference/jpa/entity-graph.html)
  — `@EntityGraph`로 즉시 로딩 대상 지정, LazyInitializationException 방지

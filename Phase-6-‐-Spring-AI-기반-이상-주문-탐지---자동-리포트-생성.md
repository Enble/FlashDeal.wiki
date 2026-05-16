## 배경

Phase 5에서 주문 후처리가 Kafka 비동기 파이프라인으로 전환됐다.
`OrderCreatedConsumer`는 현재 알림(150ms) + 정산(100ms)만 처리하는 단순 Consumer다.

이 파이프라인 위에 **이상 주문 탐지 + AI 리포트 자동 생성**을 추가하는 이유:
1. Kafka 이벤트 스트림이 이미 있으므로 추가 인프라 없이 붙일 수 있다.
2. "AI API를 Java/Spring에서 어떻게 연결하는가"라는 실무 경험이 생긴다.
3. 플래시 세일 도메인에서 발생하는 실제 비즈니스 문제(스캘핑, 어뷰징)를 AI로 해결하는 스토리가 면접에서 설명하기 쉽다.

---

## 설계 결정

### TDR-006: Spring AI vs 직접 HTTP 호출

**선택지:**
- A. `RestTemplate` / `WebClient`로 OpenAI API 직접 호출
- B. Spring AI (`spring-ai-openai-spring-boot-starter`)

**결론: B 선택 (Spring AI)**

A는 요청/응답 직렬화, 에러 처리, 모델 파라미터 관리를 직접 해야 한다.
Spring AI는 `ChatClient` 단일 추상화로 모델 전환(OpenAI → Anthropic 등)을 설정만으로 처리하고,
`ChatClient.prompt().user(text).call().content()` 한 줄로 호출이 완성된다.
토이 프로젝트 범위에서 추가 복잡도 없이 Spring AI 연동 경험을 얻을 수 있다.

### TDR-007: 룰 기반 필터링 + AI 호출 분리

AI를 모든 주문에 호출하면 API 비용과 레이턴시 문제가 생긴다.
룰 기반 필터(10분 내 동일 memberId 2건 이상 주문)로 의심 패턴만 선별하고,
그 경우에만 AI 호출해 요약 리포트를 생성한다.

**임계값 설정 근거:**
플래시 세일은 1인 1회 구매가 원칙이다. 10분 내 동일 회원의 2건 이상 주문은
스캘핑/어뷰징 의심 패턴으로 충분히 볼 수 있다.

### TDR-008: AI 장애 격리 — Consumer와 AI 파이프라인 분리

`AnomalyDetectionService.detect()` 호출은 `OrderCreatedConsumer` 내에서
별도 try-catch 블록으로 감싼다.

```java
try {
    anomalyDetectionService.detect(event);
} catch (Exception e) {
    log.error("[Consumer] 이상 탐지 처리 실패 — orderId={}", event.orderId(), e);
}
```

이유: AI 호출 실패(네트워크 에러, API 한도 초과 등)가 주문 완료 흐름에 영향을 주면 안 된다.
이상 탐지는 부가 기능이지 주문 핵심 흐름이 아니다.

### TDR-009: `AiReportGenerator` 컴포넌트 분리 이유

`ChatClient` fluent chain (`chatClient.prompt().user(text).call().content()`)을
`AnomalyDetectionService`에 직접 넣으면 단위 테스트에서 fluent mock을 4단계 체이닝해야 한다.

`AiReportGenerator` 빈으로 분리하면 `AnomalyDetectionServiceTest`에서 단순히:
```java
@Mock AiReportGenerator aiReportGenerator;
given(aiReportGenerator.generate(any(), any())).willReturn("AI 요약 내용");
```
으로 테스트 가능해진다. 가독성과 테스트 용이성을 위해 분리.

---

## 구현 구조

```
domain/anomaly/
  AnomalyReport.java          — @Entity, status(AI_COMPLETED/AI_FAILED)
  AnomalyStatus.java          — enum
  AnomalyReportRepository.java
  AnomalyDetectionService.java — 룰 체크 → AI 호출 → 저장
  AiReportGenerator.java      — ChatClient 래퍼
  AnomalyReportService.java   — 조회 서비스
  AnomalyReportController.java — GET /admin/anomaly-reports, GET /admin/anomaly-reports/{id}
  dto/AnomalyReportResponse.java

global/config/AiConfig.java   — ChatClient 빈 정의
```

**Consumer 변경:**
```java
// OrderCreatedConsumer.consume() 내부
try {
    anomalyDetectionService.detect(event);
} catch (Exception e) { ... }  // AI 파이프라인 장애 격리
```

**OrderRepository 변경:**
```java
@EntityGraph(attributePaths = {"product"})
@Query("SELECT o FROM Order o WHERE o.member.id = :memberId AND o.createdAt >= :windowStart ...")
List<Order> findRecentOrdersByMemberId(...);
```
`@EntityGraph`로 `product`를 즉시 로딩 — `AiReportGenerator`에서 product.getId() 접근 시
LazyInitializationException 방지.

---

## 주의사항

- `OPENAI_API_KEY` 환경변수 미설정 시 AI 호출은 실패하고 `status=AI_FAILED`로 저장된다.
  서버 기동 자체는 정상 (기본값 `dummy`로 Spring AI 빈 생성, 실제 호출 시점에만 오류).
- Spring AI `1.0.0-M6` 사용 — GA (`1.0.0`) 버전은 Maven Central 미배포 확인.
  M6는 Spring Boot 3.4.x와 호환.

---

## 배운 점

**1. 추상화 계층 선택의 기준**
Spring AI의 `ChatClient`는 `RestTemplate`보다 추상화 수준이 높다.
추상화가 높을수록 테스트 어려움도 증가한다 (fluent chain mock 문제).
`AiReportGenerator` 분리로 이 문제를 해결한 것처럼,
추상화 계층 선택은 "무엇을 감추는가"와 "테스트 경계를 어디에 둘 것인가"의 균형이다.

**2. AI 파이프라인은 비핵심 흐름이다**
주문 완료는 AI 리포트 생성과 무관해야 한다.
Kafka가 주문 후처리를 분리했듯, AI 호출도 주문 핵심 흐름에서 격리해야 한다.
AI API의 불안정성(레이턴시, 장애)은 LLM 서비스 특성상 불가피하다.

**3. 룰 기반 + AI의 조합**
AI를 모든 데이터에 적용하는 것보다, 룰 기반으로 먼저 필터링 후 의심 케이스만 AI에 보내는 패턴이
비용·속도 양면에서 현실적이다. 이 패턴은 실제 이상 탐지 시스템에서 표준적으로 사용된다.

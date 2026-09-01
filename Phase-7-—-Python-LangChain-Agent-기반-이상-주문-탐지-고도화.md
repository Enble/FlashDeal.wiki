## 배경

Phase 6에서 Spring AI ChatClient로 이상 주문 탐지를 구현했다.
`AiReportGenerator`는 ChatClient를 통해 GPT에 주문 목록을 전달하고, 한국어 요약 문자열(raw string)을 반환받아 DB에 저장한다.

이 방식의 한계:
1. **raw string 반환**: severity(HIGH/MEDIUM/LOW) 분류나 recommendation 추출이 불가. 관리자가 텍스트를 읽고 판단해야 한다.
2. **단순 단일 호출**: 어뷰징 패턴 데이터베이스(RAG)를 참조하거나, 주문 통계를 계산하는 다단계 추론이 불가.
3. **Spring AI 생태계 제약**: LangChain, FAISS, aiokafka, LangSmith 등 AI 파이프라인에 필요한 라이브러리가 Python 우선 생태계다.

Phase 7 목표: Spring AI를 Python LangChain Agent 마이크로서비스로 교체해 다단계 추론 + 구조화 출력 + RAG 파이프라인을 구현한다.

---

## 설계 결정

### TDR-010: Python 마이크로서비스 분리

**선택지:**
- A. Spring AI 확장 (structured output 추가, RAG 연동)
- B. Python FastAPI 독립 마이크로서비스

**결론: B 선택 (Python 마이크로서비스)**

Spring AI는 2024년 기준 structured output과 tool calling 지원이 Beta 수준이며, FAISS 연동이 공식 지원되지 않는다.
LangChain (`create_openai_tools_agent`, `with_structured_output`, `FAISS.from_documents`)은 Python에서 안정적으로 지원된다.

서비스 분리의 추가 이점:
- AI 분석 지연(p50 11.5s)이 Spring Boot 메인 서비스에 영향을 주지 않는다.
- Python 워커 수 독립 조절 가능.
- AI 서비스 장애 시 Spring Boot는 정상 운영 유지.

**분리 방식**: Kafka를 통해 Spring Boot → Python으로 이벤트를 전달한다.
Spring Boot가 `anomaly-detected` 토픽에 발행하고, Python `AnomalyConsumer`(aiokafka)가 소비한다.
이미 Phase 5부터 Kafka 인프라가 있으므로 추가 인프라 없이 연결 가능하다.

---

### TDR-011: 2-step 파이프라인 — AgentExecutor + with_structured_output

**문제**: Agent가 도구를 실행하면서 동시에 구조화된 JSON을 반환하게 하면 어떻게 될까?

```
# 1-step 시도 (실패 이유)
agent = create_openai_tools_agent(llm.with_structured_output(AnomalyAnalysis), tools, prompt)
```

LLM이 JSON 스키마 준수에 집중하느라 tool_use 단계를 건너뛰는 문제가 발생한다.
OpenAI의 tool calling과 structured output은 동시에 활성화할 수 없다 (API 제약).

**결론: 2-step 분리**

```
Step 1: AgentExecutor — 도구를 자유롭게 실행해 컨텍스트 수집
  ├─ search_similar_patterns (FAISS) → 유사 어뷰징 패턴 top-3
  └─ summarize_order_context        → 주문 통계 (건수, 수량, 주문 간격)

Step 2: with_structured_output — 수집된 컨텍스트로 JSON 강제 변환
  → AnomalyAnalysis(severity, explanation, recommendation)
```

Step 1 출력(agent_output)을 Step 2 입력으로 넣어 컨텍스트를 이어받는다.
두 단계 모두 `gpt-4o-mini`, `temperature=0`으로 재현 가능성을 확보한다.

---

### TDR-012: FAISS RAG — 어뷰징 패턴 few-shot 주입

**문제**: LLM만으로 이상 주문을 판단하면 범용적인 답변이 나온다.
"최근 10분 내 2건 주문"을 "스캘핑인지", "단순 취소 후 재주문인지", "봇 사용인지" 구분하려면 도메인 컨텍스트가 필요하다.

**해결**: 어뷰징 패턴 20개를 FAISS에 임베딩 저장 (포트폴리오 시연용 few-shot 데이터).
Agent가 `search_similar_patterns(query)` 도구를 호출하면, 현재 이상 패턴과 유사도 top-3 패턴이 컨텍스트로 주입된다.

```
쿼리: "최근 10분 내 2건 주문 감지"
→ [유사도 0.912] 회원이 10분 내 동일 상품을 3회 이상 주문. 한정판 스캘핑 패턴.
→ [유사도 0.887] 1분 이내 동일 상품 2건 연속 주문. 재고 선점 후 취소 패턴.
→ [유사도 0.843] 플래시 세일 시작 동시 봇 자동 주문 패턴.
```

임베딩 모델: `text-embedding-3-small` (비용 대비 성능 균형).
애플리케이션 시작 시(`lifespan`) 한 번만 임베딩하고 메모리에 유지한다.

**OPENAI_API_KEY 미설정 시**: `_mock_mode = True`로 전환, FAISS 초기화 건너뜀.
Mock 분석 결과를 반환해 API 키 없이도 파이프라인 전체 동작을 검증 가능하게 한다.

---

### TDR-013: Spring-Python 직렬화 경계 — LocalDateTime ISO-8601 명시화

**문제 발견 과정**:
Spring Boot `AnomalyDetectedEvent`의 `OrderSummary.createdAt`을 초기에 `LocalDateTime` 타입으로 선언했다.
Jackson 기본 직렬화는 `LocalDateTime`을 배열로 직렬화한다:

```json
"createdAt": [2026, 3, 15, 10, 30, 0, 123456789]
```

Python Pydantic `RecentOrder.created_at: str` 필드는 이 배열을 파싱하지 못한다.
`AnomalyDetectedEvent.model_validate(msg.value)` 단계에서 `ValidationError` 발생.

**해결**: `OrderSummary.createdAt`을 `String` 타입으로 변경하고 포맷을 명시화.

```java
// AnomalyDetectionService.java
.map(o -> new OrderSummary(o.getId(), o.getProduct().getId(), o.getQuantity(),
        o.getCreatedAt().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME)))
```

```java
// AnomalyDetectedEvent.java
public record OrderSummary(
    Long orderId, Long productId, Integer quantity,
    String createdAt  // ISO-8601: "2026-03-15T10:30:00"
) {}
```

**교훈**: Jackson ObjectMapper 스코프(Spring Boot)와 Pydantic 스코프(Python)는 타입 규약이 다르다.
서비스 간 직렬화 경계에서는 날짜 타입을 문자열로 명시화하는 것이 안전하다.

---

## 구현 구조

```
[Spring Boot] AnomalyDetectionService.detect(OrderCreatedEvent)
  ├─ 룰 체크: 10분 내 memberId 2건 이상?
  ├─ AnomalyReport(status=PENDING) 저장
  └─ Kafka "anomaly-detected" 발행
       └─ AnomalyDetectedEvent(reportId, memberId, triggerOrderId, detectedReason, recentOrders)

[Python ai-detector] AnomalyConsumer (aiokafka)
  └─ "anomaly-detected" 토픽 소비
       └─ analyze_anomaly(event)
            ├─ Step 1: AgentExecutor.ainvoke()
            │   ├─ search_similar_patterns(detectedReason) → FAISS top-3
            │   └─ summarize_order_context(memberId, json) → 통계
            └─ Step 2: analysis_chain.ainvoke(agent_output)
                 └─ with_structured_output(AnomalyAnalysis)
                      → severity / explanation / recommendation
       └─ DB: AnomalyReport.status = "ANALYZED"

[Python ai-detector] FastAPI
  ├─ GET  /anomaly-reports           → 전체 목록
  ├─ GET  /anomaly-reports/{id}      → 단건 조회
  ├─ GET  /anomaly-reports/stats/latency → p50/p95/p99 통계
  └─ POST /anomaly-reports/backfill  → PENDING 상태 재분석
```

### Python 서비스 파일 구조

```
ai-detector/
  main.py                           — FastAPI + lifespan (DB·벡터스토어·Agent 초기화)
  app/
    config.py                       — Settings (pydantic-settings, .env)
    schemas/anomaly.py              — AnomalyDetectedEvent, AnomalyAnalysis, AnomalyReportResponse
    agent/
      anomaly_agent.py              — analyze_anomaly(), get_latency_stats()
      tools.py                      — search_similar_patterns, summarize_order_context (@tool)
      vector_store.py               — init_vector_store(), FAISS 20개 패턴
    consumer/anomaly_consumer.py    — AnomalyConsumer (aiokafka)
    db/
      models.py                     — AnomalyReport SQLAlchemy 모델
      session.py                    — async_session, init_db()
    api/reports.py                  — FastAPI 라우터 4개 엔드포인트
```

### Spring Boot 측 변경

```
domain/anomaly/
  AnomalyReport.java                — status: PENDING → ANALYZED / ANALYSIS_FAILED
  AnomalyDetectionService.java      — 룰 체크 → PENDING 저장 → Kafka 발행
  event/AnomalyDetectedEvent.java   — OrderSummary.createdAt: String (ISO-8601)
  AnomalyReportController.java      — GET /admin/anomaly-reports (조회만, AI는 Python 담당)

global/config/KafkaTopicConfig.java — ANOMALY_DETECTED 토픽 추가
```

Phase 6의 `AiReportGenerator`, `AiConfig` (Spring AI)는 제거한다.

---

## 측정 결과 (LangSmith 실측, n=15, gpt-4o-mini, temperature=0)

| 항목 | 결과 |
|------|------|
| Pydantic 검증 성공률 | **100%** (15/15) |
| 분석당 tool 호출 횟수 | **2회** (search + summarize 각 1회) |
| Agent 전체 latency p50 | **11.5s** |
| Agent 전체 latency p95 | **16.3s** |
| LLM API 호출 횟수/분석 | 3회 (Step 1 추론 + tool 결과 처리 + Step 2) |

p50 11.5s는 LLM API 3회 호출이 포함된 값이다.
주문 생성 흐름(P99 105ms)과 완전히 분리되어 있으므로 사용자 경험에 영향 없다.

---

## 주의사항

- **OPENAI_API_KEY 미설정**: Mock 모드로 자동 전환. 파이프라인 구조 자체는 동일하게 동작한다.
- **LangSmith 트레이싱**: 환경변수 `LANGSMITH_TRACING=true`, `LANGSMITH_API_KEY`, `LANGSMITH_PROJECT` 설정 시 자동 활성화.
  `config.py`에서 관리하지 않고 LangChain SDK가 `os.environ`에서 직접 읽는다.
- **Kafka 주소 분리**: 
  - Spring Boot(호스트): `localhost:9092`
  - Python(컨테이너 내부): `kafka:9094` (docker-compose 서비스명)
- **backfill API**: `POST /anomaly-reports/backfill`은 Kafka 메시지가 이미 커밋된 후 Agent를 추가했을 때 PENDING 리포트를 재분석한다. `recent_orders`가 DB에 없으므로 빈 목록으로 분석한다.

---

## 배운 점

**1. Agent 프레임워크는 도구 조합의 문제를 프롬프트 설계로 해결한다**

AgentExecutor는 "어떤 도구를 몇 번 쓸지"를 LLM이 결정한다.
`max_iterations=5`로 상한을 두지 않으면 불필요한 반복 호출이 발생할 수 있다.
시스템 프롬프트에 "반드시 두 도구를 모두 사용하라"고 명시해야 도구 호출 2회가 안정적으로 보장된다.

**2. Structured output은 프롬프트가 아니라 스키마로 강제한다**

`ChatClient.call().content()`로 JSON 형식을 요청하면 마크다운 코드블록이 포함되거나 필드가 누락되는 경우가 생긴다.
`with_structured_output(AnomalyAnalysis)`는 OpenAI function calling을 내부적으로 사용해 Pydantic 스키마를 강제한다.
15/15 검증 성공률은 이 설계의 직접적인 결과다.

**3. 언어 경계의 직렬화 규약은 명시적으로 정의해야 한다**

Jackson이 "알아서" 직렬화하는 것이 Java 애플리케이션 내에서는 편리하지만,
언어 경계를 넘을 때는 소비자(Python)가 파싱할 수 있는 형태로 명시화해야 한다.
날짜/시간 타입은 ISO-8601 문자열로 정규화하는 것이 언어 간 가장 안전한 규약이다.

**4. 레이턴시가 높은 AI 파이프라인은 비동기 분리가 전제 조건이다**

p50 11.5s 레이턴시를 동기 흐름에 넣으면 주문 API가 수십 초짜리 API가 된다.
Kafka 비동기 소비 구조(Phase 5)가 이미 있었기 때문에, Phase 7의 추가 비용이 거의 없었다.
파이프라인의 각 단계가 독립적으로 확장 가능해야 한다는 원칙이 여기서도 검증된다.

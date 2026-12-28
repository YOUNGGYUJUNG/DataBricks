# [S01] 메달리온 아키텍처 및 기본 SQL·PySpark 프로덕션 설계 원칙

## 1. 메달리온 아키텍처 (Bronze, Silver, Gold) 심화

메달리온 아키텍처는 각 계층이 **독립적인 재처리 경계(Recovery Boundary)** 역할을 수행하여, 다운스트림 장애가 발생하더라도 외부 원천 시스템을 다시 조회하지 않고 파이프라인을 복구할 수 있게 해줍니다.

| 계층 | 주요 목적 | 데이터 상태 및 스키마 특성 | 주요 소비자 및 활용처 |
| :--- | :--- | :--- | :--- |
| **Bronze (원천 계층)** | 외부 소스의 원본 데이터 무손실 수집 및 이력 보존 | 원본 포맷 유지, Append 전용 적재, 스키마 변경 허용(`VARIANT` 또는 `_rescued_data` 활용) | 데이터 엔지니어링 재처리, 파이프라인 감사 및 백필 |
| **Silver (정제 계층)** | 데이터 검증, 중복 제거, 표준화 및 엔터프라이즈 엔티티 통합 | 스키마 강제 적용, 결측치 및 불량 레코드 필터링, SCD Type 1 및 Type 2 반영 | 데이터 사이언스 피처 탐색, 셀프서비스 애드혹 SQL 분석 |
| **Gold (집계 계층)** | 도메인별 비즈니스 KPI 산출 및 리포팅 최적화 | 차원 모델링(Star Schema) 또는 요약 집계 완료, 낮은 지연 시간의 읽기 최적화 | BI 대시보드, 경영진 리포트, Unity Catalog Metric Views |

### 프로덕션 기능과 메달리온 계층 매핑
* **Bronze 수집:** 증분 Append 전용 **Streaming Table** 활용, 반정형 JSON은 `VARIANT` 또는 `_rescued_data`와 함께 보존.
* **Bronze → Silver 정제:** 중복 제거(`dropDuplicates`/Window) + `AUTO CDC` 기반 SCD Type 1·2 병합 + Expectations 위반 레코드는 **Quarantine 테이블**로 분기.
* **Silver → Gold 서빙:** 선언적 **Materialized View** + Silver 테이블의 **Change Data Feed(CDF)** 소비 + Gold 계층 위 **Unity Catalog Metric Views**로 BI KPI 일관성 보장.

---

## 2. 핵심 SQL / PySpark DataFrame 연산 매핑 및 Catalyst 최적화

Databricks에서 Spark SQL과 PySpark DataFrame API는 동일한 **Catalyst Optimizer**와 **Photon** 실행 엔진을 공유합니다.

| 변환 목적 | Spark SQL 구문 | PySpark DataFrame 연산 | 주요 활용 포인트 |
| :--- | :--- | :--- | :--- |
| 컬럼 추출 (Projection) | `SELECT col1, col2` | `df.select("col1", "col2")` | 불필요한 컬럼 조기 제거로 메모리 절감 |
| 조건 필터링 | `WHERE status = 'ACTIVE'` | `df.filter(col("status") == "ACTIVE")` | `where()`와 `filter()`는 동일하게 동작 |
| 파생 컬럼 추가·수정 | `SELECT price * qty AS total` | `df.withColumn("total", col("price") * col("qty"))` | 기존 컬럼명 지정 시 덮어쓰기 수행 |
| 결측치 치환 | `COALESCE(discount, 0)` | `coalesce(col("discount"), lit(0))` | 첫 번째 Non-Null 값 반환으로 연산 오류 방지 |
| 그룹 집계 | `GROUP BY dept_id` | `df.groupBy("dept_id").agg(sum("sales"))` | `agg()` 내부에 다수 집계 함수 동시 지정 |
| 중복 제거 | `SELECT DISTINCT user_id` | `df.select("user_id").distinct()` | 특정 키 기준 중복 제거는 `dropDuplicates(["user_id"])` |

---

## 3. 지연 평가(Lazy Evaluation)와 프로덕션 변환 설계 3원칙

* **좁은 변환 (Narrow Transformation):** 단일 파티션 내 처리 (`select`, `filter`, `withColumn`). 네트워크 셔플 없음.
* **넓은 변환 (Wide Transformation):** 파티션 간 네트워크 재분배 발생 (`groupBy`, `join`, `orderBy`, `distinct`).

### 설계 3원칙
1. **조기 필터링 및 컬럼 프루닝:** `join`/`groupBy` 전에 `filter`와 `select`를 먼저 배치하여 셔플 전송량과 파일 스캔 범위를 최소화합니다.
2. **내장 함수 최우선 활용:** 문자열 파싱, 날짜 변환, 조건 분기(`when().otherwise()`)는 JVM/Photon에서 벡터화되는 `pyspark.sql.functions`로 작성합니다.
3. **순수 변환 함수 모듈화:** 입력 DataFrame을 받아 변환된 DataFrame을 반환하는 순수 `.py` 함수로 분리하여 `assertDataFrameEqual` 단위 테스트에 바로 연결합니다.

### 실전 예제: 조기 필터링 + 내장 함수 기반 모듈형 PySpark 정제 함수
```python
from pyspark.sql import DataFrame, functions as F

def summarize_customer_sales(raw_orders_df: DataFrame) -> DataFrame:
    filtered_df = (
        raw_orders_df
        .select("customer_id", "status", "gross_amount", "discount_amount")
        .filter((F.col("status") != "CANCELLED") & F.col("customer_id").isNotNull())
    )
    enriched_df = filtered_df.withColumn(
        "net_amount",
        F.col("gross_amount") - F.coalesce(F.col("discount_amount"), F.lit(0.0))
    )
    return (
        enriched_df
        .groupBy("customer_id")
        .agg(
            F.count("*").alias("order_count"),
            F.sum("net_amount").alias("total_net_sales")
        )
    )
```

# [M01] 프로덕션 Python/SQL 코드 개발 & Lakeflow SDP·Streaming (비중 23%)

## 1. 모듈형 프로젝트 & 의존성 관리

* **모듈화 원칙:** 프로덕션 코드는 노트북에 비즈니스 로직을 몰아넣지 않고, Python 패키지(`.py` 모듈 또는 `.whl`)로 분리한 뒤 DABs(Declarative Automation Bundles)로 배포하고 테스트합니다.
* **라이브러리 스코프 및 충돌 해결:**
  * **Notebook-scoped (`%pip install`):** 현재 노트북 세션에만 격리 적용. 클러스터 전체에 영향을 주지 않아 팀원 간 의존성 충돌 방지에 유리합니다.
  * **Environment / Cluster-scoped:** PyPI, `.whl`, `.tar.gz`, Maven 라이브러리를 클러스터나 Job Task 환경에 지정. 재현성을 위해 버전 고정(`requirements.txt`, `pyproject.toml`, wheel 패키징)이 필수입니다.
  * **우선순위 및 트러블슈팅:** 동일 패키지의 버전 충돌 시 **Notebook-scoped `%pip`가 클러스터 기본 버전을 오버라이드**합니다. Init script는 클러스터 시작 시간 증가 및 유지보수 부담이 크므로 Python 패키지 설치 용도로는 비권장합니다(OS 레벨 의존성 등 불가피한 경우만 사용).

---

## 2. PySpark UDF vs Pandas UDF (벡터화 실행)

* **일반 Python UDF의 병목:** JVM(Spark) ↔ Python 워커 프로세스 간 **행(Row) 단위 직렬화/역직렬화(Pickle)** 오버헤드가 극심하며 Catalyst Optimizer 최적화 대상에서 제외됩니다.
* **성능 최적화 우선순위:**
  1. **Spark 내장 SQL/DataFrame 함수 (`pyspark.sql.functions`)** — JVM/Photon에서 직접 실행 (가장 빠름)
  2. **Pandas UDF (`@pandas_udf`)** — **Apache Arrow**를 사용해 컬럼형 배치(Batch) 단위로 직렬화 비용을 대폭 절감하고 벡터화 연산 수행
  3. **일반 Python UDF (`@udf`)** — 불가피한 최후 수단
* **Pandas UDF 주요 유형:**
  * `Series-to-Series`: 일반적인 컬럼 단위 벡터화 변환
  * `Iterator of Series-to-Iterator of Series`: ML 모델 로딩이나 DB 클라이언트 초기화 등 무거운 리소스를 **파티션당 1회만 초기화**할 때 필수
  * `Grouped Map (applyInPandas)`: 그룹별 DataFrame 단위 복합 연산

---

## 3. Lakeflow Spark Declarative Pipelines (SDP, 구 DLT)

### 오브젝트 선택 기준
* **Streaming Table (`CREATE OR REFRESH STREAMING TABLE`):** 증분(Incremental) Append 전용 소스(Auto Loader, Kafka, 다른 Streaming Table의 Append) 처리. 상태(Checkpoint) 관리가 내장되어 있습니다.
* **Materialized View (`CREATE OR REFRESH MATERIALIZED VIEW`):** 집계, 조인, SCD/업데이트가 발생한 소스의 선언적 결과 계산. 엔진이 가능하면 증분 갱신(Incremental Refresh), 불가능하면 전체 재계산을 자동 판단합니다.
* **Temporary / Persisted View:** 물리적 저장 없이 논리적 변환 단계를 재사용하거나 중간 품질 검사(Expectations) 경유용으로 활용합니다.

### AUTO CDC (`CREATE FLOW ... AS AUTO CDC INTO`, 구 `APPLY CHANGES INTO`)
* CDC 피드(삽입/수정/삭제)에서 순서가 뒤바뀐(Out-of-order) 이벤트를 `SEQUENCE BY` 컬럼 기준으로 정렬해 최신 상태를 유지합니다.
* `STORED AS SCD TYPE 1` (최신 값 덮어쓰기) vs `STORED AS SCD TYPE 2` (`__START_AT`, `__END_AT` 컬럼으로 이력 추적).
* 삭제 처리: `APPLY AS DELETE WHEN operation = 'DELETE'`
* 특정 컬럼 변경 시에만 이력 생성: `TRACK HISTORY ON ...` (또는 `EXCEPT`)
* **주의:** `AUTO CDC` 대상 테이블은 **Streaming Table**이어야 하며, 다운스트림에서 SCD Type 2 테이블을 읽을 때 스트리밍으로 읽으려면 변경 사항 처리를 고려해야 합니다(일반적으로 Materialized View 또는 `skipChangeCommits` 옵션 검토).

---

## 4. Structured Streaming 심화 (상태·Watermark·복구)

### Trigger 선택
* `trigger(availableNow=True)`: 비용 효율적인 **증분 배치** 처리의 프로덕션 표준. 도착한 모든 가용 데이터를 여러 마이크로배치로 나누어 처리 후 자동 종료합니다(`once=True`는 구식으로 대용량 백로그 시 단일 배치 OOM 위험).
* `trigger(processingTime="1 minute")`: 저지연 상시 스트리밍.

### Stateful 연산 & Watermark
* 집계(`groupBy`), 중복 제거(`dropDuplicates`), Stream-Stream Join은 상태를 유지합니다(RocksDB State Store 권장).
* `withWatermark("event_time", "10 minutes")`: 이벤트 시간 기준으로 최대 관측 시각에서 10분 이전의 지연 데이터(Late Data)는 무시하고 해당 구간의 상태(State)를 메모리에서 정리(Eviction)하여 무한 상태 증가(OOM)를 방지합니다.
* **핵심 함정:** Watermark와 `dropDuplicates`를 함께 쓸 때는 **반드시 Watermark 컬럼을 중복 제거 키 목록에 포함**해야 상태가 정리됩니다.

### Checkpoint & 장애 복구
* 쿼리마다 고유한 `checkpointLocation` 필수(공유 금지). 오프셋과 상태 스냅샷을 저장합니다.
* 단순 로직 변경은 재시작으로 이어갈 수 있으나, 상태 스키마나 집계 키가 바뀌면 체크포인트 호환 불가 → 새 체크포인트 및 백필이 필요합니다.

### `foreachBatch` 패턴과 멱등성(Idempotency)
* Delta 테이블 대상 `MERGE INTO` 또는 다중 싱크(Multiple Sinks) 동시 기록 시 사용합니다.
* 재시도 시 중복 기록을 막기 위해 `batch_id`를 활용하거나, **`txnAppId` / `txnVersion` 옵션(Delta Idempotent Writes)** 또는 멱등적 `MERGE` 키 설계가 필수입니다.

---

## 5. 프로덕션 테스트 패턴

* **PySpark 내장 테스트 유틸리티 (`pyspark.testing`):**
  * `assertDataFrameEqual(actual_df, expected_df)`: 행 순서 무시 옵션(`checkRowOrder=False`), 부동소수점 허용 오차(`rtol`, `atol`) 지원.
  * `assertSchemaEqual(actual_schema, expected_schema)`: 컬럼명·데이터 타입 일치 검증.
* **테스트 전략:**
  * **단위 테스트(Unit Test):** 순수 변환 함수(`DataFrame → DataFrame`)를 `pytest` + 로컬 Spark 또는 Databricks Connect로 검증.
  * **통합 테스트(Integration Test):** DABs의 `dev`/`staging` 타깃에 파이프라인 배포 후 샘플 데이터로 End-to-End 검증.

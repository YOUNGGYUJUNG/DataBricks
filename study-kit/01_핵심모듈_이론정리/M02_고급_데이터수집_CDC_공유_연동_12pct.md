# [M02] 고급 데이터 수집·CDC·공유·연동 (비중 12%)

> 2026년 10월 개편에서 비중이 7% → **12%**로 가장 크게 확대된 영역입니다. 각 기술의 **데이터 이동 여부, 접근 방향, 읽기/쓰기 제약**을 정확히 구분해야 합니다.

---

## 1. 다양한 포맷 수집 & Auto Loader (`cloudFiles`) 심화

* **지원 포맷:** Delta, Parquet, Avro, JSON, CSV, **XML** (`rowTag` 필수), **Apache Iceberg** 등.
* **Auto Loader (`cloudFiles`) 프로덕션 핵심 옵션:**
  * `cloudFiles.schemaLocation`: 추론된 스키마 저장 경로(필수).
  * `cloudFiles.schemaEvolutionMode`:
    * `addNewColumns` (기본값): 새 컬럼 발견 시 `UnknownFieldException`으로 스트림 실패 후 스키마 업데이트 → 재시작 시 자동 반영 (Job 자동 재시도 정책 또는 SDP와 조합).
    * `rescue`: 스트림을 중단하지 않고 예상치 못한 컬럼/타입 불일치 데이터를 `_rescued_data` JSON 컬럼에 보존.
    * `failOnNewColumns`: 스키마 변경 시 즉시 실패(엄격한 데이터 계약 강제).
    * `none`: 새 컬럼 무시.
  * `cloudFiles.rescuedDataColumn`: 기본 `_rescued_data`. 데이터 유실 방지 및 사후 모니터링 핵심.
  * `cloudFiles.schemaHints`: 특정 컬럼의 데이터 타입을 명시적으로 고정.
* **파일 탐색 모드 (File Discovery Modes):**
  * **Directory Listing** (기본값): 중소 규모 경로. 사전순 경로 구조일 때 `cloudFiles.useIncrementalListing` 활용.
  * **Managed File Events (`cloudFiles.useManagedFileEvents = 'true'`):** UC External Location 수준에서 이벤트를 1회 구성해 여러 스트림이 공유하는 최신 권장 방식 (`useNotifications`와 동시 사용 금지).
  * **File Notification (`cloudFiles.useNotifications = 'true'`):** 클라우드 큐(SQS/Event Grid/PubSub) 이벤트 기반 → 수백만 개 이상 대규모 파일 적재 시 지연·API 비용 절감.

---

## 2. Lakeflow Connect (관리형 DB CDC 수집)

* **지원 OLTP 소스:** **SQL Server, MySQL, PostgreSQL** 등 외부 관계형 데이터베이스에서 증분 변경 데이터를 관리형 파이프라인으로 수집합니다.
* **3단계 아키텍처 구성 요소:**
  1. **Connection:** Unity Catalog 외부 연결 자격 증명.
  2. **Ingestion Gateway (수집 게이트웨이):** 소스 DB의 변경 로그(SQL Server CDC/Change Tracking, PostgreSQL Logical Replication/WAL, MySQL Binlog)를 읽어 Unity Catalog **Staging Volume**에 기록 (로그 만료 방지를 위해 보통 Continuous 실행).
  3. **Ingestion Pipeline (수집 파이프라인):** Staging Volume의 변경 이벤트를 읽어 타깃 Unity Catalog Delta 테이블(Streaming Table)에 SCD Type 1/2로 반영 (SLA에 맞춰 Schedule 실행).
* **시험 포인트:** 커스텀 Debezium/Kafka 인프라를 직접 운영하지 않고 최소 운영 오버헤드로 OLTP CDC를 연동해야 하는 시나리오 → **Lakeflow Connect** 선택.

---

## 3. Apache Iceberg & UniForm (Universal Format)

* **Apache Iceberg 상호운용성:** Databricks에서 외부 Iceberg 테이블을 Unity Catalog로 읽거나, Managed Iceberg / Delta **UniForm**을 통해 외부 Iceberg 클라이언트(Trino, Snowflake, BigQuery, Athena 등)가 데이터 복사 없이 읽도록 지원합니다.
* **UniForm 활성화 조건:**
  * 테이블 속성: `delta.universalFormat.enabledFormats = 'iceberg'`
  * **필수 선행 조건:** Column Mapping 활성화(`delta.columnMapping.mode = 'name'` 또는 `'id'`) + 호환성 프로토콜(`delta.enableIcebergCompatV2 = 'true'` 또는 `delta.enableIcebergCompatV3 = 'true'`, 둘 중 하나만 선택).
  * 특징: 데이터 파일(Parquet)은 단일 사본 유지, Iceberg 메타데이터만 백그라운드에서 **비동기 자동 생성**, 외부 클라이언트는 **읽기 전용**.
  * `IcebergCompatV2`는 Deletion Vectors·`VARIANT`·SDP 테이블 미지원 → 기존 삭제 벡터 테이블 전환 시 `REORG TABLE ... APPLY (UPGRADE UNIFORM(ICEBERG_COMPAT_VERSION = 2))` 필요. 최신 기능 호환이 필요하면 `IcebergCompatV3` 사용.
* **외부 엔진 쓰기(Read & Write) 필요 시:** `CREATE TABLE ... USING iceberg` 기반의 **Unity Catalog Managed Iceberg** + Iceberg REST Catalog API 사용.

---

## 4. Delta Sharing (D2D vs D2O)

* **핵심 가치:** 데이터 복사/ETL 없이 실시간으로 라이브 테이블, 뷰, 볼륨, AI 모델을 조직 외부·타 클라우드·타 플랫폼과 안전하게 공유합니다.
* **2가지 프로토콜 모드:**
  * **Databricks-to-Databricks (D2D):** 수신자도 Unity Catalog 활성화 Databricks 워크스페이스 사용. **Sharing Identifier** 교환으로 인증 자동화. 테이블뿐 아니라 **뷰, 구체화된 뷰, 메트릭 뷰, 볼륨, 노트북, AI 모델, CDF/History**까지 가장 폭넓게 지원.
  * **Databricks-to-Open (D2O / Open Sharing):** 수신자가 Pandas, Spark, Power BI, Tableau 등 비-Databricks 클라이언트. **Activation Link → Bearer Token**(만료/로테이션 관리 필요) 기반 인증. 주로 Delta 테이블 중심 지원.
* **보안·비용:** 네트워크 Egress 비용 최소화(클라우드/리전 고려), `WITH HISTORY` 설정 시 Time Travel 및 CDF 공유 가능.

---

## 5. Clean Rooms & Lakehouse Federation

* **Databricks Clean Rooms:**
  * 민감한 원본 데이터를 서로에게 **직접 노출하지 않고(Zero Data Exposure)** 여러 조직이 격리된 Serverless 환경에서 조인·분석·ML 모델을 공동 실행 (예: 광고주-매체사 고객 매칭, 병원-AI 스타트업 공동 연구).
  * Delta Sharing 기반으로 동작하며, 사전에 승인된 노트북/쿼리만 실행 가능. 독점 알고리즘은 UC Volume의 Private Library로 보호 가능.
* **Lakehouse Federation (쿼리 연합):**
  * 데이터를 Databricks로 **복사/이동하지 않고** 외부 DB(PostgreSQL, MySQL, Snowflake, BigQuery, Redshift, SQL Server 등)를 Unity Catalog의 **Foreign Catalog**로 등록해 단일 거버넌스(권한, 계보) 아래 즉시 SQL 쿼리.
  * **Predicate Pushdown**으로 필터 연산을 외부 DB에 위임해 네트워크 전송량 최소화.
  * **선택 기준:** 실시간 원천 조회·임시 탐색·데이터 복제 불가 → **Lakehouse Federation** / 반복적 대용량 분석·ETL·고성능·SCD Type 2 필요 → **Lakeflow Connect로 Delta 수집**.

---

## 6. [M02 총정리] 5대 데이터 연동·공유 아키텍처 실전 판별 매트릭스

| 지문 핵심 요구사항 (판별 힌트) | 데이터 위치 및 접근 방향 | 쓰기/변경 가능 여부 | 정답 아키텍처 |
| :--- | :--- | :--- | :--- |
| Databricks의 Delta 테이블을 **외부 Iceberg 엔진(Trino, Snowflake, Athena)**이 복제 없이 조회 | Databricks 저장 → 외부 엔진이 조회 | Databricks만 쓰기 (외부는 **읽기 전용**) | **Delta Lake UniForm** |
| **외부 RDBMS(PostgreSQL, MySQL 등)나 외부 카탈로그**를 복제 없이 Databricks SQL로 즉시 통합 조회 | 외부 시스템 저장 → Databricks가 조회 | **읽기 전용** (원천 DB 쿼리 부하 발생) | **Lakehouse Federation** (Foreign Catalog) |
| 외부 OLTP DB의 변경분(WAL/Binlog)을 커스텀 Kafka 없이 지속 수집해 **SCD Type 1/2 및 고성능 BI 집계** 수행 | 외부 DB → Staging Volume → UC Delta 적재 | 타깃 Streaming Table에 **증분 병합 적재** | **Lakeflow Connect** (관리형 DB CDC) |
| 라이브 테이블·뷰·볼륨·AI 모델을 **타 워크스페이스(D2D) 또는 Power BI·Pandas 등 외부 수신자(D2O)**에게 실시간 공유 | 제공자 스토리지 유지 → 수신자가 직접 조회 | 수신자는 **읽기 전용** (Sharing Identifier 또는 토큰) | **Delta Sharing** (D2D / D2O) |
| 여러 기업·파트너가 **민감 원본 데이터를 서로 노출하지 않고** 격리된 환경에서 공동 조인·ML 협업 수행 | 각 참여자 스토리지 유지 → 격리 Serverless 실행 | 사전 승인된 노트북·쿼리만 통제 실행 | **Databricks Clean Rooms** |

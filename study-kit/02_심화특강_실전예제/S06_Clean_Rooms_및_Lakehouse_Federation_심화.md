# [S06] Clean Rooms 및 Lakehouse Federation 심화

## 1. Clean Rooms vs Lakehouse Federation vs Lakeflow Connect 비교

| 구분 | Databricks Clean Rooms | Lakehouse Federation | Lakeflow Connect |
| :--- | :--- | :--- | :--- |
| **핵심 목적** | 조직 간 민감 데이터 비공개 공동 분석 및 ML 협업 | 데이터 복사 없는 외부 이기종 DB 실시간 통합 쿼리 | 외부 OLTP DB 변경 데이터의 지속적 증분 수집(CDC) |
| **데이터 이동 여부** | 원본 미노출 (Delta Sharing 기반 격리 실행) | 데이터 이동·복제 없음 (원천 DB 직접 조회) | Staging Volume을 거쳐 타깃 Delta 테이블로 물리 적재 |
| **주요 기술 기반** | Delta Sharing, Serverless 격리, 사전 승인된 노트북·쿼리 통제 | Unity Catalog Connection, Foreign Catalog, Predicate Pushdown | Connection, Ingestion Gateway, Ingestion Pipeline |
| **권장 시나리오** | 광고주-매체사 매칭, 병원-AI 스타트업 협업 등 다자간 보안 협업 | 실시간 원천 조회, 임시 탐색, 데이터 복제 불가 환경 | 반복적 대용량 BI 집계, 고성능 ETL, SCD Type 1·2 이력 관리 |

---

## 2. Databricks Clean Rooms 핵심 원리 및 보안 특성

* **Zero Data Exposure (원본 데이터 무노출):** 참여 조직이 테이블·볼륨·모델을 Clean Room에 연결해도 상대방은 원본 테이블에 대해 `SELECT *` 직접 조회나 데이터 복제를 수행할 수 없습니다.
* **사전 승인된 코드만 격리 실행:** 내부적으로 **Delta Sharing**과 **Serverless 컴퓨팅**을 사용해 데이터를 물리 복제하지 않고 크로스 클라우드/크로스 리전 협업(최대 10개 참여자)을 지원하며, 합의·승인된 노트북만 실행해 집계된 **Output Table**만 도출합니다.
* **지적재산권(IP) 보호:** 독점 알고리즘·모델 로직은 **Unity Catalog Volume** 내 **비공개 라이브러리(Private Library)**로 패키징해 소스 코드를 상대방에게 노출하지 않고 실행할 수 있습니다.
* **거버넌스 유지:** Serverless Egress 통제로 무단 외부 반출을 차단하며, 제공자 측 Unity Catalog의 **행 필터(Row Filter), 열 마스킹(Column Mask), 감사 로그**가 그대로 유지됩니다.

---

## 3. Lakehouse Federation 메커니즘과 핵심 트러블슈팅

### 2단계 구성 및 권한 규칙
1. **Connection 생성:** 외부 DB(PostgreSQL, MySQL, SQL Server, Snowflake, BigQuery, Redshift 등)의 접속 정보·자격 증명 등록.
2. **Foreign Catalog 생성:** Connection을 참조해 외부 DB의 스키마·테이블을 `foreign_catalog.schema.table` 3단계 네임스페이스로 자동 노출.
3. **최소 권한:** 일반 조회 사용자에게는 `USE CATALOG`, `USE SCHEMA`, `SELECT` 부여.

### 핵심 성능 및 보안 함정 3가지
1. **Predicate Pushdown 제한 (성능 병목):** `WHERE` 절에 **커스텀 Python UDF**나 컬럼을 감싸는 복잡한 형변환 표현식(`CAST(DATE_FORMAT(event_ts, 'yyyyMMdd') AS INT) = 20261223`)을 쓰면 푸시다운이 깨져 대량 원본이 Databricks로 전송됩니다 → 원천 DB가 직접 평가 가능한 네이티브 범위 조건(`event_ts >= TIMESTAMP '2026-12-23 00:00:00' AND event_ts < TIMESTAMP '2026-12-24 00:00:00'`)으로 작성해야 합니다.
2. **Delta 전용 기능 적용 불가:** Foreign Catalog의 외부 RDBMS 테이블에는 `Liquid Clustering`, `OPTIMIZE`, `Predictive Optimization`, `Deletion Vectors`, `CDF`, `Time Travel`, 로컬 NVMe `Disk Cache`가 적용되지 않으며, 원천 DB 역기록(`MERGE INTO`/`INSERT`)도 지원되지 않습니다.
3. **컴퓨팅 액세스 모드 권한 함정:**
   * **Standard (구 Shared) / Serverless:** 일반 분석가가 기저 Connection 권한 없이도 `USE CATALOG` + `USE SCHEMA` + `SELECT`만으로 안전 조회 가능.
   * **Dedicated (구 Single User):** Foreign Catalog 조회 시 사용자가 **기저 Connection의 소유자(Owner)**여야 하는 제약 존재 → 최소 권한 원칙을 지키려면 분석가에게 Connection 소유권을 넘기지 말고 **Standard 또는 Serverless 컴퓨팅** 사용을 안내해야 합니다.

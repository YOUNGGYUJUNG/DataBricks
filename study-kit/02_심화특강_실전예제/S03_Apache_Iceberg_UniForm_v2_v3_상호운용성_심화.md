# [S03] Apache Iceberg & UniForm (v2 / v3) 상호운용성 심화

## 1. Delta Lake UniForm 아키텍처 및 운영 제약

Delta Lake와 Apache Iceberg는 모두 물리적인 **Parquet 데이터 파일 계층**과 트랜잭션·스키마를 추적하는 **메타데이터 계층**으로 구성된 오픈 테이블 포맷입니다.

* **단일 Parquet 사본 유지 (Zero Data Duplication):** 기존 Parquet 파일을 복제하지 않고 Delta 메타데이터와 함께 `metadata/` 디렉터리에 Iceberg 메타데이터만 생성합니다.
* **비동기(Asynchronous) 메타데이터 생성:** Delta 트랜잭션 커밋 완료 후 백그라운드에서 비동기로 Iceberg 메타데이터가 생성되어 쓰기 지연을 최소화합니다.
* **외부 Iceberg 클라이언트 읽기 전용(Read-only):** 외부 엔진(Trino, Snowflake, Athena, BigQuery 등)은 UniForm이 켜진 Delta 테이블에 쓰기를 수행할 수 없습니다.
* **Unity Catalog 이름 기반 접근 필수:** 클라우드 스토리지 경로가 아니라 반드시 Unity Catalog에 등록된 테이블 이름으로 접근해야 자동 메타데이터 생성이 트리거됩니다.

---

## 2. UniForm 필수 선행 조건 및 `IcebergCompatV2` vs `IcebergCompatV3`

* **Column Mapping 필수:** `'delta.columnMapping.mode' = 'name'` 또는 `'id'`.
* **호환성 프로토콜 택1:** `enableIcebergCompatV2`와 `enableIcebergCompatV3`는 **동시에 활성화할 수 없음**.
* **프로토콜 업그레이드 비가역성:** UniForm 활성화로 상향된 Delta Reader/Writer 프로토콜 버전은 되돌릴 수 없음.
* **메타데이터 정리:** 누적되는 구버전 Iceberg 메타데이터 파일은 `OPTIMIZE`가 아니라 보존 기간 경과 후 **`VACUUM` (또는 Predictive Optimization)** 실행 시 정리됨.

| 비교 항목 | `IcebergCompatV2` | `IcebergCompatV3` (DBR 18 LTS+ 권장) |
| :--- | :--- | :--- |
| **핵심 테이블 속성** | `'delta.enableIcebergCompatV2' = 'true'` | `'delta.enableIcebergCompatV3' = 'true'` |
| **Deletion Vectors (삭제 벡터)** | 미지원 (기존 테이블은 `REORG TABLE` 재작성 필요) | **지원** (Merge-on-Read 기반 빠른 DELETE/UPDATE/MERGE 유지) |
| **`VARIANT` 반정형 타입** | 미지원 | **지원** (스키마 드리프트 대응 반정형 컬럼 호환) |
| **Row Tracking / Row Lineage** | 미지원 | **지원** (행 수준 변경 추적 자동 포함) |
| **Lakeflow SDP 파이프라인 오브젝트** | 스트리밍 테이블·구체화된 뷰 미지원 | **스트리밍 테이블 및 구체화된 뷰 지원** |
| **적합한 외부 리더 환경** | Iceberg v2 스펙만 지원하는 범용 외부 엔진 | Iceberg v3 스펙을 지원하는 최신 외부 쿼리 엔진 |

### DDL 예시 1: `VARIANT` + Deletion Vectors + UniForm (`IcebergCompatV3`)
```sql
CREATE TABLE prod_cat.events.clickstream (
  event_id BIGINT,
  event_ts TIMESTAMP,
  raw_payload VARIANT
)
TBLPROPERTIES (
  'delta.columnMapping.mode' = 'id',
  'delta.enableDeletionVectors' = 'true',
  'delta.enableIcebergCompatV3' = 'true',
  'delta.universalFormat.enabledFormats' = 'iceberg'
);
```

### DDL 예시 2: 삭제 벡터가 켜진 기존 테이블을 `IcebergCompatV2` UniForm으로 전환
```sql
REORG TABLE prod_cat.sales.legacy_orders
APPLY (UPGRADE UNIFORM(ICEBERG_COMPAT_VERSION = 2));
```

---

## 3. Databricks의 3가지 Iceberg 운용 패턴 구분

1. **Delta 테이블 + UniForm (`universalFormat.enabledFormats = 'iceberg'`):** Databricks가 모든 쓰기를 담당하고 Delta 기능을 활용하면서, 외부 Iceberg 엔진에 **읽기 전용** 접근 제공.
2. **Unity Catalog Managed Iceberg 테이블 (`CREATE TABLE ... USING iceberg`):** 네이티브 Apache Iceberg 포맷(기본 v2, `'format-version' = 3` 지정 시 v3). Unity Catalog 내장 **Iceberg REST Catalog API**(`/api/2.1/unity-catalog/iceberg-rest`)를 통해 외부 Spark, Trino, Flink 엔진에서 **읽기와 쓰기(Read & Write)** 모두 수행 가능하며 Predictive Optimization 혜택도 받음.
3. **Foreign Iceberg 테이블 (Lakehouse Federation 기반):** AWS Glue, Hive Metastore, Snowflake 등 외부 카탈로그에 이미 구축된 Iceberg 테이블을 복제 없이 Databricks로 연결해 **읽기 전용** 조회.

```sql
-- 외부 엔진과의 양방향 읽기/쓰기가 필요한 네이티브 Managed Iceberg v3 테이블 생성 예시
CREATE TABLE prod_cat.sales.shared_iceberg_orders (
  order_id BIGINT,
  customer_id STRING,
  metadata_json VARIANT
)
USING iceberg
TBLPROPERTIES (
  'format-version' = 3
);
```

---

## 4. 시험 빈출 오답 함정 4가지 교정 요약

1. **접근 방향 혼동:** 외부 DB/카탈로그 → Databricks 읽기는 **Lakehouse Federation**, Databricks Delta → 외부 Iceberg 엔진 읽기는 **UniForm**.
2. **동기 이중 기록 & 외부 쓰기 오해:** UniForm은 Parquet 이중 기록을 하지 않으며, **비동기** 메타데이터 생성 및 외부 **읽기 전용**만 지원.
3. **`VACUUM`으로 삭제 벡터 제거 오해:** `VACUUM`은 현재 활성 파일의 Deletion Vectors를 제거하지 못함 → `IcebergCompatV2` 전환 시 `REORG TABLE ... APPLY (UPGRADE UNIFORM(...))`, GDPR 물리 삭제 시 `REORG TABLE ... APPLY (PURGE)` 선행 필수.
4. **구버전 Iceberg 메타데이터 정리 명령:** `OPTIMIZE`가 아니라 **`VACUUM`** (또는 Predictive Optimization)이 정리함.

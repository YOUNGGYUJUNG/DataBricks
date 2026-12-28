# [S04] Auto Loader 프로덕션 심화 및 Lakeflow Connect 관리형 DB CDC

## 1. Auto Loader (`cloudFiles`) 프로덕션 심화

### 파일 탐색 모드 (File Discovery Modes) 3종 비교

| 탐색 모드 | 핵심 옵션 및 조건 | 동작 방식 | 권장 시나리오 및 특징 |
| :--- | :--- | :--- | :--- |
| **Directory Listing** | 기본값 (사전순 경로 시 `cloudFiles.useIncrementalListing` 활용) | 마이크로배치마다 입력 경로를 스캔하여 신규 파일 식별 | 중소 규모 디렉터리, 추가 클라우드 인프라 설정 없이 빠른 구성 |
| **Managed File Events** | `cloudFiles.useManagedFileEvents = 'true'` (UC External Location 이벤트 활성화) | Unity Catalog 외부 위치 수준에서 파일 이벤트를 1회 구성해 여러 스트림이 공유 | 대규모 파일 유입 환경의 **최신 권장 방식**, 스트림별 개별 큐 생성 부담 감소 |
| **File Notification** | `cloudFiles.useNotifications = 'true'` | Auto Loader가 클라우드 알림·큐(SNS+SQS, Event Grid, Pub/Sub)를 구성해 이벤트 소비 | 대규모 비규칙 경로 수집에 유리하나 스트림별 클라우드 큐 권한 및 리소스 필요 |

> **주의:** `useManagedFileEvents = 'true'`와 `useNotifications = 'true'`는 함께 활성화하지 않도록 옵션을 구분해야 합니다.

### 스키마 진화 (`schemaEvolutionMode`) 4가지 모드 & 타입 불일치 규칙
* `cloudFiles.schemaLocation` 지정 필수.
* **`addNewColumns` (기본값):** 새 컬럼 감지 시 `UnknownFieldException`으로 중단함과 동시에 `schemaLocation` 스키마 갱신 → 다음 재시작 시 자동 반영 (**Lakeflow Jobs 자동 재시도** 또는 **Lakeflow SDP**와 함께 운영).
* **`rescue`:** 스트림 중단·타깃 스키마 변경 없이 신규 컬럼 데이터를 `_rescued_data`에 JSON으로 격리 보존 (엄격한 무중단 수집 SLA Bronze 계층).
* **`failOnNewColumns`:** 신규 컬럼 발견 시 즉시 실패, 스키마 자동 갱신 안 함 (엄격한 Data Contract 통제).
* **`none`:** 신규 컬럼 무시.
* **타입 불일치 & XML 수집:** 스키마 진화는 신규 컬럼 추가만 처리하며 기존 컬럼의 타입 변경은 자동 변경하지 않고 불일치 값을 `_rescued_data`에 기록합니다. 특정 컬럼 타입 고정은 `cloudFiles.schemaHints`, 네이티브 XML 수집(`cloudFiles.format = 'xml'`)은 반복 행 엘리먼트 지정인 **`rowTag`** 옵션이 필수입니다.

### 실전 PySpark 예제: 대규모 XML 주문 파일 수집
```python
df_orders = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "xml")
    .option("rowTag", "order")
    .option("cloudFiles.useManagedFileEvents", "true")
    .option("cloudFiles.schemaLocation", "/Volumes/prod_cat/bronze/checkpoints/orders_schema")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("cloudFiles.schemaHints", "order_id BIGINT, order_amount DECIMAL(12,2)")
    .load("s3://enterprise-landing-zone/orders_xml/")
)

(
    df_orders.writeStream
    .option("checkpointLocation", "/Volumes/prod_cat/bronze/checkpoints/orders_ckpt")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable("prod_cat.bronze.orders_raw")
)
```
> **모니터링 팁:** `_rescued_data IS NOT NULL` 레코드 건수를 추적하도록 **Lakehouse Alerts**나 Quarantine 파이프라인을 연결하면 스키마 드리프트 및 타입 오염을 조기에 탐지할 수 있습니다.

---

## 2. Lakeflow Connect 관리형 OLTP DB CDC

외부 OLTP DB(**SQL Server, MySQL, PostgreSQL**) 변경분을 Debezium/Kafka 직접 운영 없이 관리형으로 수집하는 표준 아키텍처입니다.

### 3단계 아키텍처와 실행 주기 특성
1. **Unity Catalog Connection:** 소스 DB 접속 정보 및 인증 자격 증명 중앙 관리.
2. **Ingestion Gateway (수집 게이트웨이):** 초기 스냅샷 + 트랜잭션 로그(SQL Server CDC/Change Tracking, PostgreSQL WAL/Logical Replication, MySQL Binlog)를 추출해 Unity Catalog **Staging Volume**에 저장. 원천 DB 로그 보존 주기 만료 전 누락 없이 수집하기 위해 일반적으로 **상시 실행(Continuous)** 구동.
3. **Ingestion Pipeline (수집 파이프라인):** Staging Volume의 변경 데이터를 읽어 목적지 **Streaming Table**에 증분 반영. 비즈니스 최신성 SLA에 맞춰 **주기적 스케줄(Schedule)** 실행으로 컴퓨팅 비용 통제.

### 필수 권한, SCD Type 2 및 운영 함정
* **필수 환경 및 UC 권한:** Unity Catalog + **Serverless 컴퓨팅** 활성화 필수. 파이프라인 구성 주체에게 `CREATE CONNECTION`/`USE CONNECTION`, 스테이징·목적지 스키마의 `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE`, 스테이징 볼륨 생성을 위한 **`CREATE VOLUME`** 권한 필요(신규 스키마 생성 시 `CREATE SCHEMA`).
* **SCD Type 1 & Type 2 (History Tracking):** 기본은 SCD Type 1(최신 상태 유지), 테이블별 **History tracking** 활성화 시 변경·삭제 이력을 **SCD Type 2**로 보존.
* **주의 (`Auto full refresh` + History tracking 상호작용):** 원천 DB 로그 정리 이벤트나 일부 스키마 변경을 자동 복구하기 위해 `Auto full refresh`를 켤 수 있으나, **History tracking(SCD Type 2)이 켜진 테이블에서 Full refresh가 실행되면 기존에 누적된 변경 이력이 삭제**되므로 감사·규제용 이력 보존 테이블에서는 반드시 유의해야 합니다.

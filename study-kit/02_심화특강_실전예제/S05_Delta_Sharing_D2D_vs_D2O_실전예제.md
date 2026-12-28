# [S05] Delta Sharing 프로토콜: D2D vs D2O 심화 및 실전 예제

## 1. D2D vs D2O 프로토콜 비교

Delta Sharing(2026년 UI/문서에서는 **OpenSharing** 병기)은 제공자(Provider)가 `Share`에 자산을 담고 `Recipient`에게 권한을 부여하면, 수신자가 단기 서명 URL(Pre-signed URL)을 통해 원본 스토리지 파일을 **읽기 전용(Read-only)**으로 직접 조회하는 무복제 실시간 공유 프로토콜입니다.

| 비교 항목 | Databricks-to-Databricks (D2D) | Databricks-to-Open (D2O / Open Sharing) |
| :--- | :--- | :--- |
| **수신자 환경** | Unity Catalog가 활성화된 Databricks 워크스페이스(타 계정·타 클라우드·타 리전 포함) | Pandas, Apache Spark, Power BI, Tableau 등 비-Databricks 외부 클라이언트 |
| **핵심 인증 방식** | 수신자 메타스토어의 고유 **Sharing Identifier** 교환 기반 자동 인증 (`DATABRICKS` 타입) | **Activation Link**를 통한 자격 증명 파일(`config.share`) 다운로드 및 **Bearer Token** 또는 OIDC 인증 (`TOKEN` 타입) |
| **공유 가능 자산 범위** | 테이블, 파티션, **뷰(Views), 구체화된 뷰, 메트릭 뷰, 볼륨(Volumes), 노트북, AI 모델**, CDF/History 등 폭넓게 지원 | 주로 관리형 및 외부 **Delta 테이블**(파티션 필터 및 History/CDF 포함) 중심으로 제한적 지원 |
| **자격 증명 및 보안 운영** | 플랫폼 간 메타스토어 신뢰를 통해 토큰 수동 배포나 만료 파일 재발급 부담이 적음 | 토큰 유출 방지를 위한 **만료 기한 설정 및 주기적인 토큰 로테이션(Rotation)** 관리 필요 |

---

## 2. 실전 시나리오 핵심 판별 포인트

* **Sharing Identifier 확인:** 수신자가 자신의 워크스페이스에서 `SELECT current_metastore()`로 `cloud:region:metastore_uuid` 형식의 식별자를 조회해 제공자에게 전달.
* **이력 공유 (`WITH HISTORY`) & CDF:** 수신자가 공유 테이블에 Time Travel, Spark Structured Streaming 증분 읽기, `table_changes()` 기반 CDF 조회를 하려면 제공자 테이블에 CDF 활성화 + `ADD TABLE ... WITH HISTORY` 지정 필수.
* **동일 기업 멀티 리전 연결:** Unity Catalog 메타스토어는 리전 단위 격리이므로, 동일 기업 내 타 클라우드·타 리전 메타스토어 간 무복제 조회 시 D2D가 표준 패턴.
* **Egress 비용 & 멀티 테넌트 필터링:** 크로스 리전/클라우드 조회 시 Egress 비용 고려 필요. 수신자 속성(`PROPERTIES`)과 파티션 조건을 결합해 단일 Share로 파트너별 파티션 격리 노출 가능.

---

## 3. 실전 SQL 및 Python 구성 예제

### 예제 1: D2D 공유 구성 (제공자 측 SQL)
```sql
-- 1. Share 생성 및 테이블(이력 포함)·AI 모델 추가
CREATE SHARE IF NOT EXISTS partner_analytics_share;

ALTER SHARE partner_analytics_share
ADD TABLE prod_retail.gold.orders_fact WITH HISTORY;

ALTER SHARE partner_analytics_share
ADD MODEL prod_retail.ml.churn_predictor;

-- 2. D2D 수신자 등록 (Sharing Identifier 사용) 및 권한 부여
CREATE RECIPIENT IF NOT EXISTS partner_uc_org
USING ID 'aws:ap-northeast-2:b812f9a0-3412-4c9e-9a11-7d8e9f0a1b2c';

GRANT SELECT ON SHARE partner_analytics_share TO RECIPIENT partner_uc_org;
```

### 예제 2: D2D 수신자 측 카탈로그 마운트 및 CDF 조회
```sql
CREATE CATALOG IF NOT EXISTS shared_retail_cat
USING SHARE provider_name.partner_analytics_share;

SELECT * FROM table_changes('shared_retail_cat.gold.orders_fact', 1);
```

### 예제 3: D2O 공유 구성 및 토큰 로테이션 (제공자 측 SQL)
```sql
CREATE RECIPIENT IF NOT EXISTS distributor_open_client
COMMENT '외부 유통사 Power BI 및 Pandas 클라이언트';

GRANT SELECT ON SHARE external_bi_share TO RECIPIENT distributor_open_client;

-- 보안 감사 또는 주기적 갱신 시 기존 토큰에 유예 기간을 두고 새 토큰 발급
ALTER RECIPIENT distributor_open_client ROTATE TOKEN EXPIRE IN INTERVAL 7 DAYS;
```

### 예제 4: D2O 외부 Python Pandas 클라이언트 조회
```python
import delta_sharing

profile_path = "/secure/credentials/config.share"
table_url = f"{profile_path}#external_bi_share.gold.daily_region_sales"

sales_df = delta_sharing.load_as_pandas(table_url)
```

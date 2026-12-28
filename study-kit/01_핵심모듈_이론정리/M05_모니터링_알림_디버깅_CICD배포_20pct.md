# [M05] 모니터링·알림·디버깅·CI/CD 배포 (비중 20%: 모니터링 10% + 디버깅/배포 10%)

## 1. System Tables (시스템 테이블) 핵심 스키마

Unity Catalog의 `system` 카탈로그에서 계정 전체의 운영 데이터를 SQL로 직접 모니터링합니다.
* **`system.billing.usage` & `system.billing.list_prices`:** DBU 소비량, 워크스페이스/클러스터/Job/파이프라인/태그별 비용 추적 및 정가 조인을 통한 비용 산출.
* **`system.access.audit`:** 누가, 언제, 어떤 테이블/클러스터/시크릿에 어떤 작업(`action_name`)을 수행했는지 보안·감사 로그 조회.
* **`system.access.table_lineage` & `column_lineage`:** 테이블 및 컬럼 단위의 업스트림/다운스트림 데이터 계보 분석 및 영향도(Impact) 파악.
* **`system.compute.clusters` / `node_timeline`:** 클러스터 설정 변경 이력, CPU/메모리 사용률 추이(과할당 클러스터 탐지).
* **`system.lakeflow.jobs` / `job_run_timeline`:** Job 실행 시간, 실패율, 병목 태스크 추적.

---

## 2. Pipeline Event Logs & Alerts & API 모니터링

* **Lakeflow SDP Event Log:**
  * `SELECT * FROM event_log(TABLE(catalog.schema.my_table))` 또는 `event_log('<pipeline-id>')`.
  * 확인 항목: `flow_progress` (처리 행 수, Expectations 통과/실패/드롭 지표), `cluster_resources` (오토스케일링/슬롯 활용), `maintenance` (자동 최적화 이력), `user_action`.
* **Lakehouse Alerts (SQL Alerts):**
  * 특정 쿼리 결과(예: 일일 DBU 임계치 초과, Quarantine 테이블 건수 > 0, 데이터 최신성 지연)가 조건을 만족하면 Email, Slack, PagerDuty, Webhook으로 자동 알림 발송.
* **프로그래매틱 모니터링:**
  * Databricks **REST API**, **CLI**, **Python SDK (`databricks-sdk`)**를 사용해 외부 오케스트레이터나 관측성 시스템(Datadog, Prometheus 등)에서 Job 실행 상태(`runs/get`), 클러스터 헬스, 파이프라인 상태 수집.

---

## 3. Spark UI 병목 진단 4대 핵심 패턴 (시험 초고빈출)

| 증상 (Spark UI 지표) | 핵심 원인 | 해결 처방 |
| :--- | :--- | :--- |
| **Spill (Memory / Disk)** 급증 | 익스큐터 메모리 부족으로 중간 데이터가 디스크로 유출 | 파티션 수 조정(파티션당 크기 축소), 메모리 집약 워커 타입 선택, 불필요한 `cache()` 제거, AQE 활성화 |
| **Task Skew (데이터 편향)** | Stage 내 대다수 Task는 2초 만에 끝나는데 1~2개 Task만 수십 분 소요 (`Max >> Median`) | AQE Skew Join 최적화 활성화(`spark.sql.adaptive.skewJoin.enabled`), 조인 전 `NULL` 키 분리, Salting 기법 적용 |
| **Shuffle Read / Write 과다** | 넓은 변환(`groupBy`, `join`, `repartition`)으로 네트워크 전송량 폭증 | 소형 테이블 Broadcast Join 활용, 조인 전 조기 필터링(`filter`) 및 컬럼 프루닝(`select`), 불필요한 `repartition` 제거 (`coalesce` 활용) |
| **Small File Problem (다수의 초소형 태스크)** | 수만 개의 작은 파일로 인해 Task 스케줄링 및 메타데이터 I/O 오버헤드 폭증 | `OPTIMIZE` / Liquid Clustering / Predictive Optimization 적용, 스트리밍 쓰기 시 Auto Optimize(`optimizeWrite`, `autoCompact`) 활성화 |

---

## 4. Lakeflow Jobs 오케스트레이션 & 장애 복구

* **고급 제어 흐름:**
  * **If/else condition task:** 이전 태스크 결과나 파라미터 조건에 따라 분기 실행.
  * **For each task:** 파라미터 리스트(예: 테이블 목록, 지역 코드)를 순회하며 하위 태스크를 병렬/순차 실행.
  * **Task Values (`dbutils.jobs.taskValues.set` / `get`):** 태스크 간 동적 메타데이터(처리 건수, 날짜, 분기 플래그) 전달.
* **Job Repair & Rerun (작업 복구 및 재실행):**
  * 멀티 태스크 DAG에서 중간 태스크가 실패했을 때, 전체 Job을 처음부터 다시 돌리지 않고 **실패한 태스크와 그에 의존하는 다운스트림 태스크만 선택적으로 재실행** → 시간 및 컴퓨팅 비용 대폭 절감.

---

## 5. Declarative Automation Bundles (DABs, 구 Asset Bundles) & CI/CD

* **핵심 개념:** Infrastructure-as-Code(IaC) 방식으로 Lakeflow Jobs, SDP 파이프라인, 노트북, Python 코드, 권한을 `databricks.yml`에 선언적으로 정의하고 Git으로 버전 관리합니다.
* **멀티 환경 타깃 (`targets`):**
  * **`dev` (`mode: development`):** 리소스 이름에 `[dev username]` 접두사 자동 부여, 스케줄/트리거 자동 일시정지(Pause)로 의도치 않은 실행 방지.
  * **`prod` (`mode: production`):** 엄격한 검증, **Service Principal (`run_as`)** 실행 강제, 스케줄 활성화, 고정된 프로덕션 카탈로그/스키마 변수 바인딩.
* **핵심 CLI 워크플로:**
  1. `databricks bundle validate -t prod` (문법·스키마·변수 사전 검증)
  2. `databricks bundle deploy -t prod` (워크스페이스에 리소스 배포)
  3. `databricks bundle run <job_key> -t prod` (특정 Job/파이프라인 실행)
* **Git Folders (구 Repos):** 개발 환경에서 Git 브랜치 연동, 코드 리뷰, PR 기반 CI/CD(GitHub Actions/Azure DevOps) 트리거와 결합.

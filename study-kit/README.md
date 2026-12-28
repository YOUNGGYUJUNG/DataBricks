# Databricks Certified Data Engineer Professional (2026 개편) 통합 학습 자료집

> **기준 시험:** Databricks Certified Data Engineer Professional (2026년 10월 9일 개편 9개 영역 기준)  
> **정리 목적:** 본 자료는 실제 학습 및 합격 과정에서 정리된 핵심 이론, 2026 개편 신규 기능 심화, 한국어 번역 용어 대조표, 빈출 함정 패턴, 실전 연습 문항을 다른 응시자도 체계적으로 참고할 수 있도록 재구성한 통합 학습 키트입니다.

---

## 1. 시험 한눈에 보기 (2026.10.09 개편 기준)

| 항목 | 내용 |
| :--- | :--- |
| **시험명** | Databricks Certified Data Engineer Professional |
| **문항 구성** | 총 70문항 출제 = **채점 문항(Scored) 60개** + **비채점 예비 문항(Unscored) 최대 10개** |
| **제한 시간** | 120분 (한국어 응시 가능, 70문항 기준 문항당 평균 약 1분 40초 페이스 권장) |
| **응시료** | USD 200 |
| **실습 환경** | **Databricks Free Edition** (기존 Community Edition은 2026년 1월 1일 종료) |
| **합격 기준** | 고정 점수 비공개 (문항 난이도 기반 통계적 Cut Score 산정, 대략 70% 전후 수준) |

---

## 2. 패키지 폴더 및 파일 구성

```text
Databricks_DE_Professional_2026_Study_Kit/
├── README.md                                                     # 전체 학습 안내 및 활용법
├── 00_전략_로드맵/
│   ├── M00_시험전략_2026개편델타_4주로드맵.md                    # 시험 개요, 영역별 비중, 4주 로드맵
│   └── 01_합격자_실전조언_덤프분석_점수환산가이드.md             # 합격 전략, 덤프 경향, 성적표 환산 분석
├── 01_핵심모듈_이론정리/
│   ├── M01_프로덕션_코드개발_Lakeflow_SDP_Streaming_23pct.md     # [영역 1] 코드 개발 (23%)
│   ├── M02_고급_데이터수집_CDC_공유_연동_12pct.md                # [영역 3] 데이터 수집 및 확보 (12%)
│   ├── M03_고급_데이터조작_모델링_17pct.md                       # [영역 4, 9] 데이터 조작 (12%) + 모델링 (5%)
│   ├── M04_비용_및_성능최적화_15pct.md                           # [영역 2] 비용 및 성능 최적화 (15%)
│   ├── M05_모니터링_알림_디버깅_CICD배포_20pct.md                # [영역 5, 6] 모니터링 (10%) + 디버깅·배포 (10%)
│   └── M06_보안_컴플라이언스_데이터거버넌스_13pct.md             # [영역 7, 8] 보안 (8%) + 거버넌스 (5%)
├── 02_심화특강_실전예제/
│   ├── S01_메달리온아키텍처_및_기본SQL_PySpark_설계원칙.md       # 메달리온 계층 매핑 & Catalyst/Photon 최적화 기초
│   ├── S02_모듈형프로젝트_및_의존성관리_심화.md                  # 스코프 격리, .whl 패키징, 오버라이드 규칙
│   ├── S03_Apache_Iceberg_UniForm_v2_v3_상호운용성_심화.md       # UniForm, IcebergCompatV2/V3, Managed Iceberg
│   ├── S04_AutoLoader_프로덕션심화_및_Lakeflow_Connect_CDC.md    # 파일 탐색 모드, 스키마 진화, XML, 관리형 DB CDC
│   ├── S05_Delta_Sharing_D2D_vs_D2O_실전예제.md                  # D2D/D2O 비교, SQL/Python 실전 구성 예제
│   └── S06_Clean_Rooms_및_Lakehouse_Federation_심화.md           # 무노출 협업, Foreign Catalog, Predicate Pushdown
└── 03_부록_실전대비_문제집/
    ├── A01_한국어시험_번역_리브랜딩_용어대조사전.md              # 2026 리브랜딩 명칭 & 한국어 번역 치환 사전
    ├── A02_시나리오_오답노트_3대빈출함정패턴집.md                # 14대 빈출 함정 패턴 & 개인 오답노트 템플릿
    └── A03_실전연습문제_및_대표덤프함정해설.md                   # 대표 기출·덤프 함정 11문항 + 32개 토픽 체크리스트
```

---

## 3. 추천 학습 순서

1. **1단계 (전략 파악):** `00_전략_로드맵/` 문서 2종을 먼저 읽어 2026년 개편 영역 비중과 채점 구조, 최신 출제 경향을 파악합니다.
2. **2단계 (핵심 이론 1회독):** `01_핵심모듈_이론정리/`의 `M01`~`M06`을 순서대로 정독합니다. (비중이 큰 **M01(23%) → M05(20%) → M03(17%) → M04(15%)** 우선 집중)
3. **3단계 (신규/고난도 심화 보강):** 2026년 비중이 대폭 커진 데이터 수집·공유·상호운용성 및 프로덕션 코드 설계는 `02_심화특강_실전예제/`(`S01`~`S06`)의 SQL/PySpark 코드와 비교표로 완전히 체화합니다.
4. **4단계 (실전 마무리):** `03_부록_실전대비_문제집/`의 번역 사전(`A01`), 함정 패턴집(`A02`), 실전 문제 및 32개 토픽 체크리스트(`A03`)로 최종 점검합니다.

---

## 4. 초고빈출 5대 데이터 연동·공유 아키텍처 빠른 판별표

| 시험 지문의 핵심 제약 조건 | 정답 아키텍처 |
| :--- | :--- |
| Databricks의 Delta 테이블을 **외부 Iceberg 엔진(Trino, Snowflake, Athena)**이 복제 없이 **읽기 전용** 조회 | **Delta Lake UniForm** |
| 외부 엔진(Flink, Trino 등)이 Unity Catalog 테이블에 **읽기와 쓰기(Read & Write)** 모두 수행 | **Unity Catalog Managed Iceberg** (`USING iceberg`) |
| **외부 RDBMS(PostgreSQL, MySQL 등)나 외부 카탈로그**를 복제 없이 Databricks에서 즉시 조회 | **Lakehouse Federation** (Foreign Catalog) |
| 외부 OLTP DB 변경분(WAL/Binlog)을 커스텀 Kafka 없이 지속 수집해 **SCD Type 1/2 및 대용량 BI 집계** 수행 | **Lakeflow Connect** (관리형 DB CDC) |
| 라이브 테이블·뷰·볼륨·AI 모델을 타 워크스페이스(D2D) 또는 Power BI·Pandas(D2O)와 실시간 공유 | **Delta Sharing** (D2D / D2O) |
| 파트너 간 **민감 원본 데이터를 상호 비공개(Zero Data Exposure)**로 유지하며 공동 조인·ML 협업 | **Databricks Clean Rooms** |

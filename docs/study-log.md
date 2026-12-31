# 날짜별 학습 기록

[현재 진도와 설치 안내](../README.md)

## 2026-12-31 · 시험 대비 일정 재조정

기존 일정이 밀리지 않는다는 가정으로 회차 및 날짜를 유지한다. 현재 실제 진도는 4일차 진행 중이며, 5일차 완료로 처리하지 않는다. 1/8은 보유 연습문제 자료 2회분 풀이 및 오답 정리 전용일로 확보하고 신규 이론이나 실습을 배정하지 않는다.

| 날짜 | 회차 | 계획 | 목표 순수 학습 시간 |
|---|---:|---|---:|
| 12/31 | 5 | M02/S04: Auto Loader, 스키마 진화, Lakeflow Connect DB CDC | 2시간 30분 |
| 1/1 | 6 | S03: Iceberg, UniForm, 외부 엔진 읽기/쓰기 | 1시간 30분 |
| 1/2 | 7 | S05/S06: Delta Sharing, Clean Rooms, Lakehouse Federation | 1시간 30분 |
| 1/3 | 8 | M06: Unity Catalog, ABAC, Governed Tags, PII, 물리 삭제 | 1시간 30분 |
| 1/4 | 9 | M04: Liquid Clustering, Predictive Optimization, CDF, 캐싱, Query Profile | 2시간 30분 |
| 1/5 | 10 | M05/S02: System Tables, Spark UI, Lakeflow Jobs, DABs, CI/CD, 의존성 관리 | 2시간 30분 |
| 1/6 | 11 | 신규 학습 없이 모의고사 1회 및 오답 분석 | 2시간 30분 |
| 1/7 | 12 | A01/A02/A03: 취약 영역, 한국어 용어, 32개 토픽 및 오답 최종 점검 | 2시간 30분 |
| 1/8 | 13 | 보유 연습문제 자료 2회분 풀이 및 오답 정리 전용일 | 하루 확보 (소요 시간 미정) |
| 1/9 | — | Professional 시험 응시 | — |

12/31~1/7 계획 합계 17시간(1/8 및 이전 회차 미완료분 제외). 학습은 Study Kit 기준으로 개념·문법·예제·시험 시나리오 중심, 대표 실습만 진행한다. 실제 순수 학습시간 및 진행률은 별도 기록한다. 아래 12/28 확정 일정은 변경 전 이력이며 본 일정이 우선한다.

## 2026-12-30~31 · 4일차 Structured Streaming (진행 중)

Study Kit M01 기준. 당일 목표 순수 학습 150분, 계획 분량 기준 약 13% 진행. 실제 순수 학습시간은 미확인. 12/30 시작 후 12/31 이어서 학습했다.

| 학습 항목 | 상태 |
|---|---|
| Batch vs Streaming | 완료: 일괄/증분 처리, read/readStream, write/writeStream 차이 |
| Micro-batch | 완료: 신규 데이터를 작은 배치로 처리 |
| Trigger | 완료: 기본값, processingTime, availableNow, once의 실행 및 종료 방식 비교 |
| 쿼리 제어 | 완료: start(), stop(), awaitTermination()의 차이; processingTime/기본 Trigger는 신규 데이터가 없더라도 대기하며 자동 종료하지 않음 |
| 증분 처리 | 개념 학습: Checkpoint의 처리 위치 기록, availableNow의 가용 데이터 처리 후 자동 종료 |
| 확인 문제 | 2/2 정답: 1번 B(Structured Streaming + Checkpoint), 2번 C(availableNow) |
| Checkpoint / Output Mode | 다음 학습 예정 |
| Stateful / Watermark / foreachBatch / UDF / Lakeflow SDP / AUTO CDC / 의존성 / 테스트 | 미진행 |

현재까지 설명 및 코드 예제 중심이며 스트리밍 쿼리 실행 실습은 미실시. 증분 처리의 장애 복구와 중복 방지는 다음 Checkpoint/foreachBatch 학습에서 구체화한다. 이후 계획은 상단 12/31 일정 재조정 기록을 참고한다.

## 2026-12-29 화요일 · 2일차 복습 및 3일차 Delta Lake 심화 완료

**3일차 계획 학습 완료 · 최종 평가 8/8 (100%)**. 학습용 문제이며 실제 시험 점수로 해석하지 않는다. 순수 학습 시간은 확인되지 않았다.

### 2일차 복습 및 심화 평가

- 복습 평가 5/7: Lazy Evaluation(캐시 미적용 시 반복 Action) 및 Broadcast 대상(작은 테이블) 오답.
- 심화 평가 3/5: AQE, Salting, Cache/Unpersist 정답; MERGE와 최근 N건 Window Frame(ROWS vs RANGE) 오답.
- Window Frame: 회원별 날짜 내림차순 누적 금액 44,300/20,200/13,500/12,400원 확인. RANGE의 동일 정렬 값 그룹과 ROWS의 행 위치 차이 학습 및 예제 문제 정답. Join 힌트 비교 코드는 작성했으나 별도 실행 결과 미확인.

### 3일차 실행 검증

| 항목 | 결과 |
|---|---|
| MERGE / 멱등성 | 최초 4건/44,800원; 동일 MERGE 3회 반복 건수와 합계 유지 |
| 중복 매칭 | DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE 확인. 최신 updated_at 행 선택 및 임시 뷰 등록 후 5건/59,900원 |
| SCD Type 1 | 회원 1번 서울→부산 수정, 회원 4번 추가, 총 4건 |
| SCD Type 2 | 총 5건/현재 4건/과거 1건. 3월 1일 3명(김민수 서울), 6월 1일과 7월 1일 각 4명(부산) |
| Time Travel | 버전 8(3건), 9(3건·현재 2건), 11(5건) 확인 |
| RESTORE / VACUUM | 버전 8로 복원 시 버전 12 RESTORE 확인; 버전 11로 재복원해 5건 유지. VACUUM 168시간 DRY RUN 결과 0건(물리 삭제 미실행) |
| CDF | INSERT 2, UPDATE_PREIMAGE 1, UPDATE_POSTIMAGE 1, DELETE 1; SQL/PySpark 조회 일치. 최근 변경 2건(1001 update_postimage, 1002 delete) 확인 |
| VARIANT | 서로 다른 JSON 구조 2건 조회, 누락 필드 NULL 확인 |

### 이론 및 오답

- SCD Type 3은 제한된 이전 값 저장, 전체 이력은 Type 2. 중간 문제 오답 후 최종 평가에서 원자성 관련 정답. SCD2 두 작업 방식은 원자적이지 않으며 단일 MERGE Staged Updates는 원리만 학습.
- Expectations 기본 동작 / DROP ROW / FAIL UPDATE 및 Quarantine 구분; NULL 안전 비교 `<=>`, `CAST(NULL AS DATE)`, TBLPROPERTIES, 변경 이벤트 필터링·최신 행 선정 학습.
- ai_query 및 Metric Views는 이론과 대표 예제만 학습. 실제 모델 호출, 파이프라인 배포, Metric View 실행 및 CDF→Silver MERGE 실습은 미실시.
- 최종 평가: C, D, A, B, C, B, D, B (8/8). 2일차 심화의 MERGE 오답은 교정했으며 최근 N건은 ROWS, 값 범위는 RANGE로 계속 복습한다.

### 재실행 주의 및 다음 진도

- 3일차 코드의 실습용 테이블 초기화/RESTORE는 상태를 변경한다. 고정 버전 번호는 다른 환경에서 실제 이력을 조회해 조정한다. CDF 초기화 반복 시 새로운 버전이 생성되므로 읽기 범위도 확인한다.
- 12/30 4일차 M01: Structured Streaming, Micro-batch, Checkpoint, Output Mode, Watermark, Stateful/Stateless, foreachBatch, UDF, AUTO CDC 및 테스트. 기존 하루 150분 기준으로 진행한다.

## 2026-12-28 · 2일차 추가 심화 복습 (진행 중)

Study Kit S01, M03, M04, M05, A02를 기반으로 진행했다. 기초 실습과 별도로 심화 학습을 기록한다.

| 항목 | 상태 |
|---|---|
| Lazy Evaluation 및 Narrow/Wide Transformation | 이론 설명 완료 |
| Broadcast Hash Join vs Sort-Merge Join | 개념, 선택 기준과 `explain()` 예제 설명 완료; 비교 실행 결과 미확인 |
| AQE | 런타임 Join 전략 변경, Shuffle 파티션 병합, Skew Join 분할 설명 완료 |
| Data Skew 및 Spark UI 병목 | 특정 키 집중, Task 지연·Spill·Shuffle 구분 및 Broadcast/AQE/Salting 설명 완료 |
| AQE 시나리오 문제 | 출제 완료, 사용자 답안 대기 |
| Window Frame (ROWS vs RANGE) | 다음 학습 예정 |
| Professional 시나리오 평가 | 미실시 |

학습 방식: 하루 순수 학습 150분(이론 50, 대표 실습 40, 문제 40, 오답 15, 기록 5분). 교재 중심으로 개념별 설명, 함수 문법·코드 예제·예상 결과 후 응용 과제를 진행하며 미실행 실습은 완료 처리하지 않는다. 추가 복습 시간은 아직 확인되지 않았다.

다음 세션: AQE 시나리오 문제 확인 후 Window Frame 비교 및 심화 평가, 이후 3일차로 진행한다.

## 2026-12-28 월요일 · 2일차 DataFrame 및 Silver 정제 완료

**실습 8개 영역 완료 · 이론 평가 5/7 (71.4%)**. 사용자 실행 결과를 기준으로 검증했다. 1일차 주문 Delta 생성 완료를 사용자에게 확인했으며, Bronze 주문 8건 및 회원 5건 조회에도 성공했다.

**학습 시간(추정): 약 4시간 14분.** Git 동기화 및 자료 검토부터 포함해 10:25~17:14(6시간 49분)를 기준으로, 사용자가 지정한 휴식 11:35~12:40(1시간 5분)과 추가 휴식 약 1시간 30분을 제외했다. 2일차 코딩 실습 시작 부근인 10:47부터 계산하면 약 3시간 52분이다.

| 실습 | 확인한 결과 |
|---|---|
| DataFrame 조회·기본 변환 | 주문 8건, 10,000원 이상 5건, 10% 할인 금액·결제 금액 검증 |
| 데이터 타입·NULL | Date, Decimal(12,2), 연·월·일 추출, isNotNull/fillna/coalesce 검증 |
| 배열 처리 | explode 및 Struct 내부 필드 추출, 주문 8건 → 상품 행 12건 |
| 집계 | 5개 상품별 수량·주문 건수와 내림차순 정렬 확인 |
| Join | Inner Join 8건, Left Anti Join 미주문 회원 1명, Left Join 회원별 합계 5건 |
| Broadcast Join | 초기 Physical Plan의 PhotonBroadcastHashJoin, BuildRight, EXECUTOR_BROADCAST 및 AQE 확인 (최종 실행 계획 아님) |
| Window·중복 제거 | 최신 주문 4건, LAG, 회원별 구매액·비중, 중복 이력 6건 → 최신 3건 |
| Silver Delta | workspace.silver.orders_clean 생성 및 저장 데이터 검증: 8건, 총 90,400원, 할인 9,040원, 최종 81,360원 |

### 이론 평가 오답

- 1번: C → B. Transformation은 실행 계획을 구성하는 지연 평가 방식이며, Driver에서만 처리되는 것이 아니다. Action을 호출하면 필요한 데이터 연산이 실행된다.
- 7번: C → D. `error`는 기존 테이블 존재 시 실패하고 `ignore`는 쓰기를 생략한다. 재실행 시 `append` 중복 적재 및 `overwrite` 덮어쓰기에 유의한다.
- 추가 복습: Window의 기본 누적 집계 범위와 전체 파티션 합계 차이, 별칭 적용 후 컬럼 참조, 조건식 괄호 및 Column과 문자열 인자의 구분.

### 다음 학습

3일차 Delta Lake 심화: MERGE, SCD Type 1/2, Time Travel, Change Data Feed. 시험 예정일 2027-01-09. 실습 전 두 오답 복습.

### 교재 기준 확정

사용자가 지정한 [Databricks_DE_Professional_2026_Study_Kit](../study-kit/README.md)(18개 Markdown 파일)을 주교재로 확정했다. 원본 자료는 `study-kit/`에 복사했고 18개 파일 모두 원본과 SHA-256 해시가 일치함을 확인했다. M00~M06, S01~S06 및 A01~A03의 목차와 32개 토픽 체크리스트를 기준으로 남은 일정을 조정한다. 2일차 평가 5/7은 기초 실습 확인 점수이며 Professional 실전 예상 성적으로 해석하지 않는다. 이후에는 교재의 심화 이론, 운영 시나리오 및 함정 패턴을 우선 평가한다.

### 시험일까지 압축 일정 (예정)

평일 순수 학습 2시간 30분, 1월 1일 및 주말 각 1시간 30분. 시험 전 남은 학습 시간은 24시간 30분이며, 대표 실습 위주로 진행하고 이론과 문제 풀이를 우선한다.

| 날짜 | 교재 및 주요 범위 | 시간 |
|---|---|---|
| 12/29 | M03: MERGE, SCD, VARIANT, Expectations/Quarantine, ai_query, Metric Views, Delta 변경 이력 | 2시간 30분 |
| 12/30 | M01: Streaming, Watermark, Checkpoint, foreachBatch, UDF, AUTO CDC, 테스트 | 2시간 30분 |
| 12/31 | M02/S04: Auto Loader, 스키마 진화, Lakeflow Connect DB CDC | 2시간 30분 |
| 1/1 | S03: Iceberg, UniForm, 외부 엔진 읽기/쓰기 구분 | 1시간 30분 |
| 1/2 | S05/S06: Delta Sharing, Clean Rooms, Lakehouse Federation | 1시간 30분 |
| 1/3 | M06: Unity Catalog, ABAC, Governed Tags, PII, 물리 삭제 | 1시간 30분 |
| 1/4 | M04: Liquid Clustering, Predictive Optimization, CDF, 캐싱 및 Query Profile | 2시간 30분 |
| 1/5 | M05/S02: System Tables, Spark UI, Lakeflow Jobs, DABs, CI/CD, 의존성 관리 | 2시간 30분 |
| 1/6 | 모의고사 1회 120분 및 오답 분류 30분 | 2시간 30분 |
| 1/7 | A01/A02/A03: 취약 영역, 한국어 용어, 32개 토픽 점검 및 오답 | 2시간 30분 |
| 1/8 | 모의고사 2회 120분 및 최종 복습 30분 | 2시간 30분 |
| 1/9 | Professional 시험 응시 | — |

## 2026-12-21 월요일 · 1일차 과제 7~14

**이론 평가 5/5** · ACID, Parquet 읽기 최적화, Delta 버전별 파일 상태, 스키마 변경, 외부 테이블을 평가했다. 필터 조건을 리더에 전달하는 과정과 통계로 행 그룹을 건너뛰는 과정을 구분했다.

| 과제 | 확인한 결과 |
|---|---|
| 7~8 | workspace의 bronze, silver, gold 스키마와 bronze.raw_files 관리형 볼륨 확인 |
| 9~11 | 합성 회원·상품 각 5건, 주문·결제 각 8건 준비. 잘못 복사한 세 파일을 수정하고 원격 파일 4개를 로컬 원본과 대조 |
| 12~13 | 회원 5건, 주문 8건, 결제 8행 조회. 주문 items는 구조체 배열이고 order_date는 문자열 |
| 14 | workspace.bronze.members 생성 후 SQL 조회 완료. MANAGED, DELTA 및 원본 5건 일치 확인 |

### 재실행 시 주의할 점

- 파일명만 맞아도 내용이 다를 수 있다. 업로드할 때 원본과 대상 양쪽에 같은 파일명을 사용한다.
- 실습 환경의 Spark Connect에서 기존 테이블을 오류 처리하는 모드는 `error`다. 최종 코드의 `ignore`는 이미 테이블이 있으면 쓰기를 생략하므로 원본을 변경해도 기존 데이터는 갱신되지 않는다.

다음은 주문 Delta 테이블 생성과 상세 정보·8건 검증이다. 과제 6의 NULL 및 금액 불일치 통합 검사는 품질 실습에서 복습한다.

## 2026-12-19 토요일 · 인계 정리

두 번째 PC에서 이어갈 수 있도록 코드와 학습 기록을 정리했다. 새 실습 완료분은 없다.

당시 다음 과제로 지정한 스키마 생성은 12월 21일에 완료했다.

## 2026-12-16 수요일 · 1일차 과제 1~5 완료

| 과제 | 직접 확인한 결과 |
|---|---|
| 1~2 | samples에서 스키마 9개, bakehouse에서 테이블 6개 조회 |
| 3 | sales_transactions의 10개 열 확인. BIGINT 7개, TIMESTAMP 1개, STRING 2개 |
| 4 | 5건의 수량 × 단가가 저장 총액과 일치 |
| 5 | WHERE에서 SELECT 별칭을 참조한 오류를 계산식으로 수정. 비교 가능한 전체 거래에서 불일치 0건 |
| 6 | 누락값과 금액 불일치를 함께 검사하는 조건은 재실행 전 |

### 복습할 내용

- SQL에서 NULL을 포함한 산술식은 NULL이 된다. 일반 비교 결과가 UNKNOWN이면 WHERE를 통과하지 않는다. 누락값은 IS NULL로 확인한다.
- 불일치 0건만으로 모든 거래의 품질을 보장할 수 없다. 현재 저장된 코드에는 NULL 검사만 있다.
- SQLTools의 SQL 편집기에서 컬럼 10개 자동완성을 확인했다. Python 문자열 자동완성은 확인하지 못했고 설정 실습은 종료했다.

## 2026-12-15 화요일 · 환경 구축

- 두 PC에서 원격 Spark SQL과 DataFrame 연결 테스트에 성공했다. ID 1~10과 금액 1,000~10,000을 확인했다.
- 강사 시연으로 현재 위치 workspace.default와 카탈로그 3개를 확인했다. 당시 해당 스키마에서 보이는 테이블과 볼륨은 각각 0개였다.

# CS Flow AI - Fabric 데이터 파이프라인

[English](README.md) | **한국어**

서비스에서 내보낸 고객 문의(VOC) 데이터를 Microsoft Fabric에서 Bronze → Silver → Gold 순서로 정리하고,
Gold 결과를 SQL로 다시 검사하는 파이프라인입니다.

![Fabric 파이프라인 실행 결과](Images/pipeline.png)

## 파이프라인

실행 확인 당시 다섯 단계가 차례로 실행되어 모두 성공했습니다.

| 순서 | 활동 | 하는 일 |
|---|---|---|
| 1 | Copy data | 서비스 Export 파일을 Lakehouse로 복사 |
| 2 | bronze_to_silver | 원본(Bronze)을 검사해 정제(Silver) 표로 만듦 |
| 3 | silver_to_gold | Silver로 상품 위험도·일별 VOC 집계(Gold) 계산 |
| 4 | gold_to_publish | Gold 결과를 게시 단계로 넘김 |
| 5 | Gold_SQL_Check | Gold 표를 SQL 규칙 17개로 다시 검사 |

## 단계별 기준

**Bronze (원본 보관)**
받은 파일을 바꾸지 않고 그대로 넣습니다. 행마다 `_batch_id`, `_manifest_sha256`, `_source_file`을 붙여 어떤 Export의 어떤 파일에서 왔는지 남깁니다.

**Silver (품질 검사)**
아래 행은 분석에서 빼고 `silver_live_quarantine` 표에 사유와 함께 따로 둡니다.

- 가리키는 주문이나 상품이 없는 행
- 라벨 출처·버전이 정해진 값과 다른 행
- 주유형(primary_issue)이 정해진 6종 밖인 행
  (`DELIVERY_DELAY`, `RETURN_PROCESS`, `REFUND_DELAY`, `DAMAGED`, `PAYMENT_ERROR`, `ACCOUNT_ERROR`)

**Gold (분석 결과)**
상품별 위험 점수·등급·순위, 일별 VOC 건수, TOP N 표를 만듭니다. 상품이 `ELIGIBLE`(이며, 위험점수는 0~100이고 60 이상은 HIGH, 40 ~ 60 WATCH, 40 미만이면 NORMAL로 처리. 표본이 모자라 점수를 매기지 않은 상품은 `ELIGIBLE`이 아닌 상태로 남기고 점수·순위를 비워 둡니다.

## 점수 산정 조건

상품마다 아래 순서로 검사하고, 처음 해당하는 상태를 그 상품의 상태로 정합니다. (S: 판매 건수, C: VOC 건수, K: 집계 기간 W 안의 서로 다른 고객 수)

| 상태 | 조건 | 처리 |
|---|---|---|
| `DATA_MISSING` | 판매 데이터가 없거나 전체 기간 수집 완료를 확인할 수 없음 | 점수·순위 NULL, 수집 필요 표시. 판매 0건(수집 완료)과 미수집을 구분 |
| `QUALITY_BLOCKED` | 라벨 미확정, 주문·상품 연결 오류, episode 상태 누락, SQL 불일치 중 하나 | 점수·순위 보류, 사유와 제외 건수 공개. 판매·VOC 입력 기간 완전성 검사 필수 |
| `LOW_SAMPLE` | S<30, C<5, K<3 중 하나 | 점수·순위 NULL, 관찰 필요 목록. VOC 0건 상품은 "불만 없음"으로 표시하되 순위 제외 |
| `ELIGIBLE` | 위 상태에 해당 없음 (S≥30, C≥5, K≥3) | 점수 계산. 60 이상 HIGH, 40 이상 60 미만 WATCH, 40 미만 NORMAL (초기 기준) |

TOP N은 scope별 ELIGIBLE 상품 중 상위 min(10, 유효 상품 수)개입니다. 10개가 안 돼도 부적격 상품으로 채우지 않으며, HIGH 상품이 10개를 넘으면 전체 HIGH 상품 수를 따로 표시합니다.

## 실행마다 출처를 따라갈 수 있게

Gold 한 행에서 시작해 원본 Export까지 거꾸로 찾아갈 수 있습니다.

```
Gold 행        _run_id, _silver_run_id, _batch_id, _manifest_sha256, _data_origin
   ↓ _silver_run_id
Silver 실행    silver_sfx_live_runs (_run_id, _batch_id, _manifest_sha256)
   ↓ _batch_id (분석 입력 batch)
분석 입력      bronze_sfx_live_manifests.manifest_json
               → export_batch_id, export_manifest_sha256, sidecar_sha256
   ↓ export_batch_id
원본 Export    bronze_v6l_* (_batch_id, _manifest_sha256, _source_file)
```

지름길로 `gold_sfx_live_sql_check` 표 한 줄에 `gold_run_id`와 `export_batch_id`가 같이 들어 있습니다.

같은 입력과 같은 코드면 같은 결과가 나오도록 했고, Fabric과 로컬에서 돌린 결과가 같은지 비교했습니다.

## Gold SQL 검사 (S00~S16)

Gold SQL 검사는 다음 17개 규칙으로 구성됩니다.

| 번호 | 확인 내용 |
|---|---|
| S00 | 독립 계산기로 다시 계산한 값과 Gold 5개 표가 모두 일치 |
| S01 | 위험표 키(scope·상품) 중복 없음 |
| S02 | ELIGIBLE이 아닌 행에 점수·순위·등급 없음 |
| S03 | ELIGIBLE인 행은 점수가 0~100이고 순위·등급이 있음 |
| S04 | 등급이 점수 기준과 맞음 (60 이상 HIGH, 40 이상 WATCH) |
| S05 | 같은 scope 안에서 순위 중복 없음 |
| S06 | 순위가 1부터 빈틈없이 이어짐 |
| S07 | 정렬 기준(점수 내림차순, 같으면 C 내림차순) 지킴 |
| S08 | 지표 관계 (N≤S, U≤C, M≤C) 지킴 |
| S09 | 점수 = 5요소 기여도 합 (차이 0.000001 이하) |
| S10 | TOP N 표가 위험표 순위 10위 이내와 같음 |
| S11 | 일별 표 키(scope·상품·날짜·주유형) 중복 없음 |
| S12 | 일별 건수에 음수 없고, 미해결이 전체보다 크지 않음 |
| S13 | 일별 표에만 있는 scope·상품 없음 |
| S14 | scope·상품별 일별 합이 위험표의 C와 같음 |
| S15 | 실행 기록(runs)에 이 run이 완료로 한 줄 있음 |
| S16 | Gold 표에 고객·티켓 식별자 열이 들어가지 않음 |

검사 쿼리는 규칙을 어긴 행을 찾는 방식이라 결과가 0행이면 통과입니다. 예를 들어 키 중복 검사는 아래와 같습니다.

```sql
SELECT _run_id, scope_key, product_ref, COUNT(*) AS n
FROM dbo.gold_sfx_live_product_risk
GROUP BY _run_id, scope_key, product_ref
HAVING COUNT(*) > 1;
```

검사가 실제로 잡아내는지도 확인했습니다. 순위 1위를 일부러 HIGH로 바꾼 쿼리를 S04 조건에 넣으면 점수 38.5인 상품 1행이 위반으로 나옵니다.

## 실행 결과

아래 실행 정보 중 운영 식별자와 정확한 시각은 공개하지 않습니다.

| 항목 | 값 |
|---|---|
| 출처 확인 | VERIFIED |
| 기준시각 T | 비공개 |
| 분석 시각 | 비공개 |
| Export batch | 비공개 |
| Gold run | 비공개 |
| SQL 검사 | S00~S16 모두 PASS, fail_count 0 |

## V10 합성 데이터 규모 검증 (`v10/`)

운영 파이프라인과 같은 계산 코드를 더 큰 합성 데이터(300 제품, 1,000 제품 batch)에 돌려 보는 Fabric 노트북입니다. Fabric Git 연동 형식(`*.Notebook/notebook-content.py`)으로 넣었습니다.

| 노트북 | 하는 일 |
|---|---|
| `03_v10_files_to_bronze` | 합성 batch 파일을 검사해 Bronze Delta 표로 적재 |
| `04_v10_bronze_to_silver` | Bronze → Silver 정제·표준화, episode·지표 계산 (`rules.json` sha256을 manifest와 대조) |
| `05_v10_silver_to_gold` | Silver → Gold 위험 점수·순위·TOP 10·일별 집계 |
| `06_v10_gold_to_a_publish` | 1,000 제품 Gold 결과를 백엔드의 V10 전용 서버에 게시 |
| `07_v10_perf_timing` | 1,000 제품 정제~Gold 처리 시간 측정 (아래 결과) |

tenant·workspace·lakehouse ID, Key Vault 주소, 서버 주소는 `<TENANT_ID>` 같은 자리표시자로 바꿔 두었습니다. 자격 증명은 코드에 없고 실행할 때 Key Vault에서 읽습니다.

## 처리 시간 (V10 합성 데이터, 2026-11-22)

위 실행과는 다른 데이터로 따로 잰 결과입니다.

- 범위: 정제(Silver)부터 Gold까지
- 데이터: 합성 상품 1,000개, 272,823행
- 환경: Fabric 용량(SKU 비공개), 병렬도 8
- 결과: 워밍업 뒤 3회 175.3 / 166.2 / 169.2초, **중앙값 169.2초** (첫 실행 175.2초는 판정에서 제외)
- 기준: 중앙값 600초 이하, 각 회 1,200초 이하 → PASS (4회 전체 18.4분)

# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "<LAKEHOUSE_ID>",
# META       "default_lakehouse_name": "csflow_lake01",
# META       "default_lakehouse_workspace_id": "<WORKSPACE_ID>",
# META       "known_lakehouses": [
# META         {
# META           "id": "<LAKEHOUSE_ID>"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# #  1,000 제품 성능 측정 (V10) 
# 
# 기획서 V10: 별도 1,000 제품·10만 주문·3만 티켓·6만 이벤트를 3회 잰다.
# 목표는 warm 집계(정제~Gold) **중앙값 10분 이하, 각 20분 이하**, API **p95 2초 이하**. cold 1회는 따로 보고한다.
# 
# 
# | mode | 용도 | batch_id | expected_products | nb_bronze / nb_silver / nb_gold | source_path | perf_tag |
# |---|---|---|---|---|---|---|
# | dry20 | 20 제품 연습 | 57538cbf-… | 20 | "" / bronze_to_silver / 05_synthetic_silver_to_gold_v3 | Files/raw/synthetic/batch_id=57538cbf-… | perf_dry20 |
# | v300 | 300 제품 예비 (게시 없음) | 09d73c25-63bb-4353-920e-c6ce0df08496 | 300 | 03_v10_files_to_bronze / 04_v10_bronze_to_silver / 05_v10_silver_to_gold | Files/raw/synthetic_v10/300/delivery | perf_v300 |
# | v10 | 1,000 제품 본측정 | 59c5a480-16a6-4c38-9a3f-a960276bb07a | 1000 | (v300과 같음) | Files/raw/synthetic_v10/1000/delivery | perf_v10 |
# - 결과는 `Files/results/perf/<perf_tag>/<시작시각>.json`과 표 `perf_stage_timings`에 남는다.


# MARKDOWN ********************

# ## 1. 실행 설정


# PARAMETERS CELL ********************

mode = "v10"
batch_id = "59c5a480-16a6-4c38-9a3f-a960276bb07a"
expected_products = 1000
source_path = "/lakehouse/default/Files/raw/synthetic_v10/1000/delivery"
rounds = "cold,warm1,warm2,warm3"
perf_tag = "perf_v10"
workspace_name = "cs-flow"
lakehouse_name = "csflow_lake01"
schema_name = "dbo"
nb_bronze = "03_v10_files_to_bronze"
bronze_input_prefix = "bronze_sfx_"
nb_silver = "04_v10_bronze_to_silver"
nb_gold = "05_v10_silver_to_gold"
capacity_sku = "F2"
spark_startup_seconds = -1.0
budget_minutes = 100
stage_timeout_seconds = 3600


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. 시간 재는 도구
# 
# 경과 시간은 `time.time()`이 아니라 `time.perf_counter()`로 잰다. `time.time()`은 벽시계라서 시계 보정이 끼면
# 앞뒤로 튈 수 있고, `perf_counter()`는 앞으로만 가는 시계라 "얼마나 걸렸나"를 재는 데 맞다.


# CELL ********************

import json, math, os, statistics, time
from datetime import datetime, timezone

table_namespace = (workspace_name, lakehouse_name, schema_name)
round_list = [r.strip() for r in rounds.split(",") if r.strip()]
assert mode in ("dry20", "v300", "v10"), mode
assert round_list and round_list[0] == "cold", "첫 회차는 cold"
assert perf_tag.startswith("perf_") and perf_tag == perf_tag.lower(), "perf_로 시작하는 소문자"
# V10 두 batch는 mode와 짝이 맞아야 한다 (300 결과를 1,000 결과로 적는 실수 방지)
V10_PRESETS = {"v300": ("09d73c25-63bb-4353-920e-c6ce0df08496", 300, "perf_v300"),
               "v10": ("59c5a480-16a6-4c38-9a3f-a960276bb07a", 1000, "perf_v10")}
if mode in V10_PRESETS:
    assert (batch_id, expected_products) == V10_PRESETS[mode][:2], "mode와 batch_id/expected_products가 다르다"
    assert perf_tag.startswith(V10_PRESETS[mode][2]), "perf_tag를 " + V10_PRESETS[mode][2] + "로 시작"
    assert nb_bronze or bronze_input_prefix.startswith("bronze_sfx_v10"), "V10은 03(nb_bronze)을 넣는다"
    if "v10" not in nb_silver + nb_gold:
        print("주의: nb_silver/nb_gold가 V10 노트북 이름이 아닌 것 같다:", nb_silver, nb_gold)


def qualified(table):
    return ".".join("`" + p + "`" for p in (*table_namespace, table))


records = []        # 단계 1번 = 1행: round, stage, seconds, status
started_at = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
harness_start = time.perf_counter()


def timed(round_label, stage, fn):
    """fn()을 실행하고 걸린 초를 records에 남긴다. 실패해도 시간은 남기고 예외는 다시 올린다."""
    start = time.perf_counter()                     # [B1] 지금 시각 (perf_counter)
    status = "FAILED"
    try:
        value = fn()
        status = "OK"
        return value
    finally:
        seconds = time.perf_counter() - start       # [B2] 끝난 시각 - 시작 시각
        records.append({"round": round_label, "stage": stage, "seconds": round(seconds, 3), "status": status})
        print(f"{round_label:6} {stage:7} {seconds:9.1f}s {status}")


timed("check", "sleep", lambda: time.sleep(0.2))
assert 0.15 < records[-1]["seconds"] < 1.0, records[-1]
records.clear()
print("타이머 OK")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. 환경 기록 (용량, 병렬도)
# 
# 기획서: "F2 후보 환경·병렬도·행수·데이터 크기를 공개". Spark 세션 준비 시간은 코드로 잴 수 없어서
# 노트북 아래 상태 표시줄에 나온 값을 1번 셀 `spark_startup_seconds`에 적는다.


# CELL ********************

sc = spark.sparkContext
context_age = time.time() - sc.startTime / 1000       # startTime은 epoch 밀리초
env = {
    "mode": mode,
    "capacity_sku": capacity_sku,
    "spark_version": spark.version,                                       # [B3] Spark 버전 문자열
    "default_parallelism": sc.defaultParallelism,                         # [B4] 기본 병렬도 (sc의 속성)
    "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"), # [B5] 셔플 파티션 수 설정 키
    "executor_instances": spark.conf.get("spark.executor.instances", "unknown"),
    "spark_startup_seconds": spark_startup_seconds if spark_startup_seconds >= 0 else None,
    "context_age_at_start_seconds": round(context_age, 1),
}
# 새 세션에서 바로 돌리면 context_age가 짧다. 5분이 넘으면 세션이 이미 떠 있던 것이라 이번 cold는 cold가 아니다.
env["cold_session"] = context_age < 300
print(json.dumps(env, ensure_ascii=False, indent=1))
if not env["cold_session"]:
    print("주의: 세션이 이미 떠 있었다. 이번 cold 값은 진짜 cold가 아니다(보고서에 그렇게 적는다).")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. 단계 실행 함수
# 
# `notebookutils.notebook.run`은 다른 노트북을 **이 세션 안에서** 실행하고, 그 노트북이 `notebook.exit(...)`로 넘긴 값을 돌려준다.
# 04와 05는 마지막 셀에서 run_id를 넘긴다(파이프라인에서 `exitValue`로 쓰던 그 값).
# 
# 회차마다 표 이름 앞부분을 다르게 쓴다. 같은 표에 다시 쓰면 "이미 같은 run이 있음" 확인만 하고 쓰기를 건너뛰어서
# warm 시간이 실제보다 짧게 나온다.


# CELL ********************

def run_child(name, params):
    """자식 노트북을 이 세션에서 실행하고, 자식이 notebook.exit로 넘긴 값을 돌려준다."""
    args = dict(params, batch_id=batch_id, workspace_name=workspace_name,
                lakehouse_name=lakehouse_name, schema_name=schema_name,
                useRootDefaultLakehouse=True)       # 자식도 이 노트북의 기본 레이크하우스를 쓴다
    return notebookutils.notebook.run(name, stage_timeout_seconds, args)   # [B6] 다른 노트북을 실행하는 함수


def prefixes(round_label):
    tag = f"{perf_tag}_{round_label}_"
    return {"bronze": "bronze_sfx_" + tag, "silver": "silver_sfx_" + tag, "gold": "gold_sfx_" + tag}


print(prefixes("cold"))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. cold 1회 + warm 3회 실행
# 
# 첫 회차(cold)는 새 세션의 첫 실행이라 느리다. 기획서대로 cold는 따로 보고하고, 판정은 warm 3회로 한다.
# 회차를 시작하기 전에 예산(1번 셀 `budget_minutes`)을 넘었으면 멈추고, 멈춘 사실을 결과에 남긴다.


# CELL ********************

done_rounds, stopped = [], None
for label in round_list:
    used_minutes = (time.perf_counter() - harness_start) / 60
    if used_minutes > budget_minutes:                                  # [B7] 예산을 넘었으면 멈춘다
        stopped = {"round": label, "reason": "BUDGET_EXCEEDED", "used_minutes": round(used_minutes, 1)}
        print(f"예산 {budget_minutes}분을 넘어서 {label}부터 멈춘다 (사용 {used_minutes:.0f}분)")
        break
    p = prefixes(label)
    if not nb_bronze:
        p["bronze"] = bronze_input_prefix      # 03을 건너뛰면 기존 Bronze를 읽는다
    bronze_args = {"output_prefix": p["bronze"]}
    if source_path:
        bronze_args["source_path"] = source_path
    try:
        if nb_bronze:
            timed(label, "bronze", lambda: run_child(nb_bronze, bronze_args))
        silver_run = timed(label, "silver", lambda: run_child(nb_silver, {
            "input_prefix": p["bronze"],                                # [B8] 04는 방금 만든 Bronze를 읽는다
            "output_prefix": p["silver"]}))
        gold_run = timed(label, "gold", lambda: run_child(nb_gold, {
            "silver_prefix": p["silver"],
            "output_prefix": p["gold"],
            "silver_run_id": silver_run}))                              # [B9] 04가 exit로 넘긴 값
    except Exception as exc:
        stopped = {"round": label, "reason": type(exc).__name__}
        print(f"{label} 실패: {type(exc).__name__}. 여기까지 기록하고 멈춘다")
        break
    done_rounds.append({"round": label, "prefixes": p, "silver_run_id": silver_run, "gold_run_id": gold_run})

print("끝난 회차:", [d["round"] for d in done_rounds], "/ 멈춤:", stopped)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. 행 수와 데이터 크기
# 
# 데이터는 회차마다 같으므로 첫 회차 표로 센다. Bronze의 `batches` 표에는 03이 표마다 적어 둔 행 수(`row_counts_json`)가 있다.


# CELL ********************

assert done_rounds, "끝난 회차가 없다. 5번 셀의 멈춤 이유를 먼저 본다"
first = done_rounds[0]
pb, pg = first["prefixes"]["bronze"], first["prefixes"]["gold"]
batch_row = spark.table(qualified(pb + "batches")).where(f"_batch_id = '{batch_id}'").collect()[0]
row_counts = json.loads(batch_row["row_counts_json"])
input_rows = sum(row_counts.values())                    # [B10] 입력 표 전체 행 수


def delta_bytes(table):
    try:
        detail = spark.sql(f"DESCRIBE DETAIL {qualified(table)}").collect()[0]
        return detail["sizeInBytes"]                     # [B11] Delta 표 크기가 들어 있는 컬럼 이름
    except Exception as exc:
        print("크기를 못 읽음:", table, type(exc).__name__)
        return None


sizes = [delta_bytes(pb + t) for t in row_counts]
risk = spark.table(qualified(pg + "product_risk")).where(f"_run_id = '{first['gold_run_id']}'")
products = risk.select("product_ref").distinct().count()   # [B12] 중복을 빼고 센 상품 수
data = {"products": products, "input_rows": input_rows, "row_counts": row_counts,
        "bronze_delta_bytes": None if None in sizes else sum(sizes), "gold_risk_rows": risk.count()}
print(json.dumps(data, ensure_ascii=False, indent=1))
assert products == expected_products, f"상품 수 {products} != 기대 {expected_products}"


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. 판정
# 
# - 정제~Gold = Silver(04) + Gold(05). 기획서의 "Notebook 정제~Gold 시간"이다.
# - 수집~Gold = Bronze(03) + 정제~Gold. 게시(07)는 넣지 않았다. 기획서의 end-to-end(수집~게시)는 게시 시간을 더해야 완성된다.
# - warm이 3회가 안 되면 판정하지 않는다(INCOMPLETE). 목표를 못 넘으면 MISS로 남긴다.


# CELL ********************

TARGET_MEDIAN_S = 10 * 60                # [B13] 중앙값 목표 10분을 초로
TARGET_EACH_S = 20 * 60                  # [B14] 회차별 목표 20분을 초로

rows = []
for d in done_rounds:
    s = {r["stage"]: r["seconds"] for r in records if r["round"] == d["round"]}
    refine_to_gold = s["silver"] + s["gold"]                      # [B15] 정제~Gold
    rows.append({"round": d["round"], "bronze_s": s.get("bronze"), "silver_s": s["silver"], "gold_s": s["gold"],
                 "refine_to_gold_s": round(refine_to_gold, 1),
                 "ingest_to_gold_s": round(s["bronze"] + refine_to_gold, 1) if "bronze" in s else None})

warm = [r["refine_to_gold_s"] for r in rows if r["round"].startswith("warm")]
warm_median = statistics.median(warm) if warm else None         # [B16] 가운데 값 (평균 아님)
warm_max = max(warm) if warm else None
if len(warm) < 3:
    verdict = "INCOMPLETE"
elif warm_median <= TARGET_MEDIAN_S and warm_max <= TARGET_EACH_S:   # [B17] 두 목표를 모두 만족
    verdict = "PASS"
else:
    verdict = "MISS"
official = mode == "v10"
for r in rows:
    print(r)
print("warm 정제~Gold 중앙값:", warm_median, "초 / 최대:", warm_max, "초 / 판정:", verdict,
      "" if official else "(연습·예비 측정이라 V10 결과로 쓰지 않는다)")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 8. API p95
# 
# API 응답 시간은 A 서버 쪽에서 잰다(warm 3회, 회마다 30 요청). 받은 값(초)을 `api_latencies`에 넣으면 p95를 계산한다.
# p95는 "요청 100개 중 95번째로 빠른 값", 즉 느린 쪽 5%를 뺀 최댓값이다. 여기서는 nearest-rank 방식으로 계산한다.


# CELL ********************

def p95(latencies):
    """작은 것부터 줄 세워 ceil(0.95 × n)번째 값. 30개면 29번째."""
    xs = sorted(latencies)
    k = math.ceil(0.95 * len(xs)) - 1      # [B18] 몇 번째인지 (리스트는 0부터 세므로 -1)
    return xs[k]


assert p95(list(range(1, 31))) == 29          # 1~30초 30개면 p95는 29초
assert p95([0.1] * 29 + [9.9]) == 0.1         # 30개 중 가장 느린 1개는 p95에 잡히지 않는다

api_latencies = {"warm1": [], "warm2": [], "warm3": []}    # A에게 받은 30개씩
api_p95 = {k: (round(p95(v), 3) if len(v) == 30 else None) for k, v in api_latencies.items()}
api_verdict = ("NOT_MEASURED" if None in api_p95.values()
               else "PASS" if all(v <= 2.0 for v in api_p95.values()) else "MISS")
print(api_p95, api_verdict)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 9. 결과 저장
# 
# JSON 1개(보고서용)와 표 `perf_stage_timings`(SQL로 회차끼리 비교용)에 남긴다. 표는 실행할 때마다 뒤에 붙인다.


# CELL ********************

from pyspark.sql.types import StructType, StructField, StringType, DoubleType

used_minutes = round((time.perf_counter() - harness_start) / 60, 1)
result = {
    "started_at": started_at, "mode": mode, "official_v10": official, "batch_id": batch_id,
    "notebooks": [nb_bronze or "(건너뜀: " + bronze_input_prefix + ")", nb_silver, nb_gold], "rounds_planned": round_list,
    "env": env, "data": data, "rounds": rows,
    "warm_refine_to_gold_median_s": warm_median, "warm_refine_to_gold_max_s": warm_max,
    "targets_s": {"warm_median": TARGET_MEDIAN_S, "each": TARGET_EACH_S, "api_p95": 2.0},
    "verdict": verdict, "api_p95_s": api_p95, "api_verdict": api_verdict,
    "stopped": stopped, "used_minutes": used_minutes, "budget_minutes": budget_minutes,
    "end_to_end_note": "게시(07) 미포함. 수집~Gold까지만 측정",
    "records": records,
}
out_dir = f"/lakehouse/default/Files/results/perf/{perf_tag}"
os.makedirs(out_dir, exist_ok=True)
with open(f"{out_dir}/{started_at}.json", "w", encoding="utf-8") as f:
    json.dump(result, f, ensure_ascii=False, indent=1)

columns = ["started_at", "mode", "perf_tag", "capacity_sku", "round", "stage", "seconds", "status"]
schema = StructType([StructField(c, DoubleType() if c == "seconds" else StringType(), False) for c in columns])
timing_rows = [(started_at, mode, perf_tag, capacity_sku, r["round"], r["stage"], float(r["seconds"]), r["status"])
               for r in records]
(spark.createDataFrame(timing_rows, schema)
      .write.format("delta").mode("append")        # [B19] 이전 기록은 두고 뒤에 붙인다
      .saveAsTable(qualified("perf_stage_timings")))
print("saved:", f"Files/results/perf/{perf_tag}/{started_at}.json", "/ perf_stage_timings", len(timing_rows), "행")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 10. 보고용 요약


# CELL ********************

title = {"dry20": "연습 20 제품", "v300": "예비 300 제품", "v10": "V10 1,000 제품"}[mode]
size = "알 수 없음" if data["bronze_delta_bytes"] is None else f"{data['bronze_delta_bytes'] / 1e6:.1f}MB"
print(f"[{title}] {capacity_sku}, 병렬도 {env['default_parallelism']}, 상품 {data['products']}, "
      f"입력 {data['input_rows']:,}행, Bronze {size}")
startup = "미기록" if env["spark_startup_seconds"] is None else f"{env['spark_startup_seconds']}초"
print("Spark 세션 준비:", startup, "" if env["cold_session"] else "(새 세션이 아니었음)")
for r in rows:
    bronze = "미측정" if r["bronze_s"] is None else f"{r['bronze_s']:.1f}s"
    ingest = "미측정" if r["ingest_to_gold_s"] is None else f"{r['ingest_to_gold_s']:.1f}s"
    print(f"{r['round']:6} 수집 {bronze:>8} | 정제 {r['silver_s']:7.1f}s | Gold {r['gold_s']:7.1f}s"
          f" | 정제~Gold {r['refine_to_gold_s']:7.1f}s | 수집~Gold {ingest:>8}")
print(f"warm 정제~Gold 중앙값 {warm_median}s, 최대 {warm_max}s, 판정 {verdict}")
print("API p95:", api_verdict, "/ 게시(07): 미측정 / 사용 시간:", used_minutes, "분")
if stopped:
    print("멈춤:", stopped)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

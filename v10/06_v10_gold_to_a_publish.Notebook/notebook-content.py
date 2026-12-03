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

# # V10 1,000 Gold → Backend A V10 서버 게시
# 
# 11/22 Fabric에서 계산한 V10 1,000 결과(Gold run `b162dd98…`)를 A의 **V10 전용 서버**에 게시합니다. fixed20·운영 주소와 secret은 쓰지 않습니다.
# 
# - 점수·순위는 다시 계산하지 않습니다. A 새 도구(`fabric_v10_publication`, 매핑 v2)가 우리 결과에 UUID만 붙여 만든 `submission.json`을 그대로 보냅니다.
# - 이 노트북은 A의 `plan()`으로 stage/chunks를 다시 만들고, 오프라인 검증값(`verification.json`)과 content_hash·chunk 수·매핑 hash가 같은지 확인한 뒤에만 보냅니다.
# - **`publish = False`(기본)면 validate까지만 하고 current를 바꾸지 않습니다.** 통과를 확인한 뒤 `publish = True`로 한 번 더 실행합니다. 두 번째 실행은 저장해 둔 같은 batch·hash를 다시 씁니다.
# - 같은 원천 시각의 batch는 한 번만 게시됩니다. 409가 나면 멈추고 원인을 확인합니다(시각·batch를 바꿔 우회하지 않음).
# - **수동 Pipeline으로 실행합니다** (A가 확인한 신원으로 secret을 읽기 위해).

# MARKDOWN ********************

# ## 1. 설정

# CELL ********************

publish_dir = "/lakehouse/default/Files/results/synthetic_v10_publish/1000"   # submission.json, verification.json을 올린 곳
tools_zip = "/lakehouse/default/Files/tools/csflow_a_v10_publish_tools.zip"
workspace_name = "cs-flow"
lakehouse_name = "csflow_lake01"
expected_tenant = "<TENANT_ID>"
expected_object_id = "<PUBLISHER_OBJECT_ID>"
publish = True

# 바꾸지 않는 값 (A 매핑 v2, V10 1,000)
SOURCE_BATCH_ID = "59c5a480-16a6-4c38-9a3f-a960276bb07a"
MAPPING_SHA256 = "58820b5d87dbc3786d477a8db9a6d2753316378631e527c16d95bf47b6ccafdd"
EXPECTED_CHUNKS = 53
V10_BASE_URL = "<BACKEND_BASE_URL>"
V10_CLIENT_ID = "fabric-v10-publisher"
VAULT_URL = "<KEY_VAULT_URL>"
V10_SECRET = "<SECRET_NAME>"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1-1. 패키지 설치
# 07과 같은 방식입니다. `%pip` 대신 별도 폴더에 설치하고 import 경로 맨 앞에 둡니다(파이프라인 세션에서 `%pip`가 막힐 수 있음).

# CELL ********************

import subprocess, sys, importlib
pkg_dir = "/tmp/csflow_a_v10_publish_pkgs"
packages = ['pydantic==2.14.2', 'pydantic-settings==2.16.2', 'fastapi==0.162.0', 'sqlalchemy==2.0.55', 'httpx==0.28.1', 'PyJWT[crypto]==2.15.1', 'argon2-cffi==25.1.0']
done = subprocess.run([sys.executable, "-m", "pip", "install", "--quiet", "--disable-pip-version-check","--target", pkg_dir, *packages], capture_output=True, text=True)
assert done.returncode == 0, "PIP_INSTALL_FAILED: " + done.stderr[-2000:]
if pkg_dir not in sys.path:
    sys.path.insert(0, pkg_dir)
importlib.invalidate_caches()
for name in [m for m in sys.modules if m == "opentelemetry" or m.startswith("opentelemetry.")]:
    del sys.modules[name]
import pydantic
major, minor = map(int, pydantic.VERSION.split(".")[:2])
assert (major, minor) >= (2, 13) and major == 2, "지원하지 않는 pydantic " + pydantic.VERSION
print("packages OK, pydantic", pydantic.VERSION)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. 도구와 게시 자료 불러오기
# 기본 레이크하우스가 없으면 `csflow_lake01`을 직접 연결(mount)해서 같은 `Files/...` 경로를 씁니다.

# CELL ********************

import json, os, sys
DEFAULT_ROOT = "/lakehouse/default"
def lake_root():
    if os.path.isfile(tools_zip) and os.path.isdir(publish_dir):
        return DEFAULT_ROOT
    mount_point = "/csflow_a_v10_publish_lake"
    source = f"abfss://{workspace_name}@onelake.dfs.fabric.microsoft.com/{lakehouse_name}.Lakehouse"
    if not any(m.mountPoint == mount_point for m in notebookutils.fs.mounts()):
        notebookutils.fs.mount(source, mount_point)
    return notebookutils.fs.getMountPath(mount_point)
root = lake_root()
at_root = lambda p: root + p[len(DEFAULT_ROOT):] if p.startswith(DEFAULT_ROOT + "/") else p
tools_zip, publish_dir = at_root(tools_zip), at_root(publish_dir)
for label, path in (("TOOLS_ZIP_NOT_FOUND", tools_zip), ("SUBMISSION_NOT_FOUND", publish_dir + "/submission.json"),
                    ("VERIFICATION_NOT_FOUND", publish_dir + "/verification.json")):
    if not os.path.isfile(path):
        folder = os.path.dirname(path)
        raise FileNotFoundError(label + ": " + path + " / 이 폴더의 파일: " + str(sorted(os.listdir(folder)) if os.path.isdir(folder) else "폴더 없음"))
if tools_zip not in sys.path:
    sys.path.insert(0, tools_zip)
from scripts.fabric_runtime_identity import probe_connection
from scripts.fabric_publisher_client import PublisherClient
from scripts.fabric_publish_v2 import plan
from app.analytics_canonical import normalize
import a_publish_sfx
with open(publish_dir + "/verification.json", encoding="utf-8") as f:
    offline = json.load(f)
print(json.dumps(offline, indent=1))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. 오프라인 검증값 확인 (게시 없음)
# A 도구가 우리 결과로 만든 검증값이 성공 기준을 모두 만족하는지 봅니다. 하나라도 다르면 여기서 멈춥니다.

# CELL ********************

checks = {
    "source_batch_id": offline.get("source_batch_id") == SOURCE_BATCH_ID,
    "mapping_sha256 (A v2)": offline.get("mapping_sha256") == MAPPING_SHA256,
    "additional_rank_changes = 0": offline.get("additional_rank_changes") == 0,
    "score/C/band/status 변경 0": offline.get("score_C_band_status_changes_during_preparation") == 0,
    "risk 15,000행": offline.get("risk_rows") == 15000,
    "top_n 130행": offline.get("top_n_rows") == 130,
    "chunks 53개": offline.get("chunks") == EXPECTED_CHUNKS,
}
for name, ok in checks.items():
    print(("OK  " if ok else "다름 ") + name)
assert all(checks.values()), "OFFLINE_VERIFICATION_MISMATCH"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. 전송 자료 만들기 (한 번만)
# `submission.json`을 A `plan()`에 넣어 stage/chunks를 만들고 content_hash가 오프라인 값과 같은지 확인합니다. 만든 자료는 `transfer/` 폴더에 저장하고, 다시 실행하면 **같은 batch·hash를 그대로 다시 씁니다**.

# CELL ********************

out_dir = publish_dir + "/transfer"
saved = out_dir + "/stage.json"
if os.path.exists(saved):
    with open(saved, encoding="utf-8") as f:
        stage = json.load(f)
    with open(out_dir + "/chunks.json", encoding="utf-8") as f:
        parts = json.load(f)
    print("저장된 전송 자료 재사용:", stage["manifest"]["batch_id"])
else:
    with open(publish_dir + "/submission.json", encoding="utf-8") as f:
        submission = json.load(f)
    stage, parts = plan(submission)
    stage, parts = normalize(stage), normalize(parts)
    os.makedirs(out_dir, exist_ok=True)
    for name, value in (("stage.json", stage), ("chunks.json", parts)):
        with open(out_dir + "/" + name, "w", encoding="utf-8") as f:
            json.dump(value, f, ensure_ascii=False, sort_keys=True)
    del submission
assert stage["content_hash"] == offline["content_hash"], "CONTENT_HASH_DIFFERS_FROM_OFFLINE"
assert len(stage["chunks"]) == len(parts) == EXPECTED_CHUNKS, "CHUNK_COUNT"
print(json.dumps({"publication_batch_id": stage["manifest"]["batch_id"], "content_hash": stage["content_hash"],"row_counts": stage["manifest"].get("row_counts"), "chunks": len(parts)}, indent=1))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. 연결 확인 (게시 없음)
# V10 secret 읽기와 A 인증·조회만 확인합니다. `SECRET_AND_A_AUTH_READ_SUCCEEDED`가 아니면 멈춥니다. (A 안내: 이 확인의 404 조회가 서버 감사 기록에 남을 수 있음. 데이터는 바뀌지 않음)

# CELL ********************

connection = probe_connection(notebookutils, expected_tenant, expected_object_id, target="v10")
print(json.dumps(connection, ensure_ascii=False, indent=1))
assert connection["status"] == "SECRET_AND_A_AUTH_READ_SUCCEEDED", connection["status"]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. 전송 → seal → validate (→ publish)
# 429·연결 끊김은 같은 요청을 다시 보냅니다. 그 밖의 오류(409 등)는 A의 오류 코드와 함께 멈춥니다. 토큰·secret은 출력하지 않습니다.

# CELL ********************

credential, publisher = None, None
try:
    credential = json.loads(notebookutils.credentials.getSecret(VAULT_URL, V10_SECRET))
    assert credential["base_url"] == V10_BASE_URL, "V10_ENDPOINT_REQUIRED"
    assert credential["client_id"] == V10_CLIENT_ID, "V10_CLIENT_REQUIRED"
    publisher = PublisherClient(credential["base_url"], credential["client_id"], credential["client_secret"])
    result, events = a_publish_sfx.transfer(publisher, stage, parts, publish=publish)
finally:
    if publisher is not None:
        publisher.close()
    if isinstance(credential, dict):
        credential.clear()
with open(f"{out_dir}/transfer-{'publish' if publish else 'validate'}.json", "w", encoding="utf-8") as f:
    json.dump({"result": result, "events": events}, f, ensure_ascii=False, default=str)
print(json.dumps(result, ensure_ascii=False, indent=1, default=str))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. 결과 확인

# CELL ********************

if publish:
    assert result["publish_check"] == "PASS", result
    print("PASS: A V10 서버 게시", result["batch_id"], "SUCCEEDED, is_current, content hash 일치")
else:
    assert result["status"] == "VALIDATED_NOT_PUBLISHED", result
    print("PASS: A 검증 통과 (current 변경 없음). 게시하려면 publish = True로 다시 실행하세요.")
print("전송 기록:", out_dir)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

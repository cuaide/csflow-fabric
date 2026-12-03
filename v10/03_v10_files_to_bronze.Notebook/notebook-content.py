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

# # V10 규모 batch → Bronze (SYNTHETIC 성능 검증 전용)
# 용도 `SYNTHETIC_V10_SCALE_OFFLINE_VALIDATION`, 버전 `synthetic-scale-v10-v1`. 300 제품 `09d73c25-63bb-4353-920e-c6ce0df08496` / 1,000 제품 `59c5a480-16a6-4c38-9a3f-a960276bb07a`.
# 
# - manifest.input_files의 `inputs/*.jsonl` 10개만 적재합니다. `expectations/`는 읽지 않습니다.
# - 표·필드·계산 규칙은 fixed20과 같고, manifest 모양과 행 수(1,000 제품 272,823행)만 다릅니다.
# - 모든 행에 `_data_origin=SYNTHETIC`, `_purpose=SYNTHETIC_V10_SCALE_OFFLINE_VALIDATION`을 붙이고 `production_eligible=false`로 기록합니다. fixed20 표(`bronze_sfx_*`)와 이름이 다릅니다(`bronze_sfx_v10_*`).


# MARKDOWN ********************

# ## 1. 배치·원천·출력 설정
# `source_path`는 A가 준 `v10/<300 또는 1000>/delivery` 폴더를 Lakehouse Files에 올린 위치입니다. 그 폴더 바로 아래에 `manifest.json`과 `inputs/`가 있어야 합니다.


# CELL ********************

import os
print(os.path.exists("/lakehouse/default"))
print(os.listdir("/lakehouse/default/Files/raw") if os.path.exists("/lakehouse/default/Files/raw") else "raw 안 보임")
print(notebookutils.fs.ls("Files/raw/synthetic_v10/300/delivery")[:3])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

batch_id = "09d73c25-63bb-4353-920e-c6ce0df08496"   # 300 제품. 1,000 제품은 "59c5a480-16a6-4c38-9a3f-a960276bb07a"
workspace_name = "cs-flow"
lakehouse_name = "csflow_lake01"
schema_name = "dbo"
source_path = "/lakehouse/default/Files/raw/synthetic_v10/300/delivery"
output_prefix = "bronze_sfx_v10_"


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. V10 batch 확인


# CELL ********************

V10_BATCHES = {'09d73c25-63bb-4353-920e-c6ce0df08496': '300',
 '59c5a480-16a6-4c38-9a3f-a960276bb07a': '1000'}   # batch_id -> 제품 수
assert batch_id in V10_BATCHES, "V10 batch가 아님: " + batch_id
dataset = V10_BATCHES[batch_id]
print("V10", dataset, "제품 batch", batch_id)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. 원천 검증·적재 함수 정의


# MARKDOWN ********************

# ### sfx_bronze: 공통 라이브러리와 상수


# CELL ********************

import hashlib as sfxb_hashlib
import json as sfxb_json
import re as sfxb_re
import zipfile as sfxb_zipfile
from pathlib import Path as sfxb_Path
sfxb_DEFAULT_NAMESPACE = ('cs-flow', 'csflow_lake01', 'dbo')
sfxb_REF_PATTERN = 'sfx1_(?:product|customer|team|order|ticket|message|contact|action|episode)_[0-9a-f]{64}'
sfxb_TS_PATTERN = '\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}(?:\\.\\d{1,6})?(?:Z|[+-]\\d{2}:\\d{2})'
sfxb_V10_VERSION = 'synthetic-scale-v10-v1'
sfxb_V10_PURPOSE = 'SYNTHETIC_V10_SCALE_OFFLINE_VALIDATION'
sfxb_V10_CONTROL_FILES = ('manifest.json',
     'schema_contract.json',
     'rules.json',
     'computation_contract.json')
sfxb_V10_MAX_ROWS = 400000


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxb_sha
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxb_sha(raw):
    return sfxb_hashlib.sha256(raw).hexdigest()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxb_canonical
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxb_canonical(value):
    return sfxb_json.dumps(value,
         sort_keys=True,
         ensure_ascii=False,
         default=str,
         separators=(',',
             ':'))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxb_qualified_table
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxb_qualified_table(table, namespace=sfxb_DEFAULT_NAMESPACE):
    """Explicit Fabric path (workspace.lakehouse.schema.table); 1-part namespace for local Spark."""
    if not namespace or any((not isinstance(p, str) or not p.strip() for p in namespace)):
        raise ValueError('Invalid namespace')
    if not sfxb_re.fullmatch('[a-z][a-z0-9_]*', table):
        raise ValueError('Invalid table identifier')
    return '.'.join(('`' + p.replace('`', '``') + '`' for p in (*namespace, table)))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxb_strict_json
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxb_strict_json(raw):

    def pairs(items):
        out = {}
        for key, value in items:
            if key in out:
                raise ValueError('DUPLICATE_JSON_KEY')
            out[key] = value
        return out

    def constant(_):
        raise ValueError('NON_FINITE_JSON')
    return sfxb_json.loads(raw.decode('utf-8'), object_pairs_hook=pairs, parse_constant=constant)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxb_open_reader
# ZIP 또는 Lakehouse Files 폴더에서 이름을 지정한 파일만 읽습니다.


# CELL ********************

def sfxb_open_reader(source):
    """Return read(name)->bytes for a delivery ZIP or an extracted Lakehouse Files folder."""
    source = sfxb_Path(source)
    if source.is_dir():
        root = source.resolve()

        def read_dir(name):
            path = (root / name).resolve()
            if root not in path.parents:
                raise ValueError('PATH_ESCAPE: ' + name)
            return path.read_bytes()
        return read_dir
    if not source.is_file():
        raise FileNotFoundError('SOURCE_NOT_FOUND: ' + str(source) + ' (manifest.json과 inputs/가 바로 들어 있는 폴더 또는 원본 ZIP 경로가 필요합니다)')
    archive = sfxb_zipfile.ZipFile(source)
    if archive.testzip() is not None:
        raise ValueError('ZIP_CRC_FAILED')

    def read_zip(name):
        return archive.read(name)
    return read_zip


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxb_check_wire
# 원천 값의 wire 타입·NULL 허용을 변환 없이 검사합니다.


# CELL ********************

def sfxb_check_wire(value, field):
    """Validate one wire value without coercion. Returns None or an error code."""
    kind = field['wire_type']
    if value is None:
        return None if field['nullable'] else 'NULL_NOT_ALLOWED'
    if kind == 'boolean':
        return None if type(value) is bool else 'BOOLEAN_REQUIRED'
    if kind == 'integer':
        return None if type(value) is int else 'INTEGER_REQUIRED'
    if kind == 'ref_array':
        if not isinstance(value, list) or not value:
            return 'ARRAY_REQUIRED'
        if len(set(value)) != len(value):
            return 'ARRAY_DUPLICATE'
        return None if all((isinstance(v,
                     str) and sfxb_re.fullmatch(sfxb_REF_PATTERN,
                     v) for v in value)) else 'REFERENCE_FORMAT'
    if not isinstance(value, str):
        return 'STRING_REQUIRED'
    if kind == 'ref':
        return None if sfxb_re.fullmatch(sfxb_REF_PATTERN, value) else 'REFERENCE_FORMAT'
    if kind == 'utc_timestamp':
        return None if sfxb_re.fullmatch(sfxb_TS_PATTERN, value) else 'TIMESTAMP_FORMAT'
    if kind == 'decimal_2':
        return None if sfxb_re.fullmatch('-?\\d+\\.\\d{2}', value) else 'DECIMAL_2_FORMAT'
    return None if kind == 'string' else 'UNKNOWN_WIRE_TYPE'


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxb_parse_table
# JSONL 한 파일을 엄격하게 읽습니다: 필드 집합, wire 타입(변환 없음), PK 중복, 선언 행수.


# CELL ********************

def sfxb_parse_table(raw, path, spec, expected_counts):
    """Strict JSONL -> rows: exact fields, wire types (no coercion), unique PK, row counts."""
    if spec['unknown_fields'] != 'REJECT' or not spec['all_fields_required']:
        raise ValueError('UNSUPPORTED_FIELD_POLICY: ' + path)
    names = [f['name'] for f in spec['fields']]
    rows, keys = ([], set())
    if raw and (not raw.endswith(b'\n')):
        raise ValueError('JSONL_FINAL_LF_REQUIRED: ' + path)
    for number, line in enumerate(raw.splitlines(), 1):
        row = sfxb_strict_json(line)
        if not isinstance(row, dict) or set(row) != set(names):
            raise ValueError(f'FIELD_SET_MISMATCH: {path}:{number}')
        for field in spec['fields']:
            error = sfxb_check_wire(row[field['name']], field)
            if error:
                raise ValueError(f"{error}: {path}:{number}:{field['name']}")
        key = tuple((row[k] for k in spec['primary_key']))
        if key in keys:
            raise ValueError(f'DUPLICATE_PRIMARY_KEY: {path}:{number}')
        keys.add(key)
        rows.append(row)
    if any((len(rows) != count for count in expected_counts)):
        raise ValueError('ROW_COUNT_MISMATCH: ' + path)
    return rows


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxb_manifest_view
# V10 manifest와 rules.json에 나뉘어 있는 값(batch_id, 판매·접촉 구간, 라벨, 범위)을 fixed20과 같은 이름으로 모읍니다. 값을 옮기기만 하고 계산하거나 채우지 않습니다.


# CELL ********************

def sfxb_manifest_view(manifest, rules):
    """V10 manifest + rules.json -> the fixed20 field names Silver reads.

    A fixed20 manifest passes through unchanged. For V10, values are only moved from
    where V10 keeps them; nothing is computed or defaulted. The stored manifest_json
    (and its sha256) stays the original V10 bytes.
    """
    if manifest['purpose'] != sfxb_V10_PURPOSE:
        return manifest
    if rules['purpose'] != sfxb_V10_PURPOSE or rules['version'] != sfxb_V10_VERSION or rules['source_as_of'] != manifest['source_as_of'] or (rules['window_end'] != manifest['window_end']):
        raise ValueError('V10_RULES_MANIFEST_MISMATCH')
    return dict(manifest,
         export_batch_id=manifest['batch_id'],
         analysis_windows={'sales_28d_utc': rules['sales_window_utc'],
             'contacts_21d_utc': rules['contacts_window_utc']},
         labels=rules['labels'],
         completeness={'scope': manifest['completeness_scope']})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxb_prepare_v10
# V10 폴더에서 manifest.input_files의 inputs 10개와 통제 계약만 읽어 hash·행수·필드·타입·PK를 검증합니다. expectations/는 열지 않습니다. load-plan이 없으므로 manifest 목록과 schema의 입력 목록이 같아야 합니다.


# CELL ********************

def sfxb_prepare_v10(source):
    """Validate a V10 scale delivery; same output shape as prepare().

    The returned manifest is manifest_view(). V10 has no load-plan.json: the load
    boundary is manifest.input_files == schema analysis_input paths, all under inputs/.
    rules.json must name the exact schema/computation/comparison contract bytes.
    """
    read = sfxb_open_reader(source)
    controls = {name: read(name) for name in sfxb_V10_CONTROL_FILES}
    manifest = sfxb_strict_json(controls['manifest.json'])
    files = manifest['files']
    for name in sfxb_V10_CONTROL_FILES[1:]:
        entry = files.get(name)
        if entry is None or entry['sha256'] != sfxb_sha(controls[name]) or entry['bytes'] != len(controls[name]):
            raise ValueError('CONTROL_FILE_HASH_MISMATCH: ' + name)
    if manifest['rule_hash'] != sfxb_sha(controls['rules.json']):
        raise ValueError('RULE_HASH_MISMATCH')
    schema = sfxb_strict_json(controls['schema_contract.json'])
    computation = sfxb_strict_json(controls['computation_contract.json'])
    rules = sfxb_strict_json(controls['rules.json'])
    for doc in (schema['schema_version'], computation['version'], rules['version']):
        if doc != sfxb_V10_VERSION:
            raise ValueError('UNSUPPORTED_VERSION: ' + str(doc))
    if manifest['purpose'] != sfxb_V10_PURPOSE or schema['purpose'] != sfxb_V10_PURPOSE or rules['purpose'] != sfxb_V10_PURPOSE:
        raise ValueError('UNSUPPORTED_PURPOSE')
    if schema['all_rows_data_origin'] != 'SYNTHETIC':
        raise ValueError('DATA_ORIGIN_NOT_SYNTHETIC')
    for key, name in (('schema_contract_sha256',
             'schema_contract.json'),
         ('computation_contract_sha256',
             'computation_contract.json'),
         ('comparison_contract_sha256',
             'comparison_contract.json')):
        if rules[key] != files[name]['sha256']:
            raise ValueError('RULES_CONTRACT_HASH_MISMATCH: ' + name)
    inputs = list(manifest['input_files'])
    schema_inputs = [t['path'] for t in schema['tables'] if t['group'] == 'analysis_input']
    if len(set(inputs)) != len(inputs) or sorted(inputs) != sorted(schema_inputs):
        raise ValueError('INPUT_ROLE_MISMATCH')
    if any((not p.startswith('inputs/') or not p.endswith('.jsonl') for p in inputs)):
        raise ValueError('LOAD_BOUNDARY_VIOLATION')
    schemas = {t['path']: t for t in schema['tables']}
    tables = {}
    for path in inputs:
        raw = read(path)
        entry = files.get(path)
        if entry is None or entry['sha256'] != sfxb_sha(raw) or entry['bytes'] != len(raw):
            raise ValueError('INPUT_HASH_MISMATCH: ' + path)
        spec = schemas[path]
        rows = sfxb_parse_table(raw, path, spec, (manifest['output_counts'][spec['table']],))
        tables[spec['table']] = {'schema': spec,
             'rows': rows,
             'path': path,
             'sha256': entry['sha256']}
    if sum((len(t['rows']) for t in tables.values())) > sfxb_V10_MAX_ROWS:
        raise ValueError('V10_ROW_LIMIT_EXCEEDED')
    return {'batch_id': manifest['batch_id'],
         'manifest': sfxb_manifest_view(manifest,
             rules),
         'manifest_json': controls['manifest.json'].decode('utf-8'),
         'manifest_sha256': sfxb_sha(controls['manifest.json']),
         'schema_sha256': sfxb_sha(controls['schema_contract.json']),
         'rule_hash': manifest['rule_hash'],
         'computation': computation,
         'rules': rules,
         'tables': tables}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxb_spark_schema
# 계약의 wire 타입을 명시적 Spark 스키마로 바꿉니다.


# CELL ********************

def sfxb_spark_schema(spec, extra=()):
    from pyspark.sql.types import StructType, StructField, StringType, BooleanType, LongType, ArrayType
    types = {'boolean': BooleanType(),
         'integer': LongType(),
         'ref_array': ArrayType(StringType(),
             False)}
    return StructType([StructField(f['name'],
                 types.get(f['wire_type'],
                     StringType()),
                 f['nullable']) for f in spec['fields']] + [StructField(n,
                 StringType(),
                 False) for n in extra])


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxb_ingest
# run(또는 batch) 단위 불변 Delta 저장 함수 정의입니다. 저장 → readback → COMPLETE 표시 순서입니다.


# CELL ********************

def sfxb_ingest(spark, prepared, prefix='bronze_sfx_', namespace=sfxb_DEFAULT_NAMESPACE):
    """Immutable Bronze write: manifest claim -> 10 tables -> readback -> COMPLETE marker."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType, StructField, StringType, BooleanType
    if not sfxb_re.fullmatch('bronze_sfx_[a-z0-9_]*', prefix):
        raise ValueError('Synthetic Bronze tables must use the bronze_sfx_ prefix')
    batch, digest = (prepared['batch_id'], prepared['manifest_sha256'])
    meta = {'_batch_id': batch,
         '_manifest_sha256': digest,
         '_data_origin': 'SYNTHETIC',
         '_purpose': prepared['manifest']['purpose']}

    def write(name, rows, schema):
        full = sfxb_qualified_table(prefix + name, namespace)
        frame = spark.createDataFrame(rows, schema)
        if spark.catalog.tableExists(full):
            old = spark.table(full)
            if old.schema.simpleString() != frame.schema.simpleString():
                raise ValueError('SCHEMA_CONFLICT: ' + full)
            old = old.where((F.col('_batch_id') == batch) & (F.col('_manifest_sha256') == digest))
            if old.limit(1).count():
                if old.exceptAll(frame).limit(1).count() or frame.exceptAll(old).limit(1).count():
                    raise ValueError('IMMUTABLE_BATCH_CONFLICT: ' + full)
                return 'UNCHANGED'
        frame.write.format('delta').mode('append').saveAsTable(full)
        check = spark.table(full).where((F.col('_batch_id') == batch) & (F.col('_manifest_sha256') == digest))
        if check.exceptAll(frame).limit(1).count() or frame.exceptAll(check).limit(1).count():
            raise ValueError('READBACK_FAILED: ' + full)
        return 'WRITTEN'
    claim_name = sfxb_qualified_table(prefix + 'manifests', namespace)
    if spark.catalog.tableExists(claim_name):
        other = spark.table(claim_name).where((F.col('_batch_id') == batch) & (F.col('_manifest_sha256') != digest))
        if other.limit(1).count():
            raise ValueError('BATCH_ID_REUSED_WITH_DIFFERENT_MANIFEST')
    write('manifests',
         [dict(meta,
                 manifest_json=prepared['manifest_json'])],
         StructType([StructField(k,
                     StringType(),
                     False) for k in [*meta,
                     'manifest_json']]))
    status = {}
    for table, item in prepared['tables'].items():
        rows = [dict(r,
                 **meta,
                 _source_file=item['path'],
                 _source_sha256=item['sha256']) for r in item['rows']]
        status[table] = write(table,
             rows,
             sfxb_spark_schema(item['schema'],
                 [*meta,
                     '_source_file',
                     '_source_sha256']))
    counts = {t: len(i['rows']) for t, i in prepared['tables'].items()}
    write('batches',
         [dict(meta,
                 status='COMPLETE',
                 row_counts_json=sfxb_canonical(counts),
                 schema_sha256=prepared['schema_sha256'],
                 rule_hash=prepared['rule_hash'],
                 production_eligible=False,
                 silver_mode='SYNTHETIC_VALIDATION_ONLY')],
         StructType([StructField(k,
                     StringType(),
                     False) for k in [*meta,
                     'status',
                     'row_counts_json',
                     'schema_sha256',
                     'rule_hash']] + [StructField('production_eligible',
                     BooleanType(),
                     False),
                 StructField('silver_mode',
                     StringType(),
                     False)]))
    return {'batch_id': batch,
         'status': 'COMPLETE',
         'row_counts': counts,
         'writes': status,
         'production_eligible': False}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. 원천 검증 실행 (쓰기 없음)


# CELL ********************

spark.conf.set("spark.sql.session.timeZone", "UTC")
table_namespace = (workspace_name, lakehouse_name, schema_name)
prepared = sfxb_prepare_v10(source_path)
assert prepared["batch_id"] == batch_id, "source_path의 batch가 batch_id와 다름"
print("검증 PASS:", {t: len(v["rows"]) for t, v in prepared["tables"].items()})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Bronze Delta 적재 실행


# CELL ********************

bronze_result = sfxb_ingest(spark, prepared, output_prefix, namespace=table_namespace)
print({k: v for k, v in bronze_result.items() if k != "writes"})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. 적재 결과 검증


# CELL ********************

from pyspark.sql import functions as F
for table, count in bronze_result["row_counts"].items():
    name = sfxb_qualified_table(output_prefix + table, table_namespace)
    actual = spark.table(name).where(F.col("_batch_id") == batch_id).count()
    assert actual == count, (table, actual, count)
assert bronze_result["production_eligible"] is False
print("PASS: V10 Bronze COMPLETE", sum(bronze_result["row_counts"].values()), "rows (production_eligible=False)")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. 파이프라인 출력값


# CELL ********************

try:
    notebookutils.notebook.exit(batch_id)
except NameError:
    pass  # 로컬 실행


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

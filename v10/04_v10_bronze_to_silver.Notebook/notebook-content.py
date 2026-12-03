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

# # V10 Bronze → Silver (정제·표준화·episode·metrics)
# 입력은 COMPLETE인 `bronze_sfx_v10_*` Delta뿐입니다. Files를 다시 읽지 않습니다. 계산 함수는 fixed20 Silver와 같은 코드입니다.
# 
# V10은 판매·접촉 구간과 라벨이 manifest가 아니라 `rules.json`에 있어서, rules.json 원문을 이 노트북에 넣어 두고 실행할 때 그 sha256이 manifest의 `rule_hash`와 같은지 확인합니다.


# MARKDOWN ********************

# ## 1. 배치와 출력 설정


# PARAMETERS CELL ********************

batch_id = "09d73c25-63bb-4353-920e-c6ce0df08496"   # 300 제품. 1,000 제품은 "59c5a480-16a6-4c38-9a3f-a960276bb07a"
workspace_name = "cs-flow"
lakehouse_name = "csflow_lake01"
schema_name = "dbo"
input_prefix = "bronze_sfx_v10_"
output_prefix = "silver_sfx_v10_"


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

# ## 3. 내장 계약 (빌드 시점 고정, 실행 시 manifest hash와 대조)
# 300·1,000 두 delivery의 계약 파일과 rules.json은 바이트까지 같습니다(빌드할 때 확인).


# CELL ********************

computation_contract = {'band': 'rounded score >=60 HIGH; >=40 WATCH; else NORMAL; noneligible null',
 'basis': 'original code/aggregate.py and code/voc_rules.py; no code executed',
 'combined_quality': 'coverage.quality_ok AND complaints_complete AND episode_state_complete',
 'component_contribution': '100 * normalized * weight, retained even for LOW_SAMPLE',
 'components': {'growth': 'min(1,max(C-P,0)/max(P,5)/2); weight 0.25',
                'rate': 'min(1,((N+1)/(S+50))/0.10); weight 0.35',
                'repeat': '0 if M<3 else min(1,(M/C)/0.60); weight 0.20',
                'unresolved': 'U/C if C>0 else 0; weight 0.10',
                'volume': 'min(1,ln(1+C)/ln(51)); weight 0.10'},
 'contact_authority': 'complaint_contacts.time is synthetic occurred time; customer_messages.created_at is '
                      'matching corroboration',
 'daily': 'W episode starts by scope/product/KST(start_at) date/primary_issue; sparse nonzero groups only',
 'episode_boundary': 'anchor is first contact; next contact >= anchor+7 days starts new episode; not sliding '
                     'last-contact gap',
 'episode_history': 'use full input history before W/Wprev filter; start_at and first_team_ref from first '
                    'contact',
 'episode_key': ['customer_ref', 'product_ref', 'order_ref', 'primary_issue'],
 'episode_order': ['time ASC', 'source_event_sort_key ASC'],
 'joins': 'schema FKs plus ticket/order customer/product equality; contact->message on message_ref only',
 'label_eligibility': 'ticket.is_complaint=true; SYNTHETIC_EXPECTED/SYNTHETIC/synthetic_truth_v1; proposal '
                      'taxonomy only; no confidence threshold',
 'metrics': {'C': 'count W episode starts for product/scope',
             'K': 'distinct customers in W episodes',
             'M': 'largest primary_issue frequency in W episodes, else 0',
             'N': 'distinct W episode orders intersect sales set',
             'P': 'count Wprev episode starts for product/scope',
             'S': 'count qualifying sales orders per product, all teams',
             'U': 'unresolved W episodes',
             'excluded_count': 'source value 0; not evidence of complete real-world exclusion accounting',
             'growth': '(C-P)/P if P>0 else null',
             'outside_cohort': 'distinct W episode orders outside sales set',
             'raw_rate': 'N/S if S>0 else null',
             'smoothed_rate': '(N+1)/(S+50)',
             'top_issue': 'W frequency DESC, proposal code ASC; no events => null'},
 'not_input': 'all expectations/ files; source episode IDs are opaque and not output comparison keys',
 'rank': 'ELIGIBLE within scope: score DESC, C DESC, products.source_sort_key ASC; sequential rank starting '
         '1',
 'sales': 'distinct order_ref where PAID, not CANCELLED at A, paid_at in H; global per product, identical in '
          'every scope',
 'scope': 'episode first_team_ref IN scopes.team_refs; overlapping scopes are independent, never sum across '
          'scopes',
 'score': 'ELIGIBLE only: 100*sum(normalized*weight), ROUND_HALF_UP 6 digits; otherwise null',
 'status_precedence': ['not sales_complete => DATA_MISSING',
                       'not combined quality => QUALITY_BLOCKED',
                       'S<30 OR C<5 OR K<3 => LOW_SAMPLE',
                       'otherwise ELIGIBLE'],
 'top_n': 'rank <=10 within scope; noneligible omitted',
 'unresolved': 'any member ticket.status != RESOLVED OR any linked blocks_resolution followup status IN '
               '(OPEN,IN_PROGRESS)',
 'version': 'synthetic-scale-v10-v1',
 'windows_utc': {'H': ['2026-10-18T15:00:00+00:00', '2026-11-15T15:00:00Z'],
                 'W': ['2026-11-08T15:00:00+00:00', '2026-11-15T15:00:00Z'],
                 'Wprev': ['2026-11-01T15:00:00+00:00', '2026-11-08T15:00:00+00:00'],
                 'contacts_check': ['2026-10-25T15:00:00+00:00', '2026-11-15T15:00:00Z']}}
computation_sha256 = 'f0b877bbc594b9a1386f28d4c1ad651004b2f02146a5ce268f5b62e57ee47c2a'
schema_sha256 = '6410b6fa91c19e45e5be1a5164a97704f05d9fcbaa50b2bb55a8f319969e6087'
rule_hash = '5e635198ff7f7ed36d15fe0d1892a6273ecd85bdadb599a1bfdd3d5373839816'
# rules.json 원문 그대로 (바이트가 같아야 sha256이 rule_hash와 맞습니다)
rules_json = (
    '{"W_utc":["2026-11-08T15:00:00+00:00","2026-11-15T15:00:00Z"],"Wprev_utc":["2026-11-01T15:00:00+'
    '00:00","2026-11-08T15:00:00+00:00"],"boundaries":"Asia/Seoul midnight; [start,end); inputs retai'
    'n all original rows, no date truncation","comparison_contract_sha256":"398295f3b669963323d65c13c'
    'e692e69a30e9ed87a8c5fa136747bf58d42278f","completeness":"source generator-declared finite synthe'
    'tic population only; not external or operational coverage","computation_contract_sha256":"f0b877'
    'bbc594b9a1386f28d4c1ad651004b2f02146a5ce268f5b62e57ee47c2a","contacts_window_utc":["2026-10-25T1'
    '5:00:00+00:00","2026-11-15T15:00:00Z"],"expectations":"copy stored source outputs, preserving NU'
    'LL and numeric values; no episode, score, or rank engine","labels":{"human_verified":false,"mean'
    'ing":"generator-designed expectations; not AI predictions or human judgments","source":"SYNTHETI'
    'C","status":"SYNTHETIC_EXPECTED","taxonomy":["DELIVERY_DELAY","RETURN_PROCESS","REFUND_DELAY","D'
    'AMAGED","PAYMENT_ERROR","ACCOUNT_ERROR"],"taxonomy_status":"PROJECT_PROPOSED_NOT_APPROVED_OPERAT'
    'IONAL","version":"synthetic_truth_v1"},"privacy":"allowlist only; no text, names, user/actor IDs'
    ', contacts, account data, original IDs, keys, paths, SQL or notebooks","purpose":"SYNTHETIC_V10_'
    'SCALE_OFFLINE_VALIDATION","references":{"algorithm":"HMAC-SHA256","cross_join":"only inside this'
    ' delivery batch; not operational v5 or another batch","customer_key":"resolve to source customer'
    '_id before HMAC; never export original customer_key","entities":["product","customer","team","or'
    'der","ticket","message","contact","action","episode"],"input":"csflow-synthetic-fixed|v1|<batch_'
    'id>|<entity>|<source identity>","key":"fresh random 256-bit batch key retained outside delivery '
    'and Git","wire":"sfx1_<entity>_<64 lowercase hex>"},"sales":"distinct order_ref; payment_status='
    'PAID AND order_status!=CANCELLED AND paid_at in sales_window","sales_window_utc":["2026-10-18T15'
    ':00:00+00:00","2026-11-15T15:00:00Z"],"schema_contract_sha256":"6410b6fa91c19e45e5be1a5164a97704'
    'f05d9fcbaa50b2bb55a8f319969e6087","selection":{"complaint_contacts":"all original customer_conta'
    'cts; complaint-only subset","customer_messages":"role=CUSTOMER AND direction=IN; no fabricated v'
    'isibility","others":"all rows in named source table, allowlisted columns only"},"source_as_of":"'
    '2026-11-16T03:00:00Z","version":"synthetic-scale-v10-v1","window_end":"2026-11-15T15:00:00Z"}\n'
)
schema_contract = {"tables": []}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### products


# CELL ********************

schema_contract["tables"].append({'table': 'products',
 'group': 'analysis_input',
 'primary_key': ['product_ref'],
 'foreign_keys': [],
 'fields': [{'name': 'product_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'category', 'wire_type': 'string', 'nullable': False},
            {'name': 'active', 'wire_type': 'boolean', 'nullable': False},
            {'name': 'source_sort_key', 'wire_type': 'integer', 'nullable': False}]})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### customers


# CELL ********************

schema_contract["tables"].append({'table': 'customers',
 'group': 'analysis_input',
 'primary_key': ['customer_ref'],
 'foreign_keys': [],
 'fields': [{'name': 'customer_ref', 'wire_type': 'ref', 'nullable': False}]})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### teams


# CELL ********************

schema_contract["tables"].append({'table': 'teams',
 'group': 'analysis_input',
 'primary_key': ['team_ref'],
 'foreign_keys': [],
 'fields': [{'name': 'team_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'team_key', 'wire_type': 'string', 'nullable': False}]})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### scopes


# CELL ********************

schema_contract["tables"].append({'table': 'scopes',
 'group': 'analysis_input',
 'primary_key': ['scope_key'],
 'foreign_keys': [{'array': True, 'field': 'team_refs', 'target_field': 'team_ref', 'target_table': 'teams'}],
 'fields': [{'name': 'scope_key', 'wire_type': 'string', 'nullable': False},
            {'name': 'team_refs', 'wire_type': 'ref_array', 'nullable': False}]})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### orders


# CELL ********************

schema_contract["tables"].append({'table': 'orders',
 'group': 'analysis_input',
 'primary_key': ['order_ref'],
 'foreign_keys': [{'array': False,'field': 'customer_ref','target_field': 'customer_ref','target_table': 'customers'},
                  {'array': False,'field': 'product_ref','target_field': 'product_ref','target_table': 'products'}],
 'fields': [{'name': 'order_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'customer_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'product_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'quantity', 'wire_type': 'integer', 'nullable': False},
            {'name': 'amount', 'wire_type': 'decimal_2', 'nullable': False},
            {'name': 'payment_status', 'wire_type': 'string', 'nullable': False},
            {'name': 'order_status', 'wire_type': 'string', 'nullable': False},
            {'name': 'placed_at', 'wire_type': 'utc_timestamp', 'nullable': False},
            {'name': 'paid_at', 'wire_type': 'utc_timestamp', 'nullable': True}]})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### tickets


# CELL ********************

schema_contract["tables"].append({'table': 'tickets',
 'group': 'analysis_input',
 'primary_key': ['ticket_ref'],
 'foreign_keys': [{'array': False,'field': 'customer_ref','target_field': 'customer_ref','target_table': 'customers'},
                  {'array': False,'field': 'order_ref','target_field': 'order_ref','target_table': 'orders'},
                  {'array': False,'field': 'product_ref','target_field': 'product_ref','target_table': 'products'}],
 'fields': [{'name': 'ticket_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'customer_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'order_ref', 'wire_type': 'ref', 'nullable': True},
            {'name': 'product_ref', 'wire_type': 'ref', 'nullable': True},
            {'name': 'category', 'wire_type': 'string', 'nullable': False},
            {'name': 'status', 'wire_type': 'string', 'nullable': False},
            {'name': 'cycle_no', 'wire_type': 'integer', 'nullable': False},
            {'name': 'is_complaint', 'wire_type': 'boolean', 'nullable': False},
            {'name': 'primary_issue', 'wire_type': 'string', 'nullable': True},
            {'name': 'label_status', 'wire_type': 'string', 'nullable': False},
            {'name': 'voc_label_source', 'wire_type': 'string', 'nullable': False},
            {'name': 'voc_label_version', 'wire_type': 'string', 'nullable': False},
            {'name': 'human_verified', 'wire_type': 'boolean', 'nullable': False},
            {'name': 'complaint_first_at', 'wire_type': 'utc_timestamp', 'nullable': True},
            {'name': 'created_at', 'wire_type': 'utc_timestamp', 'nullable': False},
            {'name': 'resolved_at', 'wire_type': 'utc_timestamp', 'nullable': True}]})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### customer_messages


# CELL ********************

schema_contract["tables"].append({'table': 'customer_messages',
 'group': 'analysis_input',
 'primary_key': ['message_ref'],
 'foreign_keys': [{'array': False,'field': 'ticket_ref','target_field': 'ticket_ref','target_table': 'tickets'}],
 'fields': [{'name': 'message_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'ticket_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'cycle_no', 'wire_type': 'integer', 'nullable': False},
            {'name': 'role', 'wire_type': 'string', 'nullable': False},
            {'name': 'direction', 'wire_type': 'string', 'nullable': False},
            {'name': 'created_at', 'wire_type': 'utc_timestamp', 'nullable': False}]})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### complaint_contacts


# CELL ********************

schema_contract["tables"].append({'table': 'complaint_contacts',
 'group': 'analysis_input',
 'primary_key': ['contact_ref'],
 'foreign_keys': [{'array': False,
                   'field': 'message_ref',
                   'target_field': 'message_ref',
                   'target_table': 'customer_messages'},
                  {'array': False,
                   'field': 'ticket_ref',
                   'target_field': 'ticket_ref',
                   'target_table': 'tickets'},
                  {'array': False,
                   'field': 'customer_ref',
                   'target_field': 'customer_ref',
                   'target_table': 'customers'},
                  {'array': False,
                   'field': 'product_ref',
                   'target_field': 'product_ref',
                   'target_table': 'products'},
                  {'array': False,
                   'field': 'order_ref',
                   'target_field': 'order_ref',
                   'target_table': 'orders'},
                  {'array': False, 'field': 'team_ref', 'target_field': 'team_ref', 'target_table': 'teams'}],
 'fields': [{'name': 'contact_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'message_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'ticket_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'customer_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'product_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'order_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'team_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'primary_issue', 'wire_type': 'string', 'nullable': False},
            {'name': 'time', 'wire_type': 'utc_timestamp', 'nullable': False},
            {'name': 'source_event_sort_key', 'wire_type': 'integer', 'nullable': False}]})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### followup_actions


# CELL ********************

schema_contract["tables"].append({'table': 'followup_actions',
 'group': 'analysis_input',
 'primary_key': ['action_ref'],
 'foreign_keys': [{'array': False,
                   'field': 'ticket_ref',
                   'target_field': 'ticket_ref',
                   'target_table': 'tickets'},
                  {'array': False,
                   'field': 'product_ref',
                   'target_field': 'product_ref',
                   'target_table': 'products'},
                  {'array': False,
                   'field': 'owner_team_ref',
                   'target_field': 'team_ref',
                   'target_table': 'teams'}],
 'fields': [{'name': 'action_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'ticket_ref', 'wire_type': 'ref', 'nullable': True},
            {'name': 'product_ref', 'wire_type': 'ref', 'nullable': True},
            {'name': 'cycle_no', 'wire_type': 'integer', 'nullable': True},
            {'name': 'owner_team_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'kind', 'wire_type': 'string', 'nullable': False},
            {'name': 'status', 'wire_type': 'string', 'nullable': False},
            {'name': 'blocks_resolution', 'wire_type': 'boolean', 'nullable': False},
            {'name': 'due_at', 'wire_type': 'utc_timestamp', 'nullable': True},
            {'name': 'completed_at', 'wire_type': 'utc_timestamp', 'nullable': True}]})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### coverage


# CELL ********************

schema_contract["tables"].append({'table': 'coverage',
 'group': 'analysis_input',
 'primary_key': ['product_ref'],
 'foreign_keys': [{'array': False,
                   'field': 'product_ref',
                   'target_field': 'product_ref',
                   'target_table': 'products'}],
 'fields': [{'name': 'product_ref', 'wire_type': 'ref', 'nullable': False},
            {'name': 'sales_complete', 'wire_type': 'boolean', 'nullable': False},
            {'name': 'complaints_complete', 'wire_type': 'boolean', 'nullable': False},
            {'name': 'episode_state_complete', 'wire_type': 'boolean', 'nullable': False},
            {'name': 'quality_ok', 'wire_type': 'boolean', 'nullable': False},
            {'name': 'source_as_of', 'wire_type': 'utc_timestamp', 'nullable': False},
            {'name': 'history_start', 'wire_type': 'utc_timestamp', 'nullable': False}]})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 내장 계약 자체의 hash
# 위 계약을 노트북에서 고치면 아래 hash와 어긋나 실행이 멈춥니다.


# CELL ********************

embedded_schema_sha256 = '14a44bac8c89c75fae3d74d772e878b6d3f3dea7e9e906d83098de40ffe60bcf'
embedded_computation_sha256 = '3bc42343fb427d3b4329ce1698f9204ad8f3703809cbbd329312dc4af008cb74'


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. 공통 검사 함수 정의


# MARKDOWN ********************

# ### sfx_bronze: 공통 라이브러리와 상수


# CELL ********************

import hashlib as sfxb_hashlib
import json as sfxb_json
import re as sfxb_re
sfxb_DEFAULT_NAMESPACE = ('cs-flow', 'csflow_lake01', 'dbo')
sfxb_REF_PATTERN = 'sfx1_(?:product|customer|team|order|ticket|message|contact|action|episode)_[0-9a-f]{64}'
sfxb_TS_PATTERN = '\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}(?:\\.\\d{1,6})?(?:Z|[+-]\\d{2}:\\d{2})'
sfxb_V10_VERSION = 'synthetic-scale-v10-v1'
sfxb_V10_PURPOSE = 'SYNTHETIC_V10_SCALE_OFFLINE_VALIDATION'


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

# ### sfxb_embedded_digest
# 내장 계약 객체의 정규화 JSON hash입니다.


# CELL ********************

def sfxb_embedded_digest(value):
    """Hash of an embedded contract OBJECT (canonical JSON), not of the original file bytes."""
    return sfxb_sha(sfxb_canonical(value).encode('utf-8'))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxb_check_embedded
# 내장 계약 객체를 다시 hash해 노트북에서 손댄 계약을 잡아냅니다(원본 바이트 hash와 별개).


# CELL ********************

def sfxb_check_embedded(value, digest, name):
    """Fail when a notebook's embedded contract was edited without rebuilding it from the bundle."""
    if digest is None:
        raise ValueError('EMBEDDED_CONTRACT_DIGEST_MISSING: ' + name)
    if sfxb_embedded_digest(value) != digest:
        raise ValueError('EMBEDDED_CONTRACT_EDITED: ' + name + ' (rebuild the notebook from the bundle)')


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

# ## 5. Silver 정제·episode·metrics 함수 정의


# MARKDOWN ********************

# ### sfx_silver: 공통 라이브러리와 상수


# CELL ********************

import json as sfxs_json
import re as sfxs_re
from datetime import datetime as sfxs_datetime, timedelta as sfxs_timedelta, timezone as sfxs_timezone
from decimal import Decimal as sfxs_Decimal
sfxs_DEFAULT_NAMESPACE = ('cs-flow', 'csflow_lake01', 'dbo')
sfxs_SUPPORTED_PURPOSE = 'SYNTHETIC_FIXED_AS_OF_VALIDATION'
sfxs_SUPPORTED_PURPOSES = (sfxs_SUPPORTED_PURPOSE, sfxb_V10_PURPOSE)
sfxs_KST = sfxs_timezone(sfxs_timedelta(hours=9))
sfxs_PROMOTION_BLOCKERS = ['DATA_ORIGIN_SYNTHETIC',
     'LABELS_SYNTHETIC_EXPECTED_NOT_HUMAN_VERIFIED',
     'TAXONOMY_PROJECT_PROPOSED_NOT_APPROVED',
     'NO_OPERATIONAL_FIRST_TEAM_LEDGER',
     'NOT_JOIN_COMPATIBLE_WITH_OPERATIONAL_V5']
sfxs_UNRESOLVED_FOLLOWUP = ('OPEN', 'IN_PROGRESS')


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_utc
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxs_utc(value):
    if isinstance(value, str):
        value = sfxs_datetime.fromisoformat(value.replace('Z', '+00:00'))
    if value.tzinfo is None:
        raise ValueError('Timezone required')
    return value.astimezone(sfxs_timezone.utc)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_iso
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxs_iso(value):
    return value.astimezone(sfxs_timezone.utc).isoformat(timespec='microseconds').replace('+00:00',
         'Z')


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_windows
# A의 KST 날짜 자정에서 T/W/Wprev/H를 구하고 UTC로 반환합니다.


# CELL ********************

def sfxs_windows(source_as_of):
    """A -> T (KST midnight of A's KST date). W/Wprev/H/contact windows, half-open, UTC."""
    a = sfxs_utc(source_as_of)
    t = a.astimezone(sfxs_KST).replace(hour=0,
         minute=0,
         second=0,
         microsecond=0).astimezone(sfxs_timezone.utc)
    day = sfxs_timedelta(days=1)
    return {'A': a,
         'T': t,
         'W': (t - 7 * day,
             t),
         'Wprev': (t - 14 * day,
             t - 7 * day),
         'H': (t - 28 * day,
             t),
         'contacts_check': (t - 21 * day,
             t)}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_in_window
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxs_in_window(value, bounds):
    return value is not None and bounds[0] <= value < bounds[1]


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_check_windows
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxs_check_windows(bounds, manifest, computation):
    declared = dict(computation['windows_utc'])
    declared['contacts_check'] = manifest['analysis_windows']['contacts_21d_utc']
    if manifest['analysis_windows']['sales_28d_utc'] != declared['H']:
        raise ValueError('MANIFEST_SALES_WINDOW_MISMATCH')
    for name, pair in declared.items():
        if [sfxs_utc(v) for v in pair] != list(bounds[name]):
            raise ValueError('WINDOW_MISMATCH: ' + name)
    if sfxs_utc(manifest['window_end']) != bounds['T']:
        raise ValueError('WINDOW_END_MISMATCH')


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_type_rows
# UTC Timestamp·Decimal(2자리) 변환, 실패 행은 격리합니다.


# CELL ********************

def sfxs_type_rows(tables, reject):
    """Wire -> typed values. Timestamps become aware UTC datetimes, decimal_2 becomes Decimal."""
    out = {}
    for table, item in tables.items():
        typed = []
        for raw in item['rows']:
            row = dict(raw)
            try:
                for field in item['schema']['fields']:
                    value = row[field['name']]
                    if value is None:
                        continue
                    if field['wire_type'] == 'utc_timestamp':
                        row[field['name']] = sfxs_utc(value)
                    elif field['wire_type'] == 'decimal_2':
                        number = sfxs_Decimal(value)
                        if not number.is_finite() or number != number.quantize(sfxs_Decimal('0.01')):
                            raise ValueError('decimal_2')
                        row[field['name']] = number.quantize(sfxs_Decimal('0.01'))
                    elif field['wire_type'] == 'ref_array':
                        row[field['name']] = list(value)
                typed.append(row)
            except (ValueError, TypeError, ArithmeticError):
                reject(table, raw, 'TYPE_CAST_FAILED')
        out[table] = typed
    return out


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_filter_references
# 참조 무결성 검사: 원천 행 격리에 따른 하위 참조 누락까지 반복 확인합니다.


# CELL ********************

def sfxs_filter_references(tables, out, reject):
    """Declared FKs (scalar and array), repeated until downstream removals are stable."""
    while True:
        removed = False
        for table, item in tables.items():
            fks = item['schema']['foreign_keys']
            targets = [{r[fk['target_field']] for r in out[fk['target_table']]} for fk in fks]
            keep = []
            for row in out[table]:
                missing = None
                for fk, target in zip(fks, targets):
                    values = row[fk['field']] if fk['array'] else [row[fk['field']]]
                    if any((v is not None and v not in target for v in values or [])):
                        missing = fk['field']
                        break
                if missing:
                    reject(table, row, 'REFERENCE_MISSING:' + missing)
                    removed = True
                else:
                    keep.append(row)
            out[table] = keep
        if not removed:
            return


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_conform_orders
# 주문 시각 검증과 H 구간 PAID·비취소 판매 cohort(상품별 전역)를 표시합니다.


# CELL ********************

def sfxs_conform_orders(out, bounds, reject):
    """Order clocks and the global per-product sales cohort (H, PAID, not CANCELLED at A)."""
    for row in out['orders']:
        reasons = []
        if row['payment_status'] == 'PAID' and row['paid_at'] is None:
            reasons.append('PAID_AT_MISSING')
        if row['paid_at'] is not None and (row['placed_at'] > row['paid_at'] or row['paid_at'] > bounds['A']):
            reasons.append('ORDER_TIME_INVALID')
        if row['placed_at'] > bounds['A']:
            reasons.append('ORDER_AFTER_SNAPSHOT')
        row['is_sales_in_h'] = not reasons and row['payment_status'] == 'PAID' and (row['order_status'] != 'CANCELLED') and sfxs_in_window(row['paid_at'],
             bounds['H'])
        row['dq_reasons'] = reasons
        for reason in reasons:
            reject('orders', row, reason)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_conform_tickets
# 티켓-주문 고객/상품 복합 대조와 합성 라벨 계보(synthetic_truth_v1)를 확인합니다.


# CELL ********************

def sfxs_conform_tickets(out, labels, reject):
    """Ticket/order composite ownership and synthetic label eligibility (no confidence threshold)."""
    orders = {r['order_ref']: r for r in out['orders']}
    for row in out['tickets']:
        reasons = []
        order = orders.get(row['order_ref'])
        if row['order_ref'] is not None and order is not None:
            if order['customer_ref'] != row['customer_ref']:
                reasons.append('TICKET_ORDER_CUSTOMER_MISMATCH')
            if row['product_ref'] is not None and order['product_ref'] != row['product_ref']:
                reasons.append('TICKET_ORDER_PRODUCT_MISMATCH')
        if (row['label_status'],
             row['voc_label_source'],
             row['voc_label_version']) != (labels['status'],
             labels['source'],
             labels['version']) or row['human_verified'] is not labels['human_verified']:
            reasons.append('LABEL_LINEAGE_UNEXPECTED')
        if row['is_complaint'] is True:
            if row['primary_issue'] not in labels['taxonomy']:
                reasons.append('PRIMARY_ISSUE_OUTSIDE_PROPOSAL')
            if row['order_ref'] is None or row['product_ref'] is None:
                reasons.append('COMPLAINT_ORDER_LINK_MISSING')
        row['dq_reasons'] = reasons
        row['complaint_eligible'] = row['is_complaint'] is True and (not reasons)
        for reason in reasons:
            reject('tickets', row, reason)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_conform_contacts
# 접촉→메시지는 message_ref로만 JOIN하고 시각·티켓 소유권 일치를 확인합니다.


# CELL ********************

def sfxs_conform_contacts(out, bounds, reject):
    """Contact -> message (message_ref only) and contact -> ticket ownership checks."""
    tickets = {r['ticket_ref']: r for r in out['tickets']}
    messages = {r['message_ref']: r for r in out['customer_messages']}
    for row in out['customer_messages']:
        if (row['role'], row['direction']) != ('CUSTOMER', 'IN'):
            reject('customer_messages', row, 'MESSAGE_SELECTION_UNEXPECTED')
    contacts = []
    for row in out['complaint_contacts']:
        reasons = []
        ticket, message = (tickets[row['ticket_ref']], messages[row['message_ref']])
        if message['ticket_ref'] != row['ticket_ref']:
            reasons.append('CONTACT_MESSAGE_TICKET_MISMATCH')
        if message['created_at'] != row['time']:
            reasons.append('CONTACT_MESSAGE_TIME_MISMATCH')
        if (message['role'], message['direction']) != ('CUSTOMER', 'IN'):
            reasons.append('CONTACT_MESSAGE_SELECTION_UNEXPECTED')
        for field in ('customer_ref', 'order_ref', 'product_ref', 'primary_issue'):
            if row[field] != ticket[field]:
                reasons.append('CONTACT_TICKET_MISMATCH:' + field)
        if not ticket['complaint_eligible']:
            reasons.append('TICKET_NOT_COMPLAINT_ELIGIBLE')
        if row['time'] >= bounds['A']:
            reasons.append('CONTACT_AFTER_SNAPSHOT')
        row['dq_reasons'] = reasons
        row['episode_eligible'] = not reasons
        for reason in reasons:
            reject('complaint_contacts', row, reason)
        if not reasons:
            contacts.append(row)
    return contacts


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_build_episodes
# 고객/상품/주문/주유형 키, 첫 접촉 +7일 미만 고정 anchor episode. 미해결은 티켓 상태와 차단 후속으로 판정합니다.


# CELL ********************

def sfxs_build_episodes(contacts, out, bounds):
    """Fixed-anchor 7-day episodes over the full history, then W/Wprev flags on start_at."""
    tickets = {r['ticket_ref']: r for r in out['tickets']}
    blocking = {}
    for action in out['followup_actions']:
        if action['ticket_ref'] is not None and action['blocks_resolution'] and (action['status'] in sfxs_UNRESOLVED_FOLLOWUP):
            blocking[action['ticket_ref']] = True
    groups = {}
    for row in contacts:
        key = (row['customer_ref'], row['product_ref'], row['order_ref'], row['primary_issue'])
        groups.setdefault(key, []).append(row)
    episodes = []
    for key in sorted(groups):
        current = None
        for row in sorted(groups[key], key=lambda r: (r['time'], r['source_event_sort_key'])):
            if current is None or row['time'] >= current['start_at'] + sfxs_timedelta(days=7):
                current = {'customer_ref': key[0],
                     'product_ref': key[1],
                     'order_ref': key[2],
                     'primary_issue': key[3],
                     'start_at': row['time'],
                     'last_contact_at': row['time'],
                     'first_team_ref': row['team_ref'],
                     'first_contact_ref': row['contact_ref'],
                     'ticket_refs': [],
                     'contact_refs': []}
                episodes.append(current)
            current['last_contact_at'] = row['time']
            current['contact_refs'].append(row['contact_ref'])
            if row['ticket_ref'] not in current['ticket_refs']:
                current['ticket_refs'].append(row['ticket_ref'])
    for ep in episodes:
        ep['unresolved'] = any((tickets[t]['status'] != 'RESOLVED' or blocking.get(t) for t in ep['ticket_refs']))
        ep['starts_in_w'] = sfxs_in_window(ep['start_at'], bounds['W'])
        ep['starts_in_wprev'] = sfxs_in_window(ep['start_at'], bounds['Wprev'])
        ep['start_day_kst'] = ep['start_at'].astimezone(sfxs_KST).date().isoformat()
        anchor = sfxb_canonical([ep['customer_ref'],
                 ep['product_ref'],
                 ep['order_ref'],
                 ep['primary_issue'],
                 sfxs_iso(ep['start_at'])])
        ep['episode_key'] = sfxb_sha(anchor.encode())
        ep['contact_count'] = len(ep['contact_refs'])
    return episodes


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_product_quality
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxs_product_quality(products, coverage, attributions, input_tickets):
    """Per-product data quality: coverage flags AND nothing excluded for that product (spec p.19).

    A quarantined row counts against the product it names; a row that names no product (a reference
    table, or a row whose product link is what failed) counts against every product, which is the
    fail-closed reading.
    """
    ticket_product = {t['ticket_ref']: t.get('product_ref') for t in input_tickets}
    per_product, global_reasons = ({}, [])
    for table, row, reason in attributions:
        ref = row.get('product_ref')
        if ref is None and table == 'customer_messages':
            ref = ticket_product.get(row.get('ticket_ref'))
        (per_product.setdefault(ref, []) if ref is not None else global_reasons).append(reason)
    quality = []
    for product in products:
        ref = product['product_ref']
        reasons = per_product.get(ref, []) + global_reasons
        cov = coverage.get(ref)
        coverage_ok = bool(cov and cov['quality_ok'] and cov['complaints_complete'] and cov['episode_state_complete'])
        quality.append({'product_ref': ref,
                 'coverage_quality_ok': coverage_ok,
                 'excluded_count': len(reasons),
                 'excluded_reason_codes': sorted({r.split(':')[0] for r in reasons}),
                 'quality_ok': coverage_ok and (not reasons)})
    return quality


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_build_metrics
# scope×상품 C/P/S/N/M/U/K. scope끼리 합산하지 않고 S는 팀과 무관한 상품별 전역 값입니다.


# CELL ********************

def sfxs_build_metrics(episodes, out, quality):
    """C/P/S/N/M/U/K per scope x product. S is global per product; scopes are never summed."""
    sales = {}
    for order in out['orders']:
        if order['is_sales_in_h']:
            sales.setdefault(order['product_ref'], set()).add(order['order_ref'])
    coverage = {r['product_ref']: r for r in out['coverage']}
    quality_by_product = {q['product_ref']: q for q in quality}
    metrics = []
    for scope in sorted(out['scopes'], key=lambda s: s['scope_key']):
        teams = set(scope['team_refs'])
        scoped = {}
        for e in episodes:
            if e['first_team_ref'] in teams:
                scoped.setdefault(e['product_ref'], []).append(e)
        for product in sorted(out['products'], key=lambda p: p['source_sort_key']):
            ref = product['product_ref']
            w = [e for e in scoped.get(ref, []) if e['starts_in_w']]
            wprev = [e for e in scoped.get(ref, []) if e['starts_in_wprev']]
            product_sales = sales.get(ref, set())
            freq = {}
            for e in w:
                freq[e['primary_issue']] = freq.get(e['primary_issue'], 0) + 1
            cov = coverage.get(ref)
            orders_w = {e['order_ref'] for e in w}
            metrics.append({'scope_key': scope['scope_key'],
                     'product_ref': ref,
                     'C': len(w),
                     'P': len(wprev),
                     'S': len(product_sales),
                     'N': len(orders_w & product_sales),
                     'M': max(freq.values(),
                         default=0),
                     'U': sum((1 for e in w if e['unresolved'])),
                     'K': len({e['customer_ref'] for e in w}),
                     'outside_cohort': len(orders_w - product_sales),
                     'top_issue': min(freq,
                         key=lambda k: (-freq[k],
                             k)) if freq else None,
                     'sales_complete': bool(cov and cov['sales_complete']),
                     'quality_ok': bool(quality_by_product[ref]['quality_ok'])})
    return metrics


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_transform
# 계산 단계를 순서대로 호출합니다. 결과는 항상 production_promotion=BLOCKED입니다.


# CELL ********************

def sfxs_transform(prepared):
    """Pure-Python Silver transform over validated Bronze rows (identical logic in Fabric)."""
    manifest, computation = (prepared['manifest'], prepared['computation'])
    if manifest['purpose'] not in sfxs_SUPPORTED_PURPOSES:
        raise ValueError('UNSUPPORTED_PURPOSE')
    bounds = sfxs_windows(manifest['source_as_of'])
    sfxs_check_windows(bounds, manifest, computation)
    tables = prepared['tables']
    quarantine = []
    attributions = []

    def reject(table, row, reason):
        keys = tables[table]['schema']['primary_key']
        quarantine.append({'source_table': table,
                 'source_pk': sfxb_canonical([row.get(k) for k in keys]),
                 'reason_code': reason})
        attributions.append((table, row, reason))
    out = sfxs_type_rows(tables, reject)
    sfxs_filter_references(tables, out, reject)
    sfxs_conform_orders(out, bounds, reject)
    sfxs_conform_tickets(out, manifest['labels'], reject)
    contacts = sfxs_conform_contacts(out, bounds, reject)
    episodes = sfxs_build_episodes(contacts, out, bounds)
    quality = sfxs_product_quality(out['products'],
         {r['product_ref']: r for r in out['coverage']},
         attributions,
         tables['tickets']['rows'])
    metrics = sfxs_build_metrics(episodes, out, quality)
    coverage_ok = all((r['sales_complete'] and r['complaints_complete'] and r['episode_state_complete'] for r in out['coverage']))
    return {'tables': out,
         'quarantine': quarantine,
         'episodes': episodes,
         'metrics': metrics,
         'product_quality': quality,
         'windows': {k: sfxs_iso(v) if isinstance(v,
                 sfxs_datetime) else [sfxs_iso(x) for x in v] for k,
             v in bounds.items()},
         'summary': {'silver_status': 'COMPLETE_SYNTHETIC_VALIDATION',
             'production_promotion': 'BLOCKED',
             'promotion_blockers': sfxs_PROMOTION_BLOCKERS,
             'publish_eligible': False,
             'data_origin': 'SYNTHETIC',
             'coverage_scope': manifest['completeness']['scope'],
             'synthetic_population_complete': coverage_ok,
             'row_counts': {t: len(r) for t,
                 r in out.items()},
             'quarantine_count': len(quarantine),
             'eligible_contacts': len(contacts),
             'quality_blocked_products': sorted((q['product_ref'] for q in quality if not q['quality_ok'])),
             'excluded_rows_by_product': {q['product_ref']: q['excluded_count'] for q in quality if q['excluded_count']},
             'episode_count': len(episodes),
             'metric_rows': len(metrics),
             'w_episode_count': sum((e['starts_in_w'] for e in episodes))}}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_result_rows
# 비교 계약 형태로 행을 만듭니다. Decimal은 지수 표기 없는 문자열입니다.


# CELL ********************

def sfxs_result_rows(result):
    """Rows in comparison-contract shape (episodes.jsonl / metrics.jsonl); no episode_ref."""
    episodes = [{'customer_ref': e['customer_ref'],
             'product_ref': e['product_ref'],
             'order_ref': e['order_ref'],
             'first_team_ref': e['first_team_ref'],
             'primary_issue': e['primary_issue'],
             'start_at': sfxs_iso(e['start_at']),
             'ticket_refs': sorted(e['ticket_refs']),
             'contact_refs': sorted(e['contact_refs']),
             'unresolved': e['unresolved']} for e in result['episodes']]
    metrics = [{k: m[k] for k in ('scope_key',
                 'product_ref',
                 'C',
                 'P',
                 'S',
                 'N',
                 'M',
                 'U',
                 'K',
                 'sales_complete',
                 'quality_ok')} for m in result['metrics']]
    return {'episodes.jsonl': episodes, 'metrics.jsonl': metrics}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_read_bronze
# COMPLETE인 bronze_sfx_v10_만 읽고 manifest·내장 계약·rules.json hash, 행수, 타입, PK를 재확인합니다.


# CELL ********************

def sfxs_read_bronze(spark,
     batch_id,
     schema_contract,
     schema_sha256,
     computation,
     computation_sha256,
     prefix='bronze_sfx_',
     namespace=sfxs_DEFAULT_NAMESPACE,
     embedded_schema_sha256=None,
     embedded_computation_sha256=None,
     rules_json=None):
    """Read only a COMPLETE synthetic Bronze batch; re-check hashes, counts, wire types.

    V10 keeps windows and labels in rules.json, which Bronze does not store: pass the
    exact rules.json text as rules_json. Its sha256 must equal the manifest rule_hash.
    """
    from pyspark.sql import functions as F
    sfxb_check_embedded(schema_contract, embedded_schema_sha256, 'schema_contract')
    sfxb_check_embedded(computation, embedded_computation_sha256, 'computation_contract')
    batches = spark.table(sfxb_qualified_table(prefix + 'batches',
             namespace)).where((F.col('_batch_id') == batch_id) & (F.col('status') == 'COMPLETE')).collect()
    if len(batches) != 1:
        raise ValueError('Expected exactly one COMPLETE synthetic Bronze batch')
    marker = batches[0]
    if marker['production_eligible'] is not False or marker['_data_origin'] != 'SYNTHETIC':
        raise ValueError('BRONZE_MARKER_UNEXPECTED')
    digest = marker['_manifest_sha256']
    claims = spark.table(sfxb_qualified_table(prefix + 'manifests',
             namespace)).where((F.col('_batch_id') == batch_id) & (F.col('_manifest_sha256') == digest)).collect()
    if len(claims) != 1 or sfxb_sha(claims[0]['manifest_json'].encode('utf-8')) != digest:
        raise ValueError('BRONZE_MANIFEST_HASH_MISMATCH')
    manifest = sfxb_strict_json(claims[0]['manifest_json'].encode('utf-8'))
    if manifest['purpose'] == sfxb_V10_PURPOSE:
        if rules_json is None or sfxb_sha(rules_json.encode('utf-8')) != manifest['rule_hash']:
            raise ValueError('V10_RULES_JSON_REQUIRED: exact rules.json bytes matching manifest rule_hash')
        manifest = sfxb_manifest_view(manifest, sfxb_strict_json(rules_json.encode('utf-8')))
    if manifest['export_batch_id'] != batch_id:
        raise ValueError('BRONZE_MANIFEST_BATCH_MISMATCH')
    if manifest['files']['schema_contract.json']['sha256'] != schema_sha256 or marker['schema_sha256'] != schema_sha256:
        raise ValueError('UNSUPPORTED_SCHEMA_HASH: rebuild notebook for the new contract')
    if manifest['files']['computation_contract.json']['sha256'] != computation_sha256:
        raise ValueError('UNSUPPORTED_COMPUTATION_CONTRACT_HASH')
    if marker['rule_hash'] != manifest['rule_hash']:
        raise ValueError('RULE_HASH_MISMATCH')
    counts = sfxs_json.loads(marker['row_counts_json'])
    tables = {}
    for spec in schema_contract['tables']:
        if spec['group'] != 'analysis_input':
            continue
        frame = spark.table(sfxb_qualified_table(prefix + spec['table'],
                 namespace)).where((F.col('_batch_id') == batch_id) & (F.col('_manifest_sha256') == digest))
        expected = sfxb_spark_schema(spec)
        actual = {f.name: f.dataType.simpleString() for f in frame.schema.fields}
        for field in expected.fields:
            if actual.get(field.name) != field.dataType.simpleString():
                raise ValueError('BRONZE_TYPE_MISMATCH: ' + spec['table'] + '.' + field.name)
        rows = [r.asDict(recursive=True) for r in frame.select(*expected.fieldNames()).collect()]
        if len(rows) != counts[spec['table']] or len(rows) != manifest['output_counts'][spec['table']]:
            raise ValueError('BRONZE_ROW_COUNT_MISMATCH: ' + spec['table'])
        keys = set()
        for row in rows:
            for field in spec['fields']:
                error = sfxb_check_wire(row[field['name']], field)
                if error:
                    raise ValueError(error + ': ' + spec['table'] + '.' + field['name'])
            key = tuple((row[k] for k in spec['primary_key']))
            if key in keys:
                raise ValueError('BRONZE_DUPLICATE_PRIMARY_KEY: ' + spec['table'])
            keys.add(key)
        tables[spec['table']] = {'schema': spec, 'rows': rows}
    return {'batch_id': batch_id,
         'manifest': manifest,
         'manifest_sha256': digest,
         'rule_hash': manifest['rule_hash'],
         'computation': computation,
         'tables': tables}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxs_ingest
# run(또는 batch) 단위 불변 Delta 저장 함수 정의입니다. 저장 → readback → COMPLETE 표시 순서입니다.


# CELL ********************

def sfxs_ingest(spark,
     prepared,
     prefix='silver_sfx_',
     namespace=sfxs_DEFAULT_NAMESPACE,
     code_hash=None,
     result=None):
    """Run-keyed immutable Delta write of the Silver result; COMPLETE marker written last.

    result: transform(prepared) already computed in this session (no second transform).
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType, StructField, StringType, BooleanType, LongType, TimestampType, DecimalType, ArrayType
    if not sfxs_re.fullmatch('silver_sfx_[a-z0-9_]*', prefix):
        raise ValueError('Synthetic Silver tables must use the silver_sfx_ prefix')
    result = sfxs_transform(prepared) if result is None else result
    code_hash = code_hash or globals().get('__implementation_sha256__') or 'local'
    run = sfxb_sha((prepared['manifest_sha256'] + prepared['rule_hash'] + code_hash).encode())
    meta = {'_batch_id': prepared['batch_id'],
         '_manifest_sha256': prepared['manifest_sha256'],
         '_rule_hash': prepared['rule_hash'],
         '_run_id': run,
         '_data_origin': 'SYNTHETIC'}
    meta_fields = [StructField(k, StringType(), False) for k in meta]

    def write(name, rows, fields):
        full = sfxb_qualified_table(prefix + name, namespace)
        frame = spark.createDataFrame([dict(r,
                     **meta) for r in rows],
             StructType(fields + meta_fields))
        if spark.catalog.tableExists(full):
            old = spark.table(full)
            if old.schema.simpleString() != frame.schema.simpleString():
                raise ValueError('SCHEMA_CONFLICT: ' + full)
            old = old.where(F.col('_run_id') == run)
            if old.limit(1).count():
                if old.exceptAll(frame).limit(1).count() or frame.exceptAll(old).limit(1).count():
                    raise ValueError('IMMUTABLE_RUN_CONFLICT: ' + full)
                return
        frame.write.format('delta').mode('append').saveAsTable(full)
        check = spark.table(full).where(F.col('_run_id') == run)
        if check.exceptAll(frame).limit(1).count() or frame.exceptAll(check).limit(1).count():
            raise ValueError('READBACK_FAILED: ' + full)
    types = {'boolean': BooleanType(),
         'integer': LongType(),
         'utc_timestamp': TimestampType(),
         'decimal_2': DecimalType(18,
             2),
         'ref_array': ArrayType(StringType(),
             False)}
    dq = [StructField('dq_reasons', ArrayType(StringType(), False), False)]
    extra = {'orders': [StructField('is_sales_in_h',
                 BooleanType(),
                 False)] + dq,
         'tickets': [StructField('complaint_eligible',
                 BooleanType(),
                 False)] + dq,
         'complaint_contacts': [StructField('episode_eligible',
                 BooleanType(),
                 False)] + dq}
    for table, rows in result['tables'].items():
        spec = prepared['tables'][table]['schema']
        fields = [StructField(f['name'],
                 types.get(f['wire_type'],
                     StringType()),
                 f['nullable']) for f in spec['fields']]
        write(table, rows, fields + extra.get(table, []))
    write('quarantine',
         result['quarantine'],
         [StructField(n,
                 StringType(),
                 False) for n in ('source_table',
                 'source_pk',
                 'reason_code')])
    s, ts, i, b = (StringType(), TimestampType(), LongType(), BooleanType())
    write('complaint_episodes',
         result['episodes'],
         [StructField(n,
                 t,
                 nl) for n,
             t,
             nl in [('episode_key',
                     s,
                     False),
                 ('customer_ref',
                     s,
                     False),
                 ('product_ref',
                     s,
                     False),
                 ('order_ref',
                     s,
                     False),
                 ('primary_issue',
                     s,
                     False),
                 ('start_at',
                     ts,
                     False),
                 ('last_contact_at',
                     ts,
                     False),
                 ('first_team_ref',
                     s,
                     False),
                 ('first_contact_ref',
                     s,
                     False),
                 ('ticket_refs',
                     ArrayType(s,
                         False),
                     False),
                 ('contact_refs',
                     ArrayType(s,
                         False),
                     False),
                 ('contact_count',
                     i,
                     False),
                 ('unresolved',
                     b,
                     False),
                 ('starts_in_w',
                     b,
                     False),
                 ('starts_in_wprev',
                     b,
                     False),
                 ('start_day_kst',
                     s,
                     False)]])
    write('product_quality',
         result['product_quality'],
         [StructField(n,
                 t,
                 nl) for n,
             t,
             nl in [('product_ref',
                     s,
                     False),
                 ('coverage_quality_ok',
                     b,
                     False),
                 ('excluded_count',
                     i,
                     False),
                 ('excluded_reason_codes',
                     ArrayType(s,
                         False),
                     False),
                 ('quality_ok',
                     b,
                     False)]])
    write('voc_metrics',
         result['metrics'],
         [StructField(n,
                 t,
                 nl) for n,
             t,
             nl in [('scope_key',
                     s,
                     False),
                 ('product_ref',
                     s,
                     False),
                 ('C',
                     i,
                     False),
                 ('P',
                     i,
                     False),
                 ('S',
                     i,
                     False),
                 ('N',
                     i,
                     False),
                 ('M',
                     i,
                     False),
                 ('U',
                     i,
                     False),
                 ('K',
                     i,
                     False),
                 ('outside_cohort',
                     i,
                     False),
                 ('top_issue',
                     s,
                     True),
                 ('sales_complete',
                     b,
                     False),
                 ('quality_ok',
                     b,
                     False)]])
    summary = dict(result['summary'], windows=result['windows'])
    write('runs',
         [{'status': 'COMPLETE_SYNTHETIC_VALIDATION',
                 'production_promotion': 'BLOCKED',
                 'publish_eligible': False,
                 'summary_json': sfxb_canonical(summary)}],
         [StructField('status',
                 s,
                 False),
             StructField('production_promotion',
                 s,
                 False),
             StructField('publish_eligible',
                 b,
                 False),
             StructField('summary_json',
                 s,
                 False)])
    return dict(summary, run_id=run, status='COMPLETE_SYNTHETIC_VALIDATION')


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. COMPLETE Bronze 읽기와 검증 실행 (쓰기 없음)


# CELL ********************

spark.conf.set("spark.sql.session.timeZone", "UTC")
table_namespace = (workspace_name, lakehouse_name, schema_name)
assert sfxb_sha(rules_json.encode("utf-8")) == rule_hash, "내장 rules.json이 바뀜"
prepared = sfxs_read_bronze(spark, batch_id, schema_contract, schema_sha256, computation_contract,computation_sha256, input_prefix, table_namespace,embedded_schema_sha256, embedded_computation_sha256, rules_json)
assert prepared["rule_hash"] == rule_hash
print("Bronze 입력 검증 완료:", {t: len(v["rows"]) for t, v in prepared["tables"].items()})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. 정제 계산 (메모리)


# CELL ********************

preview = sfxs_transform(prepared)
print({k: preview["summary"][k] for k in ("episode_count", "metric_rows", "quarantine_count", "production_promotion")})
print("품질 보류 상품:", len(preview["summary"]["quality_blocked_products"]), "개")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 8. Silver Delta 저장 실행
# 위 7번 계산 결과를 그대로 저장합니다(같은 계산을 두 번 하지 않음).


# CELL ********************

__implementation_sha256__ = '75b3f64e4d5135364441d7067613f888dd85805bb0c80cdf2881707f41205be5'
result = sfxs_ingest(spark, prepared, output_prefix, table_namespace, __implementation_sha256__, preview)
print(result["status"], result["run_id"])


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 9. 저장 결과 검증


# CELL ********************

from pyspark.sql import functions as F
def run_count(table):
    return spark.table(sfxb_qualified_table(output_prefix + table, table_namespace)).where(F.col("_run_id") == result["run_id"]).count()
for table, count in result["row_counts"].items():
    assert run_count(table) == count, table
assert run_count("complaint_episodes") == result["episode_count"]
assert run_count("voc_metrics") == result["metric_rows"]
assert result["production_promotion"] == "BLOCKED" and result["publish_eligible"] is False
print("PASS: silver_sfx_v10", result["episode_count"], "episodes,", result["metric_rows"], "metrics; promotion BLOCKED")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 10. 파이프라인 출력값
# 이 run_id를 다음 활동(05 V10)의 `silver_run_id`로 넘깁니다.


# CELL ********************

try:
    notebookutils.notebook.exit(result["run_id"])
except NameError:
    pass  # 로컬 실행


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

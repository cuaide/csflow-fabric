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

# # V10 Silver → Gold (위험 점수·순위·TOP 10·일별 집계)
# 규칙 `voc_rule_v1`, 계산은 fixed20 Gold와 같은 코드입니다. 입력은 COMPLETE인 `silver_sfx_v10_*` Delta뿐이고 Files와 `expectations/`는 읽지 않습니다.
# 
# 동점 순위는 V10 계약 문구대로 `score DESC, C DESC, products.source_sort_key ASC`입니다. A가 준 기대값도 이 순서이고, A의 inventory UUID 순서와는 다릅니다(2026-11-19 확인).


# MARKDOWN ********************

# ## 1. 배치와 출력 설정
# `silver_run_id`가 빈 값이면 이 batch의 COMPLETE Silver run이 정확히 하나일 때만 진행합니다.


# PARAMETERS CELL ********************

batch_id = "09d73c25-63bb-4353-920e-c6ce0df08496"   # 300 제품. 1,000 제품은 "59c5a480-16a6-4c38-9a3f-a960276bb07a"
workspace_name = "cs-flow"
lakehouse_name = "csflow_lake01"
schema_name = "dbo"
silver_prefix = "silver_sfx_v10_"
output_prefix = "gold_sfx_v10_"
silver_run_id = ""
export_results = True   # 비교용 5개 파일 + result-context.json 내보내기


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. V10 batch 확인


# CELL ********************

V10_BATCHES = {'09d73c25-63bb-4353-920e-c6ce0df08496': '300','59c5a480-16a6-4c38-9a3f-a960276bb07a': '1000'}   # batch_id -> 제품 수
assert batch_id in V10_BATCHES, "V10 batch가 아님: " + batch_id
dataset = V10_BATCHES[batch_id]
print("V10", dataset, "제품 batch", batch_id)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. 내장 계산 계약 (빌드 시점 고정)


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
embedded_computation_sha256 = '3bc42343fb427d3b4329ce1698f9204ad8f3703809cbbd329312dc4af008cb74'
# A 비교 도구가 요구하는 result-context (batch_id는 위 설정값)
result_context = dict({'comparison_contract_sha256': '398295f3b669963323d65c13ce692e69a30e9ed87a8c5fa136747bf58d42278f',
 'input_role': 'analysis_input_only',
 'rule_hash': '5e635198ff7f7ed36d15fe0d1892a6273ecd85bdadb599a1bfdd3d5373839816',
 'schema_sha256': '6410b6fa91c19e45e5be1a5164a97704f05d9fcbaa50b2bb55a8f319969e6087'}, batch_id=batch_id)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. 공통 함수 정의


# MARKDOWN ********************

# ### sfx_bronze: 공통 라이브러리와 상수


# CELL ********************

import hashlib as sfxb_hashlib
import json as sfxb_json
import re as sfxb_re
sfxb_DEFAULT_NAMESPACE = ('cs-flow', 'csflow_lake01', 'dbo')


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
    return sfxb_json.dumps(value,sort_keys=True,ensure_ascii=False,default=str,separators=(','':'))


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

# ## 5. Gold 계산 함수 정의


# MARKDOWN ********************

# ### gold_sfx: 공통 라이브러리와 상수


# CELL ********************

import json as sfxg_json
import re as sfxg_re
from decimal import Decimal as sfxg_Decimal, ROUND_HALF_UP as sfxg_ROUND_HALF_UP, localcontext as sfxg_localcontext
sfxg_DEFAULT_NAMESPACE = ('cs-flow', 'csflow_lake01', 'dbo')
sfxg_RULE_VERSION = 'voc_rule_v1'
sfxg_Q18 = sfxg_Decimal('1E-18')
sfxg_Q6 = sfxg_Decimal('0.000001')
sfxg_COMPONENTS = ('volume', 'rate', 'growth', 'repeat', 'unresolved')
sfxg_TOP_N = 10
sfxg_TIE_BREAK = 'product_ref'
sfxg_EXPECTED_FORMULAS = {'growth': 'min(1,max(C-P,0)/max(P,5)/2); weight 0.25',
     'rate': 'min(1,((N+1)/(S+50))/0.10); weight 0.35',
     'repeat': '0 if M<3 else min(1,(M/C)/0.60); weight 0.20',
     'unresolved': 'U/C if C>0 else 0; weight 0.10',
     'volume': 'min(1,ln(1+C)/ln(51)); weight 0.10'}
sfxg_EXPECTED_RULES = {'band': 'rounded score >=60 HIGH; >=40 WATCH; else NORMAL; noneligible null',
     'rank': 'ELIGIBLE within scope: score DESC, C DESC, products.source_sort_key ASC; sequential rank starting 1',
     'score': 'ELIGIBLE only: 100*sum(normalized*weight), ROUND_HALF_UP 6 digits; otherwise null',
     'top_n': 'rank <=10 within scope; noneligible omitted',
     'component_contribution': '100 * normalized * weight, retained even for LOW_SAMPLE'}
sfxg_V3_VERSION = 'fixed20-uuid-rank-v3'
sfxg_V3_RULES = {'rank': 'ELIGIBLE within scope: score DESC, C DESC, product_id canonical UUID ASC; sequential rank starting 1',
     'product_identity': 'inventory.product[product_ref] joined before all engine stages',
     'team_identity': 'inventory.team[team_ref] joined before all engine stages',
     'source_sort_key_role': 'legacy provenance only; never v3 product rank tie-break'}
sfxg_V10_VERSION = 'synthetic-scale-v10-v1'
sfxg_EXPECTED_STATUS = ['not sales_complete => DATA_MISSING',
     'not combined quality => QUALITY_BLOCKED',
     'S<30 OR C<5 OR K<3 => LOW_SAMPLE',
     'otherwise ELIGIBLE']


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_check_contract
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxg_check_contract(computation):
    """Fail closed when the contract text differs from the formulas implemented here."""
    for name, text in sfxg_EXPECTED_FORMULAS.items():
        if computation['components'].get(name) != text:
            raise ValueError('UNSUPPORTED_COMPUTATION_CONTRACT: components.' + name)
    rules = dict(sfxg_EXPECTED_RULES,**sfxg_V3_RULES) if computation.get('version') == sfxg_V3_VERSION else sfxg_EXPECTED_RULES
    for name, text in rules.items():
        if computation.get(name) != text:
            raise ValueError('UNSUPPORTED_COMPUTATION_CONTRACT: ' + name)
    if computation['status_precedence'] != sfxg_EXPECTED_STATUS:
        raise ValueError('UNSUPPORTED_COMPUTATION_CONTRACT: status_precedence')
    weights = {n: sfxg_Decimal(sfxg_re.search('weight ([0-9.]+)',t).group(1)) for n,t in computation['components'].items()}
    if sum(weights.values()) != sfxg_Decimal(1):
        raise ValueError('UNSUPPORTED_COMPUTATION_CONTRACT: weights')
    return weights


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_q18
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxg_q18(value):
    return value.quantize(sfxg_Q18, rounding=sfxg_ROUND_HALF_UP)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_normalized_components
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxg_normalized_components(c, p, s, n, m, u):
    """Return the five normalized components in [0,1] as Decimals (18 places)."""
    with sfxg_localcontext() as ctx:
        ctx.prec = 60
        one, zero = (sfxg_Decimal(1), sfxg_Decimal(0))
        volume = min(one, sfxg_Decimal(1 + c).ln() / sfxg_Decimal(51).ln())
        rate = min(one, sfxg_Decimal(n + 1) / sfxg_Decimal(s + 50) / sfxg_Decimal('0.10'))
        growth = min(one, sfxg_Decimal(max(c - p, 0)) / sfxg_Decimal(max(p, 5)) / sfxg_Decimal(2))
        repeat = zero if m < 3 else min(one,sfxg_Decimal(m) / sfxg_Decimal(c) / sfxg_Decimal('0.60'))
        unresolved = sfxg_Decimal(u) / sfxg_Decimal(c) if c > 0 else zero
        return {k: sfxg_q18(v) for k,v in (('volume',volume),('rate',rate),('growth',growth),('repeat',repeat),('unresolved',unresolved))}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_data_status
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxg_data_status(row):
    if not row['sales_complete']:
        return 'DATA_MISSING'
    if not row['quality_ok']:
        return 'QUALITY_BLOCKED'
    if row['S'] < 30 or row['C'] < 5 or row['K'] < 3:
        return 'LOW_SAMPLE'
    return 'ELIGIBLE'


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_band
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxg_band(score):
    return 'HIGH' if score >= 60 else 'WATCH' if score >= 40 else 'NORMAL'


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_check_product_ids
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxg_check_product_ids(product_ids, products):
    """v3 identity map: every product exactly once, lowercase canonical UUIDs, no duplicates."""
    from uuid import UUID
    refs = {p['product_ref'] for p in products}
    if set(product_ids) != refs:
        raise ValueError('PRODUCT_IDENTITY_NOT_COMPLETE')
    if any((str(UUID(v)) != v for v in product_ids.values())) or len(set(product_ids.values())) != len(refs):
        raise ValueError('PRODUCT_IDENTITY_NOT_CANONICAL')


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_build_risk
# scope×상품 위험 행의 기여도·점수·순위·band를 만듭니다. V10 동점 순서는 계약대로 products.source_sort_key 오름차순입니다.


# CELL ********************

def sfxg_build_risk(metrics, products, weights, product_ids=None, tie_break=sfxg_TIE_BREAK):
    """One risk row per scope x product with components, status, score, rank, band.

    product_ids (v3): product_ref -> frozen publication UUID. When given, every row carries product_id and
    the tie-break is that UUID string (lowercase canonical) instead of TIE_BREAK.
    """
    if product_ids is not None:
        sfxg_check_product_ids(product_ids, products)
        order = dict(product_ids)
    else:
        order = {p['product_ref']: p['source_sort_key'] if tie_break == 'source_sort_key' else p['product_ref'] for p in products}
    rows = []
    for m in metrics:
        c, p, s, n = (m['C'], m['P'], m['S'], m['N'])
        comp = sfxg_normalized_components(c, p, s, n, m['M'], m['U'])
        status = sfxg_data_status(m)
        row = {'scope_key': m['scope_key'],
             'product_ref': m['product_ref'],
             'rule_version': sfxg_RULE_VERSION,
             'data_status': status,
             'score': None,
             'rank': None,
             'risk_band': None,
             'C': c,
             'P': p,
             'S': s,
             'N': n,
             'M': m['M'],
             'U': m['U'],
             'K': m['K'],
             'outside_cohort': m['outside_cohort'],
             'excluded_count': 0,
             'raw_rate': sfxg_q18(sfxg_Decimal(n) / sfxg_Decimal(s)) if s > 0 else None,
             'smoothed_rate': sfxg_q18(sfxg_Decimal(n + 1) / sfxg_Decimal(s + 50)),
             'growth': sfxg_q18(sfxg_Decimal(c - p) / sfxg_Decimal(p)) if p > 0 else None,
             'top_issue': m['top_issue']}
        total = sfxg_Decimal(0)
        for name in sfxg_COMPONENTS:
            contribution = sfxg_q18(100 * comp[name] * weights[name])
            row[name + '_normalized'] = comp[name]
            row[name + '_weight'] = weights[name]
            row[name + '_contribution'] = contribution
            total += 100 * comp[name] * weights[name]
        if status == 'ELIGIBLE':
            row['score'] = total.quantize(sfxg_Q6, rounding=sfxg_ROUND_HALF_UP)
            row['risk_band'] = sfxg_band(row['score'])
        if product_ids is not None:
            row['product_id'] = product_ids[m['product_ref']]
        row['_sort'] = order[m['product_ref']]
        rows.append(row)
    by_scope = {}
    for row in rows:
        if row['data_status'] == 'ELIGIBLE':
            by_scope.setdefault(row['scope_key'], []).append(row)
    for group in by_scope.values():
        group.sort(key=lambda r: (-r['score'], -r['C'], r['_sort']))
        for rank, row in enumerate(group, 1):
            row['rank'] = rank
    for row in rows:
        del row['_sort']
    rows.sort(key=lambda r: (r['scope_key'], r['rank'] is None, r['rank'] or 0, r['product_ref']))
    return rows


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_build_top_n
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxg_build_top_n(risk):
    return [dict(r) for r in risk if r['rank'] is not None and r['rank'] <= sfxg_TOP_N]


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_build_daily
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxg_build_daily(episodes, scopes):
    """Sparse nonzero groups: W episode starts per scope/product/KST day/primary issue."""
    groups = {}
    for scope in scopes:
        teams = set(scope['team_refs'])
        for e in episodes:
            if e['starts_in_w'] and e['first_team_ref'] in teams:
                key = (scope['scope_key'], e['product_ref'], e['start_day_kst'], e['primary_issue'])
                total, unresolved = groups.get(key, (0, 0))
                groups[key] = (total + 1, unresolved + (1 if e['unresolved'] else 0))
    return [{'scope_key': k[0],
             'product_ref': k[1],
             'day': k[2],
             'primary_issue': k[3],
             'episode_count': v[0],
             'unresolved_count': v[1]} for k,v in sorted(groups.items())]


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_check_gold
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxg_check_gold(risk, top_n, daily, metrics):
    """Publish-gate invariants (spec p.13 SQL-validation list, run in Python). Returns violations.

    These are the Notebook-side checks. They do not replace the independent SQL comparison in
    sql/gold_publish_validation.sql, which must still be run against the stored tables.
    """
    bad = []
    keys = {(m['scope_key'], m['product_ref']) for m in metrics}
    if {(r['scope_key'], r['product_ref']) for r in risk} != keys or len(risk) != len(keys):
        bad.append('RISK_KEYS_NOT_EQUAL_METRICS_KEYS')
    for r in risk:
        tag = (r['scope_key'], r['product_ref'])
        if r['N'] > r['S']:
            bad.append(('N_GT_S', tag))
        if r['U'] > r['C']:
            bad.append(('U_GT_C', tag))
        if r['M'] > r['C']:
            bad.append(('M_GT_C', tag))
        eligible = r['data_status'] == 'ELIGIBLE'
        if eligible != (r['score'] is not None) or eligible != (r['rank'] is not None) or eligible != (r['risk_band'] is not None):
            bad.append(('NULL_STATE_MISMATCH', tag))
        if r['score'] is not None and (not 0 <= r['score'] <= 100):
            bad.append(('SCORE_RANGE', tag))
        if r['score'] is not None and abs(r['score'] - sum((r[n + '_contribution'] for n in sfxg_COMPONENTS))) > sfxg_Q6:
            bad.append(('SCORE_NOT_SUM_OF_CONTRIBUTIONS', tag))
        if r['score'] is not None and r['risk_band'] != sfxg_band(r['score']):
            bad.append(('BAND_NOT_SCORE_THRESHOLD', tag))
    scopes = {}
    for r in risk:
        if r['rank'] is not None:
            scopes.setdefault(r['scope_key'], []).append(r)
    for scope, group in scopes.items():
        group.sort(key=lambda r: r['rank'])
        if [r['rank'] for r in group] != list(range(1, len(group) + 1)):
            bad.append(('RANK_NOT_CONTIGUOUS', scope))
        scores = [(r['score'], r['C']) for r in group]
        if scores != sorted(scores, key=lambda t: (-t[0], -t[1])):
            bad.append(('RANK_NOT_SORTED', scope))
        expected = group[:sfxg_TOP_N]
        actual = [t for t in top_n if t['scope_key'] == scope]
        if len(actual) != len(expected):
            bad.append(('TOP_N_SIZE', scope))
        elif actual != expected:
            bad.append(('TOP_N_MEMBERS_OR_ORDER',scope,[(t['product_ref'],t['rank']) for t in actual][:sfxg_TOP_N]))
    if any((t['scope_key'] not in scopes for t in top_n)):
        bad.append('TOP_N_SCOPE_UNKNOWN')
    by_key = {}
    seen = set()
    for d in daily:
        full = (d['scope_key'], d['product_ref'], d['day'], d['primary_issue'])
        if full in seen:
            bad.append(('DAILY_DUPLICATE_KEY', full))
        seen.add(full)
        total, unresolved = by_key.get(full[:2], (0, 0))
        by_key[full[:2]] = (total + d['episode_count'], unresolved + d['unresolved_count'])
    for key in by_key:
        if key not in keys:
            bad.append(('DAILY_KEY_NOT_IN_METRICS', key))
    for m in metrics:
        key = (m['scope_key'], m['product_ref'])
        total, unresolved = by_key.get(key, (0, 0))
        if total != m['C']:
            bad.append(('DAILY_SUM_NOT_C', key, total, m['C']))
        if unresolved != m['U']:
            bad.append(('DAILY_UNRESOLVED_SUM_NOT_U', key, unresolved, m['U']))
    return bad


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_transform
# 계산 단계를 순서대로 호출합니다. 결과는 항상 production_promotion=BLOCKED입니다.


# CELL ********************

def sfxg_transform(metrics, episodes, products, scopes, computation, product_ids=None):
    weights = sfxg_check_contract(computation)
    if (computation.get('version') == sfxg_V3_VERSION) != (product_ids is not None):
        raise ValueError('PRODUCT_IDENTITY_REQUIRED_EXACTLY_FOR_V3')
    tie_break = 'source_sort_key' if computation.get('version') == sfxg_V10_VERSION else sfxg_TIE_BREAK
    risk = sfxg_build_risk(metrics, products, weights, product_ids, tie_break)
    top_n = sfxg_build_top_n(risk)
    daily = sfxg_build_daily(episodes, scopes)
    violations = sfxg_check_gold(risk, top_n, daily, metrics)
    if violations:
        raise ValueError('GOLD_VALIDATION_FAILED: ' + sfxb_canonical(violations[:20]))
    return {'risk': risk,
         'top_n': top_n,
         'daily': daily,
         'summary': {'gold_status': 'COMPLETE_SYNTHETIC_VALIDATION',
             'production_promotion': 'BLOCKED',
             'publish_eligible': False,
             'data_origin': 'SYNTHETIC',
             'rule_version': sfxg_RULE_VERSION,
             'contract_version': computation.get('version'),
             'tie_break': 'product_id' if product_ids is not None else tie_break,
             'risk_rows': len(risk),
             'top_n_rows': len(top_n),
             'daily_rows': len(daily),
             'status_counts': {s: sum((1 for r in risk if r['data_status'] == s)) for s in ('ELIGIBLE','LOW_SAMPLE','QUALITY_BLOCKED','DATA_MISSING')}}}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_plain
# 함수 정의 셀입니다. 실제 실행은 아래의 실행 구역에서 진행합니다.


# CELL ********************

def sfxg_plain(value):
    """JSON-ready value: Decimal as exact plain decimal text, everything else unchanged."""
    return format(value, 'f') if isinstance(value, sfxg_Decimal) else value


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_result_rows
# 비교 계약 형태로 행을 만듭니다. Decimal은 지수 표기 없는 문자열입니다.


# CELL ********************

def sfxg_result_rows(result):
    """Rows in comparison-contract shape for risk.jsonl, top_n.jsonl and voc_daily.jsonl."""
    out = {}
    for name, key in (('risk.jsonl','risk'),('top_n.jsonl','top_n'),('voc_daily.jsonl','daily')):
        out[name] = [{k: sfxg_plain(v) for k, v in row.items()} for row in result[key]]
    return out


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_read_silver
# COMPLETE인 silver_sfx_v10 run 하나만 읽습니다. run이 여러 개면 silver_run_id를 지정해야 합니다.


# CELL ********************

def sfxg_read_silver(spark,batch_id,silver_run_id=None,silver_prefix='silver_sfx_',namespace=sfxg_DEFAULT_NAMESPACE):
    """Read one COMPLETE Silver run (synthetic, promotion BLOCKED). Ambiguous runs need an explicit id."""
    from pyspark.sql import functions as F
    runs = spark.table(sfxb_qualified_table(silver_prefix + 'runs',namespace)).where((F.col('_batch_id') == batch_id) & (F.col('status') == 'COMPLETE_SYNTHETIC_VALIDATION')).collect()
    if silver_run_id:
        runs = [r for r in runs if r['_run_id'] == silver_run_id]
    if len(runs) != 1:
        raise ValueError('Expected exactly one COMPLETE Silver run; pass silver_run_id to choose (found %d)' % len(runs))
    run = runs[0]
    if run['production_promotion'] != 'BLOCKED' or run['publish_eligible'] is not False or run['_data_origin'] != 'SYNTHETIC':
        raise ValueError('SILVER_RUN_MARKER_UNEXPECTED')

    def load(name, columns):
        frame = spark.table(sfxb_qualified_table(silver_prefix + name,namespace)).where(F.col('_run_id') == run['_run_id'])
        return [r.asDict(recursive=True) for r in frame.select(*columns).collect()]
    summary = sfxg_json.loads(run['summary_json'])
    metrics = load('voc_metrics',
         ['scope_key',
             'product_ref',
             'C',
             'P',
             'S',
             'N',
             'M',
             'U',
             'K',
             'outside_cohort',
             'top_issue',
             'sales_complete',
             'quality_ok'])
    episodes = load('complaint_episodes',['product_ref','first_team_ref','primary_issue','unresolved','starts_in_w','start_day_kst'])
    if len(metrics) != summary['metric_rows'] or len(episodes) != summary['episode_count']:
        raise ValueError('SILVER_ROW_COUNT_MISMATCH')
    return {'run': run,'metrics': metrics,'episodes': episodes,'products': load('products',['product_ref','source_sort_key']),'scopes': load('scopes',['scope_key','team_refs'])}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_read_gold
# 저장된 Gold run을 Delta에서 다시 읽습니다(내보내기용).


# CELL ********************

def sfxg_read_gold(spark, run_id, prefix='gold_sfx_', namespace=sfxg_DEFAULT_NAMESPACE):
    """Read one Gold run back from Delta in the shape result_rows() expects (meta columns removed)."""
    from pyspark.sql import functions as F

    def load(name):
        frame = spark.table(sfxb_qualified_table(prefix + name,namespace)).where(F.col('_run_id') == run_id)
        return [{k: v for k,
                 v in r.asDict().items() if not k.startswith('_')} for r in frame.collect()]
    if len(load('runs')) != 1:
        raise ValueError('GOLD_RUN_NOT_COMPLETE: ' + run_id)
    return {'risk': load('product_risk'), 'top_n': load('voc_top_n'), 'daily': load('voc_daily')}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### sfxg_ingest
# run(또는 batch) 단위 불변 Delta 저장 함수 정의입니다. 저장 → readback → COMPLETE 표시 순서입니다.


# CELL ********************

def sfxg_ingest(spark,silver,computation,prefix='gold_sfx_',namespace=sfxg_DEFAULT_NAMESPACE,code_hash=None,product_ids=None):
    """Run-keyed immutable Delta write of the Gold result; COMPLETE marker written last."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType, StructField, StringType, BooleanType, LongType, DecimalType
    import re as _re
    if not _re.fullmatch('gold_sfx_[a-z0-9_]*', prefix):
        raise ValueError('Synthetic Gold tables must use the gold_sfx_ prefix')
    result = sfxg_transform(silver['metrics'],silver['episodes'],silver['products'],silver['scopes'],computation,product_ids)
    silver_run = silver['run']
    code_hash = code_hash or globals().get('__implementation_sha256__') or 'local'
    v3 = computation.get('version') == sfxg_V3_VERSION
    run = sfxb_sha((silver_run['_run_id'] + code_hash + sfxg_RULE_VERSION + ('|' + sfxg_V3_VERSION if v3 else '')).encode())
    meta = {'_batch_id': silver_run['_batch_id'],
         '_silver_run_id': silver_run['_run_id'],
         '_manifest_sha256': silver_run['_manifest_sha256'],
         '_rule_hash': silver_run['_rule_hash'],
         '_run_id': run,
         '_data_origin': 'SYNTHETIC'}
    meta_fields = [StructField(k, StringType(), False) for k in meta]

    def write(name, rows, fields):
        full = sfxb_qualified_table(prefix + name, namespace)
        frame = spark.createDataFrame([dict(r,**meta) for r in rows],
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
    s, i, d18, d6 = (StringType(), LongType(), DecimalType(38, 18), DecimalType(12, 6))
    risk_fields = [StructField(n,t,nl) for n,t,nl in [('scope_key',s,False),
             ('product_ref',s,False),
             ('rule_version',s,False),
             ('data_status',s,False),
             ('score',d6,True),
             ('rank',i,True),
             ('risk_band',s,True),
             ('C',i,False),
             ('P',i,False),
             ('S',i,False),
             ('N',i,False),
             ('M',i,False),
             ('U',i,False),
             ('K',i,False),
             ('outside_cohort',i,False),
             ('excluded_count',i,False),
             ('raw_rate',d18,True),
             ('smoothed_rate',d18,False),
             ('growth',d18,True),
             ('top_issue',s,True)]]
    if v3:
        risk_fields.append(StructField('product_id', s, False))
    for name in sfxg_COMPONENTS:
        risk_fields += [StructField(name + '_normalized',d18,False),
             StructField(name + '_weight',d18,False),
             StructField(name + '_contribution',d18,False)]
    write('product_risk', result['risk'], risk_fields)
    write('voc_top_n', result['top_n'], risk_fields)
    write('voc_daily',result['daily'],[StructField(n,t,False) for n,t in [('scope_key',s),('product_ref',s),('day',s),('primary_issue',s),('episode_count',i),('unresolved_count',i)]])
    summary = dict(result['summary'], silver_run_id=silver_run['_run_id'])
    write('runs',
         [{'status': 'COMPLETE_SYNTHETIC_VALIDATION','production_promotion': 'BLOCKED','publish_eligible': False,'summary_json': sfxb_canonical(summary)}],
         [StructField('status',s,False),StructField('production_promotion',s,False),StructField('publish_eligible',BooleanType(),False),StructField('summary_json',s,False)])
    return (dict(summary, run_id=run, status='COMPLETE_SYNTHETIC_VALIDATION'), result)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. COMPLETE Silver 읽기 (쓰기 없음)


# CELL ********************

from pyspark.sql import functions as F
spark.conf.set("spark.sql.session.timeZone", "UTC")
table_namespace = (workspace_name, lakehouse_name, schema_name)
sfxb_check_embedded(computation_contract, embedded_computation_sha256, "computation_contract")
assert computation_contract["version"] == sfxg_V10_VERSION, "V10 계약이 아님"
silver = sfxg_read_silver(spark, batch_id, silver_run_id or None, silver_prefix, table_namespace)
assert silver["run"]["_rule_hash"] == result_context["rule_hash"], "rule_hash 불일치"
assert silver["run"]["_batch_id"] == batch_id
print("Silver run:", silver["run"]["_run_id"], {k: len(silver[k]) for k in ("metrics", "episodes", "products", "scopes")})


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Gold 계산 미리보기 (메모리)


# CELL ********************

preview = sfxg_transform(silver["metrics"], silver["episodes"], silver["products"], silver["scopes"],computation_contract)
assert preview["summary"]["tie_break"] == "source_sort_key"
print(preview["summary"])
for row in [r for r in preview["top_n"] if r["scope_key"] == "ALL4"]:
    print(row["rank"], row["product_ref"][:22], row["score"], row["risk_band"], "C=%d S=%d" % (row["C"], row["S"]))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 8. Gold Delta 저장 실행과 검증


# CELL ********************

__implementation_sha256__ = '3ca66f8d2a40a4c02289480f0832b9aa4b14d811afdb0215065151c5117e2662'
result, _ = sfxg_ingest(spark, silver, computation_contract, output_prefix, table_namespace,__implementation_sha256__)
def run_count(table):
    return spark.table(sfxb_qualified_table(output_prefix + table, table_namespace)).where(F.col("_run_id") == result["run_id"]).count()
assert run_count("product_risk") == result["risk_rows"]
assert run_count("voc_top_n") == result["top_n_rows"]
assert run_count("voc_daily") == result["daily_rows"]
assert run_count("runs") == 1
assert result["production_promotion"] == "BLOCKED" and result["publish_eligible"] is False
print("PASS: gold_sfx_v10", result["run_id"], result["risk_rows"], "risk,", result["top_n_rows"], "top_n,", result["daily_rows"], "daily; promotion BLOCKED")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 9. 비교용 결과 파일 내보내기
# A 비교 도구(`scripts.fabric_v10_compare`)의 입력 6개를 `Files/results/synthetic_v10/<300|1000>/<gold_run_id>/`에 씁니다: Silver Delta에서 episodes.jsonl·metrics.jsonl, 저장된 Gold에서 risk.jsonl·top_n.jsonl·voc_daily.jsonl, 그리고 이번 계산의 `result-context.json`. expectations는 읽지 않습니다.


# CELL ********************

import os, json
if export_results:
    if os.path.isdir("/lakehouse/default/Files"):
        files_root = "/lakehouse/default/Files"
    else:
        mount_point = "/csflow_gold_v10_lake"
        if not any(m.mountPoint == mount_point for m in notebookutils.fs.mounts()):
            notebookutils.fs.mount(f"abfss://{workspace_name}@onelake.dfs.fabric.microsoft.com/{lakehouse_name}.Lakehouse", mount_point)
        files_root = notebookutils.fs.getMountPath(mount_point) + "/Files"
    out_dir = f"{files_root}/results/synthetic_v10/{dataset}/{result['run_id']}"
    os.makedirs(out_dir, exist_ok=True)
    silver_run = silver["run"]["_run_id"]
    def silver_rows(name, columns):
        frame = spark.table(sfxb_qualified_table(silver_prefix + name, table_namespace)).where(F.col("_run_id") == silver_run)
        return [r.asDict(recursive=True) for r in frame.select(*columns).collect()]
    # start_at은 UTC 문자열로 바로 만들어 드라이버 시간대의 영향을 받지 않게 합니다.
    episodes = [dict(e, ticket_refs=sorted(e["ticket_refs"]), contact_refs=sorted(e["contact_refs"]))
                for e in silver_rows("complaint_episodes", [
                    "customer_ref", "product_ref", "order_ref", "first_team_ref", "primary_issue",
                    F.date_format("start_at", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias("start_at"),
                    "ticket_refs", "contact_refs", "unresolved"])]
    metrics = silver_rows("voc_metrics", ["scope_key", "product_ref", "C", "P", "S", "N", "M", "U", "K",
                                          "sales_complete", "quality_ok"])
    stored = sfxg_read_gold(spark, result["run_id"], output_prefix, table_namespace)
    files = dict({"episodes.jsonl": episodes, "metrics.jsonl": metrics}, **sfxg_result_rows(stored))
    for name, rows in files.items():
        with open(f"{out_dir}/{name}", "w", encoding="utf-8") as f:
            f.writelines(json.dumps(r, ensure_ascii=False) + "\n" for r in rows)
    with open(f"{out_dir}/result-context.json", "w", encoding="utf-8") as f:
        json.dump(result_context, f, sort_keys=True, separators=(",", ":"))
    print({name: len(rows) for name, rows in files.items()})
    print("exported: Files/" + out_dir[len(files_root) + 1:])
else:
    print("export_results=False: 내보내기 건너뜀")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 10. 파이프라인 출력값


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

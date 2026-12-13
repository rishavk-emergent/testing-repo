"""
Top-2000 Ticket Alerts DAG — hybrid Trinity-MCP + BigQuery bucketed model.

ONE DAG, TWO gated tasks (both fire off the same hourly tick):
  * OPEN alert (2-hourly on config's open_trigger_hours) — snapshot of every
    cohort ticket currently OPEN, bucketed by Trinity bucket_id, breaching-first.
  * PENDING alert (daily on config's pending_trigger_hours) — snapshot of every
    cohort ticket currently PENDING, bucketed by Trinity level/tags (admin
    buckets are OPEN-only), idle-first when idle >= pending_idle_hours.

CRITICAL SCOPE: this is a top-2000 cohort alert. Trinity buckets/levels are
ORG-WIDE (~7% overlap with cohort). A ticket appears in the alert ONLY if it
is in BOTH the MCP source AND the ENRICH (cohort-scoped) result — the
INTERSECTION. Never use Trinity ticket_counts for headers (org-wide numbers);
counts always come from the intersection. Legal-escalation is excluded by
being absent from the CONFIG query.

BREACH RULE:
  * Non-L3 buckets (L1 / L2 / Expo): breach clock = hrs_since_last_human_reply
    (falls back to open_since_hrs when the ticket has never received a human
    reply). Rationale: SLA measures time-to-first/next human response, not
    just how long the ticket has been open.
  * L3 buckets: breach clock = open_since_hrs (unchanged). L3 tickets are
    complex investigations where the "time in state" clock is still the right
    signal.
  * L3 detection: bucket label starts with 'L3' (case-insensitive).

FOLLOW-UP WARM-UP (⚠️, ALL buckets including L3): shown on the ticket line
when the ticket has had at least one human reply AND >= 24h have passed since
that reply. Repeats naturally on each subsequent alert until the ticket is
closed or a new human reply lands.

MOVED-OUT COUNTS: the master table shows `n(k)` per cell where k is the number
of tickets that were in that (bucket, category) at the PREVIOUS alert run of
the same type but are not now — captured via a light snapshot in
`analytics.top_2000_ticket_alert_snapshot` (REPLACE-not-append per alert_type).

DATA / CONTROL FLOW:
  Redash CONFIG (42778)  -> channel / api key / per-bucket sourcing + SLA / thresholds / trigger hours
  Redash ENRICH (42777)  -> per-cohort-ticket enrichment (num, ticket_url, email, subject, hours, human-reply gap...)
  Trinity MCP list_tickets -> authoritative bucket membership + live status
  Intersect + dedupe by precedence (L3 real > L3 needs review > Expo > L2 > L1)
  BigQuery                 -> load previous snapshot; write current snapshot (per alert_type)
  Slack chat.postMessage -> master (top-level) + one top-level post per bucket,
                            each with its tickets threaded underneath

Schedule: hourly tick in IST; each task self-gates on its config trigger_hours,
matching cs_sod_counts_slack.
"""

from datetime import timedelta
import json
import logging
import os
import time

import pendulum
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from utils.support_hosts import TRINITY_MCP_URL, current_host
from utils.alerting import on_failure
from utils.slack.mentions import DE_TEAM_EMAIL

logger = logging.getLogger(__name__)

# ==================== CONFIG ====================

# Redash query providing all channel / bucket / SLA / trigger config.
CONFIG_QUERY_ID = int(os.getenv('TOP2000_CONFIG_QUERY_ID', '42778'))  # (legacy; config now in the JSON below)
CONFIG_PATH = 'top_2000/top_2000_ticket_alerts.json'  # channel/secret/buckets/trigger hours (edit JSON, no code push)

# Force-run bypasses the trigger-hour gate for manual test triggers.
FORCE_RUN_OPEN = os.getenv('TOP2000_OPEN_FORCE_RUN') == '1'
FORCE_RUN_PENDING = os.getenv('TOP2000_PENDING_FORCE_RUN') == '1'

# Testing override — forces both alerts to a single channel, ignoring config.
ENV_CHANNEL_OVERRIDE = os.getenv('TOP2000_SLACK_CHANNEL')


# Snapshot of the previous alert run per alert_type — used to compute moved-out
# counts in the master table. REPLACE-not-append: each alert overwrites only its
# own alert_type rows.
#
# NOTE: deliberately a NEW table name, not the retired per-event dedup table
# `analytics.top_2000_ticket_alerts_sent` (schema user_id/ticket_id/rule/
# dedup_key/sent_at). That old table still exists, so `CREATE TABLE IF NOT
# EXISTS` on the same name would be a no-op and our reads of the new columns
# would fail. The old table is orphaned and can be dropped manually.
PROJECT_ID = os.getenv('BIGQUERY_PROJECT', 'emergent-default')
SNAPSHOT_TABLE = f"{PROJECT_ID}.analytics.top_2000_ticket_alert_snapshot"

# Hours since last human reply that qualifies a ticket for the warm-up ⚠️ marker.
WARMUP_HOURS = int(os.getenv('TOP2000_WARMUP_HOURS', '24'))

MCP_PAGE_LIMIT = 100  # tickets per list_tickets page
MCP_PAGE_SAFETY_CAP = 100  # ceiling on pages per query (protective; hard-coded)

THREAD_PACE_SECONDS = float(os.getenv('TOP2000_THREAD_PACE_S', '1.0'))


# ==================== REDASH ====================

def redash_run(query_id):
    from utils.redash import RedashClient

    client = RedashClient()
    return client.fetch_query_results(query_id)


# ==================== TRINITY MCP ====================

def _mcp_parse(text):
    if text.strip().startswith('{'):
        return json.loads(text)
    for line in text.splitlines():  # SSE
        if line.startswith('data:'):
            try:
                return json.loads(line[5:].strip())
            except Exception:
                pass
    raise Exception('unparseable MCP response: %s' % text[:200])


class TrinityMCP:
    """MCP-over-HTTP client for Trinity. Initialise once, then call tools."""

    def __init__(self, url, api_key):
        self.url = url
        self.h = {
            'Authorization': 'Bearer %s' % api_key,
            'Content-Type': 'application/json',
            'Accept': 'application/json, text/event-stream',
        }
        init = requests.post(self.url, headers=self.h, timeout=30, json={
            'jsonrpc': '2.0', 'id': 1, 'method': 'initialize',
            'params': {
                'protocolVersion': '2024-11-05',
                'capabilities': {},
                'clientInfo': {'name': 'top-2000-ticket-alerts', 'version': '1'},
            },
        })
        sid = init.headers.get('Mcp-Session-Id')
        if sid:
            self.h['Mcp-Session-Id'] = sid
        requests.post(self.url, headers=self.h, timeout=30, json={
            'jsonrpc': '2.0', 'method': 'notifications/initialized', 'params': {},
        })

    def _tool(self, name, args):
        r = requests.post(self.url, headers=self.h, timeout=30, json={
            'jsonrpc': '2.0', 'id': 2, 'method': 'tools/call',
            'params': {'name': name, 'arguments': args},
        })
        data = _mcp_parse(r.text)
        if data.get('error'):
            raise Exception('Trinity %s error: %s' % (name, data['error']))
        return json.loads(data['result']['content'][0]['text'])

    def list_tickets_all(self, expected_status, **query):
        """Paginate list_tickets, keep only tickets with status == expected_status.
        Returns a list of MCP items (dicts) in traversal order."""
        out = []
        cursor = None
        for _ in range(MCP_PAGE_SAFETY_CAP):
            args = dict(query)
            args['limit'] = MCP_PAGE_LIMIT
            if cursor:
                args['cursor'] = cursor
            page = self._tool('list_tickets', args)
            for it in page.get('items', []):
                st = (it.get('status') or '').upper()
                if st == expected_status:
                    out.append(it)
            cursor = page.get('next_cursor')
            if not cursor:
                break
        return out


# ==================== SLACK ====================

def slack_post(channel, text, thread_ts=None):
    """Post via chat.postMessage; return the message ts. 429/5xx are retried inside SlackNotifier."""
    from utils.slack import SlackNotifier
    from utils.slack.slack_config import SLACK_BOT_TOKEN_ALERTS

    extra = {'unfurl_links': False, 'unfurl_media': False}
    if thread_ts:
        extra['thread_ts'] = thread_ts
    return SlackNotifier(bot_token=SLACK_BOT_TOKEN_ALERTS, default_channel_id=channel) \
        .send_message(text=text, channel_id=channel, **extra)['ts']


# ==================== HELPERS ====================

def _hrs_raw(v):
    """Raw hours value. Use for ALL classification / sorting (comparing against
    integer SLA/idle thresholds must not lose the sub-hour part, else a 4.6h
    ticket with a 5h SLA is wrongly marked breaching)."""
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def _hrs(v):
    """Rounded hours for DISPLAY only ("open 5h"). Never use for compares."""
    try:
        return int(round(float(v)))
    except (TypeError, ValueError):
        return 0


def _num(v):
    """Coerce ticket_number to int so no ".0" leaks anywhere."""
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return 0


def _ltv(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def _split_csv(s):
    if not s:
        return []
    return [p.strip() for p in str(s).split(',') if p.strip()]


def _is_l3(bucket):
    """L3 buckets keep the old breach clock (open_since_hrs); non-L3 use
    time-since-last-human-reply. Label prefix is the switch."""
    return (bucket.get('label') or '').strip().upper().startswith('L3')


def _breach_clock_hrs(r, bucket):
    """Hours on the breach clock for this ticket under this bucket's rule.
    L3: open_since_hrs. Non-L3: hrs_since_last_human_reply if the ticket has had
    a human reply, else open_since_hrs (initial-wait fallback)."""
    if _is_l3(bucket):
        return _hrs_raw(r.get('open_since_hrs'))
    if r.get('has_human_reply'):
        return _hrs_raw(r.get('hrs_since_last_human_reply'))
    return _hrs_raw(r.get('open_since_hrs'))


def _warmup_due(r):
    """⚠️ marker rule (applies to ALL buckets, L3 included): ticket has had at
    least one human reply, and >= WARMUP_HOURS have elapsed since that reply."""
    if not r.get('has_human_reply'):
        return False
    return _hrs_raw(r.get('hrs_since_last_human_reply')) >= WARMUP_HOURS


def _parse_config(rows):
    """Parse the CONFIG (42778) rows into globals + ordered bucket sections."""
    if not rows:
        raise Exception('CONFIG query returned no rows')
    g = rows[0]
    globals_ = {
        'channel_id': ENV_CHANNEL_OVERRIDE or g.get('channel_id'),
        'channel_tag': (g.get('channel_tag') or '').strip(),
        'trinity_api_key': g.get('trinity_api_key'),
        'enrichment_query_id': int(g.get('enrichment_query_id')),
        'inline_rows': int(g.get('inline_rows') or 30),
        'pending_idle_hours': int(g.get('pending_idle_hours') or 48),
        'open_trigger_hours': {int(h) for h in _split_csv(g.get('open_trigger_hours'))},
        'pending_trigger_hours': {int(h) for h in _split_csv(g.get('pending_trigger_hours'))},
    }
    if not globals_['channel_id']:
        raise Exception('CONFIG query: no channel_id')
    if not globals_['trinity_api_key']:
        raise Exception('CONFIG query: no trinity_api_key')

    buckets = []
    for r in rows:
        buckets.append({
            'display_order': int(r.get('display_order')),
            'label': r.get('label'),
            'precedence': int(r.get('precedence')),
            'sla_hours': int(r.get('sla_hours')),
            'open_bucket_id': (r.get('open_bucket_id') or '').strip() or None,
            'pending_level': (r.get('pending_level') or '').strip() or None,
            'pending_tags': _split_csv(r.get('pending_tags')),
        })
    buckets.sort(key=lambda b: b['display_order'])
    return globals_, buckets


def _fetch_enrichment(query_id):
    rows = redash_run(query_id)
    by_id = {}
    for r in rows or []:
        tid = r.get('ticket_id')
        if tid:
            by_id[tid] = r
    logger.info('ENRICH: %d cohort ticket(s) loaded from Redash #%s', len(by_id), query_id)
    return by_id


# ==================== SNAPSHOT (moved-out state) ====================

def _ensure_snapshot_table(bq):
    """Create `analytics.top_2000_ticket_alert_snapshot` on first use. Kept light —
    one row per (alert_type, bucket_key, category, ticket_id); no history."""
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{SNAPSHOT_TABLE}` (
      alert_type STRING,
      bucket_key STRING,
      category STRING,
      ticket_id STRING,
      snapshot_ts TIMESTAMP
    )
    """).result()


def _load_prev_snapshot(bq, alert_type):
    """Return {(bucket_key, category): set(ticket_ids)} for the previous run of
    this alert_type. Empty dict on first-ever run."""
    q = f"""
    SELECT bucket_key, category, ticket_id
    FROM `{SNAPSHOT_TABLE}`
    WHERE alert_type = @alert_type
    """
    from google.cloud import bigquery as _bq
    job = bq.query(q, job_config=_bq.QueryJobConfig(query_parameters=[
        _bq.ScalarQueryParameter('alert_type', 'STRING', alert_type),
    ]))
    out = {}
    for row in job.result():
        out.setdefault((row.bucket_key, row.category), set()).add(row.ticket_id)
    return out


def _write_snapshot(bq, alert_type, cur_by_key):
    """REPLACE previous rows for this alert_type with the current snapshot.
    cur_by_key: {(bucket_key, category): iterable_of_ticket_ids}. Bracketing
    the delete+insert in one BQ script keeps them atomic."""
    from google.cloud import bigquery as _bq
    rows = []
    for (bucket_key, category), tids in cur_by_key.items():
        for tid in tids:
            rows.append({
                'alert_type': alert_type,
                'bucket_key': bucket_key,
                'category': category,
                'ticket_id': tid,
            })
    # Delete first (always), then insert if we have rows.
    bq.query(
        f"DELETE FROM `{SNAPSHOT_TABLE}` WHERE alert_type = @alert_type",
        job_config=_bq.QueryJobConfig(query_parameters=[
            _bq.ScalarQueryParameter('alert_type', 'STRING', alert_type),
        ]),
    ).result()
    if not rows:
        return
    ts = f"CURRENT_TIMESTAMP()"
    # Build a single INSERT with values — snapshot is small (few hundred rows max).
    values = []
    params = []
    for i, r in enumerate(rows):
        values.append(
            f"(@at_{i}, @bk_{i}, @ca_{i}, @ti_{i}, {ts})"
        )
        params.extend([
            _bq.ScalarQueryParameter(f'at_{i}', 'STRING', r['alert_type']),
            _bq.ScalarQueryParameter(f'bk_{i}', 'STRING', r['bucket_key']),
            _bq.ScalarQueryParameter(f'ca_{i}', 'STRING', r['category']),
            _bq.ScalarQueryParameter(f'ti_{i}', 'STRING', r['ticket_id']),
        ])
    bq.query(
        f"INSERT INTO `{SNAPSHOT_TABLE}` "
        f"(alert_type, bucket_key, category, ticket_id, snapshot_ts) VALUES "
        + ",".join(values),
        job_config=_bq.QueryJobConfig(query_parameters=params),
    ).result()


def _moved_out(prev_snapshot, bucket_key, category, current_ids):
    """|prev_ids − current_ids| for a single (bucket, category) cell."""
    prev = prev_snapshot.get((bucket_key, category), set())
    return len(prev - set(current_ids))


# ==================== BUCKET STITCH ====================

def _bucket_open_items(mcp, bucket):
    """OPEN alert: source is Trinity bucket_id; keep only status='OPEN'. Returns full
    MCP items so downstream can extract IDs AND per-ticket assignment (assigned_to /
    team) without a second call."""
    if not bucket['open_bucket_id']:
        return []
    return mcp.list_tickets_all(
        expected_status='OPEN',
        bucket_id=bucket['open_bucket_id'],
        status='OPEN',
    )


def _bucket_pending_items(mcp, bucket):
    """PENDING alert: source is level or tags (admin buckets return 0 pending). Returns
    full MCP items (see _bucket_open_items)."""
    if bucket['pending_level']:
        return mcp.list_tickets_all(
            expected_status='PENDING',
            status='PENDING',
            level=bucket['pending_level'],
        )
    if bucket['pending_tags']:
        return mcp.list_tickets_all(
            expected_status='PENDING',
            status='PENDING',
            tags=bucket['pending_tags'],
        )
    return []


def _assignment_label(mcp_item):
    """Prefer assigned agent's local-part (\"vishal.t@emergent.sh\" -> \"vishal.t\").
    Fall back to team name (typical for L3 team-routed tickets with no individual
    owner). None when both are absent."""
    a = mcp_item.get('assigned_to')
    if a:
        return a.split('@', 1)[0] if '@' in a else a
    team = mcp_item.get('team') or {}
    tname = team.get('name')
    if tname:
        return 'team: %s' % tname
    return None


def _intersect_and_dedupe(mcp_ids_by_bucket, enrichment_by_id, buckets):
    """For each bucket in precedence order (lowest precedence wins), assign each
    ticket_id that (a) came from MCP for that bucket AND (b) exists in ENRICH.
    Each ticket ends up in AT MOST one bucket."""
    assigned = {}  # ticket_id -> bucket dict
    ordered = sorted(buckets, key=lambda b: b['precedence'])
    for b in ordered:
        for tid in mcp_ids_by_bucket.get(b['display_order'], []):
            if tid in assigned:
                continue
            if tid not in enrichment_by_id:
                continue  # not cohort — exclude
            assigned[tid] = b
    return assigned


# ==================== RENDERING ====================

def _mention_prefix(channel_tag):
    """Prepend @-mention to master text only if config supplied a non-empty tag."""
    return '%s ' % channel_tag if channel_tag else ''


def _master_table(header_cols, data_rows, label_w=16):
    """Render an aligned Slack code-block table for master.
    header_cols: (title_col, right_col_1, right_col_2). Right widths derived from titles."""
    tc, r1_title, r2_title = header_cols
    r1_w = max(len(r1_title), 4)
    r2_w = max(len(r2_title), 4)
    lines = ['```']
    lines.append(f"{tc:<{label_w}}  {r1_title:>{r1_w}}  {r2_title:>{r2_w}}")
    for label, v1, v2 in data_rows:
        lines.append(f"{label:<{label_w}}  {v1:>{r1_w}}  {v2:>{r2_w}}")
    lines.append('```')
    return '\n'.join(lines)


def _fmt_cell(n, k):
    """Render `n(k)` if k>0, else `n`. Empty-string for both zero to keep table light."""
    if n == 0 and k == 0:
        return '0'
    return f"{n}({k})" if k > 0 else str(n)


def _classify_marker(r, bucket):
    """Return one of 'red' | 'yellow' | 'green' — matches _breach_marker()."""
    if _breach_clock_hrs(r, bucket) < bucket['sla_hours']:
        return 'green'
    return 'yellow' if r.get('has_human_reply') else 'red'


def _master_table_open(buckets, per_bucket, prev_snapshot):
    """OPEN master table: BUCKET / OPEN / RED / YELLOW / WITHIN-SLA. Each cell is
    `n(k)` where k = tickets that were in that (bucket, category) at the previous
    OPEN alert but not now. Breaching is split into red (no human reply yet) and
    yellow (has human reply, slipped past SLA). Also returns the current-snapshot
    map for persistence.
    """
    label_w = max(len(b['label']) for b in buckets) if buckets else 16
    label_w = max(label_w, len('TOTAL'), 16)
    red_title = '🔴 (no reply)'
    yel_title = '🟡 (replied)'
    open_w = max(len('OPEN'), 7)
    red_w = max(len(red_title), 7)
    yel_w = max(len(yel_title), 7)
    wi_w = max(len('WITHIN-SLA'), 10)
    header = (
        f"{'BUCKET':<{label_w}}  {'OPEN':>{open_w}}  "
        f"{red_title:>{red_w}}  {yel_title:>{yel_w}}  {'WITHIN-SLA':>{wi_w}}"
    )
    lines = ['```', header]

    tot_o = tot_r = tot_y = tot_w = 0
    total_open_ids = []
    total_red_ids = []
    total_yellow_ids = []
    total_within_ids = []
    cur_by_key = {}
    for b in buckets:
        bkey = str(b['display_order'])
        rows = per_bucket.get(b['display_order'], [])
        open_ids = [r.get('ticket_id') for r in rows if r.get('ticket_id')]
        red_ids = [r.get('ticket_id') for r in rows
                   if _classify_marker(r, b) == 'red']
        yellow_ids = [r.get('ticket_id') for r in rows
                      if _classify_marker(r, b) == 'yellow']
        within_ids = [r.get('ticket_id') for r in rows
                      if _classify_marker(r, b) == 'green']
        n = len(open_ids)
        n_r = len(red_ids); n_y = len(yellow_ids); n_w = len(within_ids)
        k_o = _moved_out(prev_snapshot, bkey, 'total', open_ids)
        k_r = _moved_out(prev_snapshot, bkey, 'red', red_ids)
        k_y = _moved_out(prev_snapshot, bkey, 'yellow', yellow_ids)
        k_w = _moved_out(prev_snapshot, bkey, 'within', within_ids)
        cur_by_key[(bkey, 'total')] = set(open_ids)
        cur_by_key[(bkey, 'red')] = set(red_ids)
        cur_by_key[(bkey, 'yellow')] = set(yellow_ids)
        cur_by_key[(bkey, 'within')] = set(within_ids)
        total_open_ids.extend(open_ids)
        total_red_ids.extend(red_ids)
        total_yellow_ids.extend(yellow_ids)
        total_within_ids.extend(within_ids)
        tot_o += n; tot_r += n_r; tot_y += n_y; tot_w += n_w
        lines.append(
            f"{b['label']:<{label_w}}  {_fmt_cell(n, k_o):>{open_w}}  "
            f"{_fmt_cell(n_r, k_r):>{red_w}}  {_fmt_cell(n_y, k_y):>{yel_w}}  "
            f"{_fmt_cell(n_w, k_w):>{wi_w}}"
        )
    tot_o_k = _moved_out(prev_snapshot, '__total__', 'total', total_open_ids)
    tot_r_k = _moved_out(prev_snapshot, '__total__', 'red', total_red_ids)
    tot_y_k = _moved_out(prev_snapshot, '__total__', 'yellow', total_yellow_ids)
    tot_w_k = _moved_out(prev_snapshot, '__total__', 'within', total_within_ids)
    cur_by_key[('__total__', 'total')] = set(total_open_ids)
    cur_by_key[('__total__', 'red')] = set(total_red_ids)
    cur_by_key[('__total__', 'yellow')] = set(total_yellow_ids)
    cur_by_key[('__total__', 'within')] = set(total_within_ids)
    lines.append(
        f"{'TOTAL':<{label_w}}  {_fmt_cell(tot_o, tot_o_k):>{open_w}}  "
        f"{_fmt_cell(tot_r, tot_r_k):>{red_w}}  {_fmt_cell(tot_y, tot_y_k):>{yel_w}}  "
        f"{_fmt_cell(tot_w, tot_w_k):>{wi_w}}"
    )
    lines.append('```')
    lines.append(
        "_🔴 = breaching SLA & no human reply yet · 🟡 = breaching SLA & has a human "
        "reply (slipped) · WITHIN-SLA = 🟢. Bracket = tickets that were in that row "
        "at the previous alert but not now. SLA clock = time since last human agent "
        "reply for L1/L2/Expo; time since ticket last opened for L3._"
    )
    # Total breaching (red+yellow) returned so callers/log lines can still surface a
    # single "breaching" count without recomputing.
    return '\n'.join(lines), tot_o, tot_r + tot_y, tot_w, cur_by_key


def _master_table_pending(buckets, per_bucket, idle_hours, prev_snapshot):
    """PENDING master table: BUCKET / PENDING / IDLE>=Nh. Cells are `n(k)` where k
    is moved-out-since-last-PENDING-alert. Also returns per-bucket current
    snapshot for persistence."""
    label_w = max(len(b['label']) for b in buckets) if buckets else 16
    label_w = max(label_w, len('TOTAL'), 16)
    idle_title = f'IDLE>={idle_hours}h'
    p_w = max(len('PENDING'), 7)
    i_w = max(len(idle_title), 7)
    header = (
        f"{'BUCKET':<{label_w}}  {'PENDING':>{p_w}}  {idle_title:>{i_w}}"
    )
    lines = ['```', header]
    tot_p = tot_i = 0
    cur_by_key = {}
    total_pending_ids = []
    total_idle_ids = []
    for b in buckets:
        bkey = str(b['display_order'])
        rows = per_bucket.get(b['display_order'], [])
        pending_ids = [r.get('ticket_id') for r in rows if r.get('ticket_id')]
        idle_ids = [r.get('ticket_id') for r in rows
                    if _hrs_raw(r.get('pending_idle_hrs')) >= idle_hours]
        n = len(pending_ids)
        n_i = len(idle_ids)
        k_p = _moved_out(prev_snapshot, bkey, 'total', pending_ids)
        k_i = _moved_out(prev_snapshot, bkey, 'idle', idle_ids)
        cur_by_key[(bkey, 'total')] = set(pending_ids)
        cur_by_key[(bkey, 'idle')] = set(idle_ids)
        total_pending_ids.extend(pending_ids)
        total_idle_ids.extend(idle_ids)
        tot_p += n; tot_i += n_i
        lines.append(
            f"{b['label']:<{label_w}}  {_fmt_cell(n, k_p):>{p_w}}  "
            f"{_fmt_cell(n_i, k_i):>{i_w}}"
        )
    tot_p_k = _moved_out(prev_snapshot, '__total__', 'total', total_pending_ids)
    tot_i_k = _moved_out(prev_snapshot, '__total__', 'idle', total_idle_ids)
    cur_by_key[('__total__', 'total')] = set(total_pending_ids)
    cur_by_key[('__total__', 'idle')] = set(total_idle_ids)
    lines.append(
        f"{'TOTAL':<{label_w}}  {_fmt_cell(tot_p, tot_p_k):>{p_w}}  "
        f"{_fmt_cell(tot_i, tot_i_k):>{i_w}}"
    )
    lines.append('```')
    lines.append(
        "_Number in brackets = tickets that were in that row at the previous alert "
        "but not now. Idle clock = hours since ticket was last updated._"
    )
    return '\n'.join(lines), tot_p, tot_i, cur_by_key


def _breach_marker(r, bucket):
    """3-state marker driven by (a) breach vs within SLA, and (b) whether the
    ticket has had a human reply. Applies to ALL buckets (L3 included) —
    yellow-vs-red is orthogonal to the L3 breach clock choice.
      🟢 within SLA
      🟡 breaching SLA but a human reply exists (slipped after warming)
      🔴 breaching SLA and NO human reply yet (never touched — worst case)
    """
    if _breach_clock_hrs(r, bucket) < bucket['sla_hours']:
        return '🟢'
    return '🟡' if r.get('has_human_reply') else '🔴'


def _reply_gap_disp(r):
    """Reply-gap fragment shown at the start of every ticket line (all buckets):
      • has_human_reply=True  -> "reply gap Xh"
      • otherwise             -> "no reply yet Xh"  (X = open_since_hrs)
    """
    if r.get('has_human_reply'):
        return f"reply gap {_hrs(r.get('hrs_since_last_human_reply'))}h"
    return f"no reply yet {_hrs(r.get('open_since_hrs'))}h"


def _ticket_line_open(n, r, bucket):
    """Numbered OPEN ticket entry — 2 lines + separator (separator omitted by caller
    after the last ticket in a reply). Line shape (all buckets, L3 included):
      "N. <marker><warmup?> <link> · <reply-gap> · <email> · open Xh (age Yh) · ..."
    """
    age = _hrs(r.get('age_hrs'))
    open_since = _hrs(r.get('open_since_hrs'))
    marker = _breach_marker(r, bucket)
    warmup = ' ⚠️' if _warmup_due(r) else ''
    ticket_url = current_host(r.get('ticket_url'))
    assignee = r.get('_assignee') or 'unassigned'
    return [
        (
            f"{n}. {marker}{warmup} <{ticket_url}|#{_num(r.get('num'))}> · "
            f"{_reply_gap_disp(r)} · "
            f"{r.get('email') or '—'} · open {open_since}h (age {age}h) · "
            f"reopen×{_num(r.get('reopen_count'))} · LTV ${_ltv(r.get('ltv')):,.0f} · "
            f"{r.get('country') or '—'} · {assignee}"
        ),
        f"   {r.get('subject') or ''}",
    ]


def _ticket_line_pending(n, r, idle_hours):
    # No warm-up ⚠️ here — that marker is scoped to the OPEN alert. PENDING tickets
    # are waiting on the customer and carry their own idle>=48h follow-up flag.
    idle = _hrs(r.get('pending_idle_hrs'))  # display only
    age = _hrs(r.get('age_hrs'))
    marker = '🔴' if _hrs_raw(r.get('pending_idle_hrs')) >= idle_hours else '🟢'
    ticket_url = current_host(r.get('ticket_url'))
    assignee = r.get('_assignee') or 'unassigned'
    return [
        (
            f"{n}. {marker} <{ticket_url}|#{_num(r.get('num'))}> · "
            f"{r.get('email') or '—'} · pending, idle {idle}h (age {age}h) · "
            f"reopen×{_num(r.get('reopen_count'))} · LTV ${_ltv(r.get('ltv')):,.0f} · "
            f"{r.get('country') or '—'} · {assignee}"
        ),
        f"   {r.get('subject') or ''}",
    ]


def _chunk(seq, size):
    for i in range(0, len(seq), size):
        yield seq[i:i + size]


def _emit_bucket_thread_open(channel, header_text, rows_sorted, bucket, inline_rows):
    """Post the bucket header as a top-level channel message, then paginated numbered
    tickets under it as thread replies to that header."""
    header_ts = slack_post(channel, header_text)
    time.sleep(THREAD_PACE_SECONDS)
    total = len(rows_sorted)
    for chunk_i, chunk in enumerate(_chunk(rows_sorted, inline_rows)):
        start_n = chunk_i * inline_rows + 1
        end_n = start_n + len(chunk) - 1
        body_lines = []
        if chunk_i > 0:
            body_lines.append(f"…continued ({start_n}–{end_n} of {total})")
        for idx_within, r in enumerate(chunk):
            n = start_n + idx_within
            body_lines.extend(_ticket_line_open(n, r, bucket))
            if n < total:
                body_lines.append('   ──────────')
        slack_post(channel, '\n'.join(body_lines), thread_ts=header_ts)
        time.sleep(THREAD_PACE_SECONDS)


def _emit_bucket_thread_pending(channel, header_text,
                                 idle_rows, waiting_rows, idle_hours, inline_rows):
    """PENDING per-bucket: header posted as its own top-level channel message; idle-first
    sub-header + tickets, then waiting sub-header + tickets, all as thread replies to that
    header. Numbering flows continuously across sub-groups; overflow paginates by inline_rows."""
    header_ts = slack_post(channel, header_text)
    time.sleep(THREAD_PACE_SECONDS)

    # Build a flat list of "entries" where each entry is either a sub-header string
    # or a ticket row. Track ticket count for continuous numbering.
    entries = []
    if idle_rows:
        entries.append(('_sub_', f"— needs follow-up / close (idle >= {idle_hours}h)"))
        for r in idle_rows:
            entries.append(('_tkt_', r))
    if waiting_rows:
        entries.append(('_sub_', '— waiting'))
        for r in waiting_rows:
            entries.append(('_tkt_', r))
    total = idle_rows and len(idle_rows) or 0
    total += waiting_rows and len(waiting_rows) or 0

    # Chunk by tickets seen — sub-headers travel with the ticket immediately after them.
    reply_lines = []
    reply_n_first = 1
    n = 0  # tickets emitted so far (across all replies in this bucket)
    tickets_in_reply = 0

    def _flush(is_continuation):
        nonlocal reply_lines, tickets_in_reply, reply_n_first
        if not reply_lines:
            return
        body = []
        if is_continuation:
            end_n = reply_n_first + tickets_in_reply - 1
            body.append(f"…continued ({reply_n_first}–{end_n} of {total})")
        body.extend(reply_lines)
        slack_post(channel, '\n'.join(body), thread_ts=header_ts)
        time.sleep(THREAD_PACE_SECONDS)
        reply_lines = []
        reply_n_first = n + 1
        tickets_in_reply = 0

    i = 0
    reply_count = 0
    while i < len(entries):
        kind, payload = entries[i]
        if kind == '_sub_':
            reply_lines.append(payload)
            i += 1
            continue
        # ticket
        n += 1
        r = payload
        reply_lines.extend(_ticket_line_pending(n, r, idle_hours))
        if n < total:
            reply_lines.append('   ──────────')
        tickets_in_reply += 1
        i += 1
        if tickets_in_reply >= inline_rows:
            _flush(is_continuation=reply_count > 0)
            reply_count += 1
    _flush(is_continuation=reply_count > 0)


# ==================== MAIN TASKS ====================

def _load_config():
    """Read the JSON config file (channel / secret / buckets / trigger hours) + the
    Trinity MCP key from Secret Manager. Called on every tick; lightweight (no ENRICH, no MCP)."""
    from utils.paths import read_config
    from utils.secrets import get_secret
    cfg = read_config(CONFIG_PATH)
    if not cfg.get('enabled', True):
        raise Exception('%s disabled via config' % CONFIG_PATH)
    globals_ = {
        'channel_id': ENV_CHANNEL_OVERRIDE or cfg.get('channel_id'),
        'channel_tag': (cfg.get('channel_tag') or '').strip(),
        'trinity_api_key': get_secret(cfg['secret_name']),
        'enrichment_query_id': int(cfg['enrichment_query_id']),
        'inline_rows': int(cfg.get('inline_rows') or 30),
        'pending_idle_hours': int(cfg.get('pending_idle_hours') or 48),
        'open_trigger_hours': {int(h) for h in cfg.get('open_trigger_hours', [])},
        'pending_trigger_hours': {int(h) for h in cfg.get('pending_trigger_hours', [])},
    }
    if not globals_['channel_id']:
        raise Exception('CONFIG: no channel_id')
    buckets = []
    for i, b in enumerate(cfg.get('buckets', [])):
        buckets.append({
            'display_order': int(b.get('display_order', i)),
            'label': b.get('label'),
            'precedence': int(b['precedence']),
            'sla_hours': int(b['sla_hours']),
            'open_bucket_id': (b.get('open_bucket_id') or '').strip() or None,
            'pending_level': (b.get('pending_level') or '').strip() or None,
            'pending_tags': _split_csv(b.get('pending_tags')),
        })
    buckets.sort(key=lambda b: b['display_order'])
    logger.info(
        'CONFIG(file): channel=%s buckets=%d open_hours=%s pending_hours=%s',
        globals_['channel_id'], len(buckets),
        sorted(globals_['open_trigger_hours']),
        sorted(globals_['pending_trigger_hours']),
    )
    return globals_, buckets


def _load_enrichment_and_mcp(globals_):
    """Expensive: ENRICH Redash query + Trinity MCP session init. Called ONLY
    after a task has passed its trigger-hour gate."""
    enrichment = _fetch_enrichment(globals_['enrichment_query_id'])
    mcp = TrinityMCP(TRINITY_MCP_URL, globals_['trinity_api_key'])
    return mcp, enrichment


def _gate(trigger_hours, force):
    hour = pendulum.now('Asia/Kolkata').hour
    if force:
        return True
    if not trigger_hours:
        return False
    return hour in trigger_hours


def run_open_alert(**context):
    from utils.bq import get_bq_client

    logger.info('=' * 60)
    logger.info('TOP-2000 OPEN ALERT — STARTING')
    logger.info('=' * 60)

    globals_, buckets = _load_config()
    if not _gate(globals_['open_trigger_hours'], FORCE_RUN_OPEN):
        logger.info(
            'OPEN alert: hour %d not in trigger %s -> skip',
            pendulum.now('Asia/Kolkata').hour, sorted(globals_['open_trigger_hours']),
        )
        return

    mcp, enrichment = _load_enrichment_and_mcp(globals_)

    # Source per-bucket OPEN ticket items from Trinity (full items so we can pull
    # per-ticket assignment info without a second call).
    mcp_items_by_bucket = {}
    for b in buckets:
        items = _bucket_open_items(mcp, b)
        mcp_items_by_bucket[b['display_order']] = items
        logger.info('  MCP open  %s (bucket_id=%s): %d ticket(s)',
                    b['label'], b['open_bucket_id'], len(items))

    # Intersect + dedupe by precedence (IDs only).
    mcp_ids_by_bucket = {
        do: [it.get('id') for it in items if it.get('id')]
        for do, items in mcp_items_by_bucket.items()
    }
    assigned = _intersect_and_dedupe(mcp_ids_by_bucket, enrichment, buckets)

    # Merge assignee (assigned agent, or team fallback) onto the enrichment rows we're
    # about to render. Any bucket appearance is fine — take the first seen per tid.
    assignee_by_tid = {}
    for items in mcp_items_by_bucket.values():
        for it in items:
            tid = it.get('id')
            if tid and tid not in assignee_by_tid:
                assignee_by_tid[tid] = _assignment_label(it)
    for tid in assigned:
        enrichment[tid]['_assignee'] = assignee_by_tid.get(tid)

    # Group into per-bucket lists. Sort severity-first (🔴 red > 🟡 yellow > 🟢 green)
    # then by breach clock DESC within each severity, so red tickets always lead each
    # bucket thread regardless of their absolute clock value.
    _SEVERITY_RANK = {'red': 0, 'yellow': 1, 'green': 2}
    per_bucket = {}
    bucket_by_do = {b['display_order']: b for b in buckets}
    for tid, b in assigned.items():
        per_bucket.setdefault(b['display_order'], []).append(enrichment[tid])
    for do, rows in per_bucket.items():
        bkt = bucket_by_do[do]
        rows.sort(key=lambda r: (
            _SEVERITY_RANK[_classify_marker(r, bkt)],
            -_breach_clock_hrs(r, bkt),
        ))

    # Load previous snapshot for moved-out counts, then render.
    bq = get_bq_client()
    _ensure_snapshot_table(bq)
    prev_snapshot = _load_prev_snapshot(bq, 'OPEN')

    now_ist = pendulum.now('Asia/Kolkata').strftime('%H:%M')
    table_text, tot_o, tot_b, tot_w, cur_by_key = _master_table_open(
        buckets, per_bucket, prev_snapshot,
    )
    master_header = f"{_mention_prefix(globals_['channel_tag'])}*Top-2000 Support — OPEN tickets — {now_ist} IST*"
    master_text = master_header + '\n' + table_text
    master_ts = slack_post(globals_['channel_id'], master_text)
    logger.info('  master posted (ts=%s) — total %d open (%d breaching, %d within)',
                master_ts, tot_o, tot_b, tot_w)

    # Persist snapshot BEFORE bucket-thread posts (they're the slow, retryable part;
    # snapshot state should reflect what the master table just reported regardless of
    # whether every bucket thread succeeded).
    _write_snapshot(bq, 'OPEN', cur_by_key)

    if tot_o == 0:
        logger.info('TOP-2000 OPEN ALERT — COMPLETE (empty run)')
        return

    # Per-bucket: each header posted as its own top-level channel message with its
    # tickets threaded under it, in display_order (skip empty). rows is already sorted
    # severity-first (red > yellow > green).
    for b in buckets:
        rows = per_bucket.get(b['display_order'], [])
        if not rows:
            continue
        markers = [_classify_marker(r, b) for r in rows]
        n_red = markers.count('red')
        n_yel = markers.count('yellow')
        n_grn = markers.count('green')
        top_emoji = '🔴' if n_red else ('🟡' if n_yel else '🟢')
        clock_desc = 'human-reply gap' if not _is_l3(b) else 'open time'
        header = (
            f"{top_emoji} *{b['label']}* — {len(rows)} open · "
            f"🔴 {n_red} (breaching, no reply yet) · "
            f"🟡 {n_yel} (breaching, has reply) · "
            f"🟢 {n_grn} within SLA "
            f"(SLA >= {b['sla_hours']}h {clock_desc})"
        )
        _emit_bucket_thread_open(
            globals_['channel_id'], header, rows,
            b, globals_['inline_rows'],
        )

    logger.info('TOP-2000 OPEN ALERT — COMPLETE (posted %d ticket(s))', tot_o)


def run_pending_alert(**context):
    from utils.bq import get_bq_client

    logger.info('=' * 60)
    logger.info('TOP-2000 PENDING ALERT — STARTING')
    logger.info('=' * 60)

    globals_, buckets = _load_config()
    if not _gate(globals_['pending_trigger_hours'], FORCE_RUN_PENDING):
        logger.info(
            'PENDING alert: hour %d not in trigger %s -> skip',
            pendulum.now('Asia/Kolkata').hour, sorted(globals_['pending_trigger_hours']),
        )
        return

    mcp, enrichment = _load_enrichment_and_mcp(globals_)
    idle_hours = globals_['pending_idle_hours']

    # Source per-bucket PENDING ticket items from Trinity (level or tags). Full items
    # so we can extract assignment info without another call.
    mcp_items_by_bucket = {}
    for b in buckets:
        items = _bucket_pending_items(mcp, b)
        mcp_items_by_bucket[b['display_order']] = items
        src = b['pending_level'] or ('tags:' + ','.join(b['pending_tags']) if b['pending_tags'] else '—')
        logger.info('  MCP pending %s (%s): %d ticket(s)', b['label'], src, len(items))

    mcp_ids_by_bucket = {
        do: [it.get('id') for it in items if it.get('id')]
        for do, items in mcp_items_by_bucket.items()
    }
    assigned = _intersect_and_dedupe(mcp_ids_by_bucket, enrichment, buckets)

    assignee_by_tid = {}
    for items in mcp_items_by_bucket.values():
        for it in items:
            tid = it.get('id')
            if tid and tid not in assignee_by_tid:
                assignee_by_tid[tid] = _assignment_label(it)
    for tid in assigned:
        enrichment[tid]['_assignee'] = assignee_by_tid.get(tid)

    per_bucket = {}
    for tid, b in assigned.items():
        per_bucket.setdefault(b['display_order'], []).append(enrichment[tid])
    # Sort within bucket by pending_idle_hrs DESC.
    for do in per_bucket:
        per_bucket[do].sort(key=lambda r: _hrs_raw(r.get('pending_idle_hrs')), reverse=True)

    bq = get_bq_client()
    _ensure_snapshot_table(bq)
    prev_snapshot = _load_prev_snapshot(bq, 'PENDING')

    now_ist = pendulum.now('Asia/Kolkata').strftime('%H:%M')
    table_text, tot_p, tot_i, cur_by_key = _master_table_pending(
        buckets, per_bucket, idle_hours, prev_snapshot,
    )
    master_header = (
        f"{_mention_prefix(globals_['channel_tag'])}"
        f"*Top-2000 Support — PENDING tickets — {now_ist} IST*"
    )
    master_text = master_header + '\n' + table_text
    master_ts = slack_post(globals_['channel_id'], master_text)
    logger.info('  master posted (ts=%s) — total %d pending (%d idle>=%dh)',
                master_ts, tot_p, tot_i, idle_hours)

    _write_snapshot(bq, 'PENDING', cur_by_key)

    if tot_p == 0:
        logger.info('TOP-2000 PENDING ALERT — COMPLETE (empty run)')
        return

    for b in buckets:
        rows = per_bucket.get(b['display_order'], [])
        if not rows:
            continue
        idle_rows = [r for r in rows if _hrs_raw(r.get('pending_idle_hrs')) >= idle_hours]
        waiting_rows = [r for r in rows if _hrs_raw(r.get('pending_idle_hrs')) < idle_hours]
        emoji = '🔴' if idle_rows else '🟢'
        header = (
            f"{emoji} *{b['label']}* — {len(rows)} pending · "
            f"{len(idle_rows)} idle (>= {idle_hours}h) · "
            f"{len(waiting_rows)} waiting"
        )
        _emit_bucket_thread_pending(
            globals_['channel_id'], header,
            idle_rows, waiting_rows, idle_hours, globals_['inline_rows'],
        )

    logger.info('TOP-2000 PENDING ALERT — COMPLETE (posted %d ticket(s))', tot_p)


# ==================== DAG DEFINITION ====================

OWNER = 'sarang@emergent.sh'
default_args = {
    'owner': OWNER,
    'depends_on_past': False,
    'start_date': pendulum.datetime(2025, 1, 1, tz='Asia/Kolkata'),
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
    # #analytics-pipeline-alerts + @de-oncall, plus mail to the DE group and the DAG owner
    'on_failure_callback': on_failure(email=[DE_TEAM_EMAIL, OWNER]),
}

dag = DAG(
    'top_2000_ticket_alerts',
    default_args=default_args,
    description='Top-2000 cohort ticket alerts (hybrid Trinity-MCP + BQ). '
                'OPEN alert 2-hourly, PENDING alert daily — both config-driven from Redash 42778.',
    schedule_interval='0 * * * *',  # hourly IST tick; each task self-gates on its trigger hours
    catchup=False,
    is_paused_upon_creation=True,
    tags=['slack_alerting', 'top_2000', 'tickets', 'trinity', 'hourly'],
)

open_alert_task = PythonOperator(
    task_id='send_top_2000_open_alert',
    python_callable=run_open_alert,
    dag=dag,
)

pending_alert_task = PythonOperator(
    task_id='send_top_2000_pending_alert',
    python_callable=run_pending_alert,
    dag=dag,
)

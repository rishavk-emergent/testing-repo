"""
CS SOD Count - Slack DAG (daily, IST)

Posts the "SOD Count" backlog snapshot to cs-associates: a header line plus one line per
bucket (All / L1 / L2 / Expo / L3 needs review / L3 real), e.g.

    SOD Count:
    All - 182
    > L1 - 9
    > L2 - 74
    > Expo - 81
    > L3 needs review - 1
    > L3 real - 26

WHY NOT BIGQUERY: the Trinity BQ mirror (v_tickets) lags on status transitions, so its OPEN
count runs ~2x Trinity's live count — it cannot reproduce the real bucket numbers. So counts are
read LIVE from Trinity's MCP endpoint (ticket_counts per admin bucket); value = open + pending.

CONFIG-DRIVEN (Redash #CONFIG_QUERY_ID) — edit there, no code push:
  Each row = one message line: line_order, label, type ('bucket'|'sum'), bucket_id, indent(0/1).
  Globals on every row: channel_id, channel_name, trinity_api_key.
  * type='bucket' -> DAG calls Trinity ticket_counts(bucket_id); value = open + pending.
  * type='sum'    -> DAG sums the values of the 'bucket' rows (that's how "All" is computed).
  Add / remove / reorder buckets = edit rows in the query.

Schedule: ticks hourly (Asia/Kolkata) but only posts on the config's trigger_hours (default
6,11,16,21 IST) — edit trigger_hours in Redash, no code change. Channel: from config
(cs-associates); override CS_SOD_SLACK_CHANNEL env for testing, CS_SOD_FORCE_RUN=1 to bypass the gate.
"""

from datetime import timedelta
import logging, os, json, time

import pendulum
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

from utils.slack.slack_config import (
    REDASH_API_KEY, REDASH_BASE_URL,
    SLACK_BOT_TOKEN_ALERTS as SLACK_BOT_TOKEN,
)

logger = logging.getLogger(__name__)

# ==================== CONFIG ====================
ENV_CHANNEL_OVERRIDE = os.getenv('CS_SOD_SLACK_CHANNEL')   # set to a test channel for dry runs; unset in prod
FORCE_RUN            = os.getenv('CS_SOD_FORCE_RUN') == '1'   # bypass the trigger-hour gate (manual/test runs)
FALLBACK_CHANNEL     = 'C0B075CBPS7'                        # cs-associates
CONFIG_QUERY_ID      = 40628                                # (legacy; config now in the JSON below)
CONFIG_PATH          = 'cs_reports/cs_sod_counts.json'      # channel_id / secret_name / sections (edit JSON, no code push)
TRINITY_MCP_URL      = 'https://trinity-base.int.apis.emergentagent.com/api/mcp/'   # base URL lives in code
TRINITY_UI_URL       = 'https://trinity-base.int.apis.emergentagent.com'   # ticket-link base (built in code from bucket_id; config 'link' column ignored)
COUNT_STATUSES       = ('open',)                            # value per bucket = sum of these (open tickets only)


# ==================== REDASH (config) ====================

def redash_run(query_id, max_wait=90):
    h = {'Authorization': 'Key %s' % REDASH_API_KEY, 'Content-Type': 'application/json'}
    job = requests.post('%s/api/queries/%s/results' % (REDASH_BASE_URL, query_id),
                        json={'parameters': {}, 'max_age': 0}, headers=h, timeout=60).json()
    if 'query_result' in job:
        return job['query_result']['data']['rows']
    jid = job['job']['id']
    for _ in range(max_wait):
        jr = requests.get('%s/api/jobs/%s' % (REDASH_BASE_URL, jid), headers=h, timeout=30).json()['job']
        if jr['status'] in (3, 4):
            if jr['status'] == 4:
                raise Exception('Redash config query %s failed: %s' % (query_id, jr.get('error')))
            rid = jr['query_result_id']
            return requests.get('%s/api/query_results/%s.json' % (REDASH_BASE_URL, rid),
                                headers=h, timeout=30).json()['query_result']['data']['rows']
        time.sleep(2)
    raise Exception('Redash config query %s timed out' % query_id)


# ==================== TRINITY MCP (live counts) ====================

def _mcp_parse(text):
    if text.strip().startswith('{'):
        return json.loads(text)
    for line in text.splitlines():          # SSE
        if line.startswith('data:'):
            try:
                return json.loads(line[5:].strip())
            except Exception:
                pass
    raise Exception('unparseable MCP response: %s' % text[:200])


class TrinityMCP:
    """Minimal MCP-over-HTTP client: initialize once, then call ticket_counts per bucket."""

    def __init__(self, url, api_key):
        self.url = url
        self.h = {'Authorization': 'Bearer %s' % api_key,
                  'Content-Type': 'application/json',
                  'Accept': 'application/json, text/event-stream'}
        init = requests.post(self.url, headers=self.h, timeout=30, json={
            'jsonrpc': '2.0', 'id': 1, 'method': 'initialize',
            'params': {'protocolVersion': '2024-11-05', 'capabilities': {},
                       'clientInfo': {'name': 'cs-sod-counts', 'version': '1'}}})
        sid = init.headers.get('Mcp-Session-Id')
        if sid:
            self.h['Mcp-Session-Id'] = sid
        requests.post(self.url, headers=self.h, timeout=30,
                      json={'jsonrpc': '2.0', 'method': 'notifications/initialized', 'params': {}})

    def _tool(self, name, args):
        r = requests.post(self.url, headers=self.h, timeout=30, json={
            'jsonrpc': '2.0', 'id': 2, 'method': 'tools/call',
            'params': {'name': name, 'arguments': args}})
        data = _mcp_parse(r.text)
        if data.get('error'):
            raise Exception('Trinity %s error: %s' % (name, data['error']))
        return json.loads(data['result']['content'][0]['text'])

    def ticket_counts(self, bucket_id):
        return self._tool('ticket_counts', {'bucket_id': bucket_id})   # {open, pending, ...}

    def bucket_ticket_ids(self, bucket_id, page=1000):
        """Set of ticket ids in the bucket (open per bucket rule), following pagination."""
        ids, cursor = set(), None
        for _ in range(50):   # safety cap
            args = {'bucket_id': bucket_id, 'limit': page}
            if cursor:
                args['cursor'] = cursor
            d = self._tool('list_tickets', args)
            for it in d.get('items', []):
                if it.get('id'):
                    ids.add(it['id'])
            cursor = d.get('next_cursor')
            if not cursor:
                break
        return ids


# ==================== SLACK ====================

def slack_post(channel, text):
    d = requests.post('https://slack.com/api/chat.postMessage',
                      headers={'Authorization': 'Bearer %s' % SLACK_BOT_TOKEN,
                               'Content-Type': 'application/json; charset=utf-8'},
                      json={'channel': channel, 'text': text, 'unfurl_links': False,
                            'unfurl_media': False}, timeout=30).json()
    if not d.get('ok'):
        raise Exception('chat.postMessage failed: %s' % d.get('error'))
    return d['ts']


# ==================== MAIN TASK ====================

def run_cs_sod_counts(**context):
    logger.info('=' * 60)
    logger.info('CS SOD COUNT')
    logger.info('=' * 60)

    from utils.paths import read_config
    from utils.secrets import get_secret
    cfg = read_config(CONFIG_PATH)
    if not cfg.get('enabled', True):
        logger.info('%s disabled via config, skipping', CONFIG_PATH); return
    rows = cfg.get('sections') or []
    if not rows:
        logger.info('SOD: config has no sections')
        return
    for i, r in enumerate(rows):
        r.setdefault('line_order', i)   # section order = line_order (fires on native schedule now)
    channel = ENV_CHANNEL_OVERRIDE or cfg.get('channel_id') or FALLBACK_CHANNEL
    api_key = get_secret(cfg['secret_name'])   # Trinity MCP key from Secret Manager

    # [1] live counts per bucket from Trinity (open only)
    mcp = TrinityMCP(TRINITY_MCP_URL, api_key)
    values, label_to_bid = {}, {}
    for r in rows:
        if r.get('type') == 'bucket' and r.get('bucket_id'):
            c = mcp.ticket_counts(r['bucket_id'])
            v = sum(int(c.get(s, 0) or 0) for s in COUNT_STATUSES)
            values[r['line_order']] = v
            label_to_bid[(r.get('label') or '').strip()] = r['bucket_id']
            logger.info('      %s = %d (%s)', r.get('label'), v, c)

    # [2] resolve 'sum' rows as a DISTINCT UNION of the member buckets' tickets (buckets overlap,
    #     so we dedupe ticket ids instead of adding counts). Members = sum_members labels.
    for r in rows:
        if r.get('type') == 'sum':
            members = [m.strip() for m in (r.get('sum_members') or '').split(',') if m.strip()]
            union = set()
            for m in members:
                bid = label_to_bid.get(m)
                if bid:
                    union |= mcp.bucket_ticket_ids(bid)
            values[r['line_order']] = len(union)
            logger.info('      %s = %d (distinct union of %s)', r.get('label'), len(union), members)

    # [3] render message (indent 1 -> Slack quote line)
    today = pendulum.now('Asia/Kolkata').format('D MMM YYYY')
    # Two blocks by indent (rows already sorted by line_order):
    #   quote block  = indent>=1 rows  (rendered under All, below the last one)
    #   flush block  = indent==0 bucket rows (L3 real, ...), appended at the very bottom
    is_flush = lambda r: int(r.get('indent', 0) or 0) == 0 and r.get('type') == 'bucket'
    ordered = [r for r in rows if not is_flush(r)] + [r for r in rows if is_flush(r)]

    lines = ['*SOD Count:*  _(%s)_' % today]
    first_indent = True
    for r in ordered:
        v = values.get(r['line_order'], 0)
        indented = int(r.get('indent', 0) or 0) >= 1
        # extra leading space on the FIRST indented line so it aligns with the rest
        prefix = ('>  ' if first_indent else '> ') if indented else ''
        if indented:
            first_indent = False
        # Build the ticket link in code (new Trinity host) from the row's bucket_id;
        # the config 'link' column points at the retired host, so it's ignored.
        bid = (r.get('bucket_id') or '').strip()
        if bid:
            link = '%s/tickets?bucket=%s' % (TRINITY_UI_URL, bid)
        elif r.get('type') == 'sum':
            link = '%s/tickets' % TRINITY_UI_URL
        else:
            link = (r.get('link') or '').strip()
        value = '<%s|%d>' % (link, v) if link else str(v)
        lines.append('%s%s - %s' % (prefix, r.get('label'), value))
    msg = '\n'.join(lines)

    logger.info('[4] Posting to %s', channel)
    slack_post(channel, msg)
    logger.info('CS SOD COUNT: COMPLETE')


# ==================== DAG DEFINITION ====================

default_args = {
    'owner': 'cs_team',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2025, 1, 1, tz='Asia/Kolkata'),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    'cs_sod_counts_slack',
    default_args=default_args,
    description='Post SOD Count (live Trinity bucket counts) to cs-associates; buckets configured in Redash',
    schedule_interval='0 6,11,16,21 * * *',    # native IST fire hours (was hourly tick + config trigger-hour gate)
    catchup=False,
    is_paused_upon_creation=True,     # posts to cs-associates; unpause after validation
    tags=['slack', 'trinity', 'sod', 'cs_reports', 'cs_team'],
)

PythonOperator(task_id='run_cs_sod_counts', python_callable=run_cs_sod_counts, dag=dag)

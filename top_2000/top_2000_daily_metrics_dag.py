"""
Top-2000 Daily Metrics DAG

Posts a single Slack message at 09:00 IST daily to C0BKCFNCTA7 with the
current-month top-2000 cohort's ticket health.

Sections in the message:
  1. Callouts (only shown when tripped):
       - yesterday closed tickets  > TOP2000_CLOSED_ALERT_THRESHOLD (default 10)
       - yesterday >=10h TTR breaches > TOP2000_SLA10_ALERT_THRESHOLD (default 10)
  2. Ticket metrics table (yesterday / today so far / 7d avg). Each metric has a
     PARENT row with its 7d avg; Open has a "carried over" child (created that
     day, not closed same-day); Closed and Reopened have "same-day"/"carried-over"
     children. Pending shows parent only — its same-day/carried-over split was
     mathematically redundant with the parent given how the Redash query buckets
     by creation-day, so it was dropped from the message.

Data source: Trinity via Redash — edit the SQL there, no PR needed:
  - 42607  [top-2000] daily metrics — 7d rollup (Trinity)

All SLA math uses "active-open TTR" (time in OPEN state only; PENDING and CLOSED
intervals excluded), computed inside the Redash query.

Note: the LOW ECU BALANCE and NO TRAJECTORY sections were temporarily removed
per product decision. Their Redash query IDs are kept below as commented
constants so re-enabling (possibly in a separate channel) is a small change.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta
from typing import Dict, List, Optional, TYPE_CHECKING

from airflow import DAG
from airflow.operators.python import PythonOperator
from utils.alerting import on_failure
from utils.slack.mentions import DE_TEAM_EMAIL

if TYPE_CHECKING:
    from utils.redash import RedashClient

logger = logging.getLogger(__name__)

# ==================== CONFIG ====================

SLACK_CHANNEL_ID = os.getenv('TOP2000_SLACK_CHANNEL', 'C0BKCFNCTA7')

# Redash query IDs (edit the SQL in Redash; DAG re-fetches on every run).
METRICS_QUERY_ID = int(os.getenv('TOP2000_METRICS_QUERY_ID', '42607'))
# TEMP DISABLED — may re-enable in separate channel.
# LOW_ECU_QUERY_ID = int(os.getenv('TOP2000_LOW_ECU_QUERY_ID', '42608'))
# NO_TRAJ_QUERY_ID = int(os.getenv('TOP2000_NO_TRAJ_QUERY_ID', '42609'))

CLOSED_THRESHOLD = int(os.getenv('TOP2000_CLOSED_ALERT_THRESHOLD', '10'))
SLA10_THRESHOLD = int(os.getenv('TOP2000_SLA10_ALERT_THRESHOLD', '10'))
PENDING48_THRESHOLD = int(os.getenv('TOP2000_PENDING48_ALERT_THRESHOLD', '5'))

CONFIG_PATH = 'top_2000/top_2000_daily_metrics.json'  # channel_id / metrics_query_id / thresholds (edit JSON, no code push)


# ==================== FORMATTING ====================

def _avg7d(rows: List[Dict], key: str) -> Optional[float]:
    """Average of days_ago 1..7 for `key`. Skips rows where the field is None."""
    vals = [r.get(key) for r in rows if r.get('days_ago') in range(1, 8)]
    vals = [v for v in vals if v is not None]
    if not vals:
        return None
    return sum(vals) / len(vals)


def _fmt_num(v) -> str:
    """Format a table cell: '—' for None, int for integers, 1dp for floats."""
    if v is None or v == '—':
        return '—'
    if isinstance(v, bool):
        return str(v)
    if isinstance(v, int):
        return f'{v:,}'
    if isinstance(v, float):
        return f'{v:.1f}'
    try:
        f = float(v)
        return f'{int(f):,}' if f.is_integer() else f'{f:.1f}'
    except (TypeError, ValueError):
        return str(v)


# Column widths for the metrics table (LBL / Yesterday / Today / 7d avg).
_LBL_W = 28
_Y_W = 10
_T_W = 8
_AVG_W = 8


def _row_line(label: str, y, t, avg) -> str:
    return f"{label:<{_LBL_W}} {_fmt_num(y):>{_Y_W}} {_fmt_num(t):>{_T_W}} {_fmt_num(avg):>{_AVG_W}}"


def _child_line(sublabel: str, y, t) -> str:
    return _row_line('  · ' + sublabel, y, t, '—')


def build_message(metrics_rows: List[Dict], report_date: str) -> str:
    by_days = {r['days_ago']: r for r in metrics_rows}
    d1 = by_days.get(1, {})
    d0 = by_days.get(0, {})

    closed_d1 = d1.get('closed', 0) or 0
    sla10_d1 = d1.get('sla_breach_10h', 0) or 0
    pending48_d1 = d1.get('pending_breach_48h', 0) or 0

    lines = []
    lines.append(f"📊 *Top-2000 Daily Metrics — {report_date}*")
    lines.append("Cohort: top 2000 by previous-month ECU burn (frozen for month)")
    lines.append("")

    # Callouts
    callouts = []
    if closed_d1 > CLOSED_THRESHOLD:
        callouts.append(f"• Yesterday closed tickets: *{closed_d1}*  (threshold: >{CLOSED_THRESHOLD})")
    if sla10_d1 > SLA10_THRESHOLD:
        callouts.append(
            f"• Yesterday >=10h TTR breaches: *{sla10_d1}*  (threshold: >{SLA10_THRESHOLD})"
        )
    if pending48_d1 > PENDING48_THRESHOLD:
        callouts.append(
            f"• Yesterday pending idle >=48h: *{pending48_d1}*  (threshold: >{PENDING48_THRESHOLD})"
        )
    if callouts:
        lines.append("━" * 55)
        lines.append("🚨 *Callouts*")
        lines.extend(callouts)
        lines.append("━" * 55)
        lines.append("")

    # Ticket metrics table
    lines.append(f"🎫 *TICKET METRICS  [cohort: top 2000]*")
    lines.append("```")
    header = f"{'METRIC':<{_LBL_W}} {'Yesterday':>{_Y_W}} {'Today':>{_T_W}} {'7d avg':>{_AVG_W}}"
    lines.append(header)
    lines.append("─" * len(header))

    def parent(label: str, key: str):
        lines.append(_row_line(label, d1.get(key), d0.get(key), _avg7d(metrics_rows, key)))

    def child(sublabel: str, key: str):
        lines.append(_child_line(sublabel, d1.get(key), d0.get(key)))

    parent('Open (created)', 'opened')
    child('carried over', 'opened_still_open')

    parent('Closed', 'closed')
    child('same-day', 'closed_same_day')
    child('carried-over', 'closed_carried_over')

    parent('Pending', 'pending')

    parent('Reopened', 'reopened')
    child('same-day', 'reopened_same_day')
    child('carried-over', 'reopened_carried_over')

    # Opened by level — grouped rows, no 7d-avg column
    lines.append(_row_line('Opened by level  L1', d1.get('opened_l1'), d0.get('opened_l1'), '—'))
    lines.append(_row_line(' ' * 17 + 'L2', d1.get('opened_l2'), d0.get('opened_l2'), '—'))
    lines.append(_row_line(' ' * 17 + 'L3', d1.get('opened_l3'), d0.get('opened_l3'), '—'))

    # SLA breaches — parents only, both get 7d avg
    parent('SLA breach (>=5h TTR)', 'sla_breach')
    lines.append(_row_line(
        'SLA breach (>=10h TTR) ⚠️',
        d1.get('sla_breach_10h'), d0.get('sla_breach_10h'),
        _avg7d(metrics_rows, 'sla_breach_10h'),
    ))

    # TTR percentiles — Yesterday/Today only
    lines.append(_row_line('TTR p50 (hrs, resolved)', d1.get('p50_ttr_hrs'), d0.get('p50_ttr_hrs'), '—'))
    lines.append(_row_line('TTR p75 (hrs, resolved)', d1.get('p75_ttr_hrs'), d0.get('p75_ttr_hrs'), '—'))
    lines.append(_row_line('Resolved n (TTR pool)', d1.get('resolved_n'), d0.get('resolved_n'), '—'))

    # Pending idle >=48h — parent, 7d avg
    parent('Pending idle >=48h', 'pending_breach_48h')

    lines.append("```")
    lines.append(
        "_SLA breach = created that day with >=5h/>=10h active-open (resolved or not). "
        "TTR p50/p75 = active-open hrs of RESOLVED tickets created that day (recent "
        "days partial). Pending idle >=48h = created that day, now pending, untouched "
        ">=48h. Active-open excludes pending/closed time._"
    )
    lines.append("")

    lines.append(f"_Generated {datetime.utcnow().strftime('%Y-%m-%d %H:%M UTC')} · dag: `top_2000_daily_metrics`_")
    return "\n".join(lines)


# ==================== SLACK SEND HELPERS ====================

# ==================== MAIN TASK ====================

def _fetch(redash: RedashClient, query_id: int, label: str) -> List[Dict]:
    rows = redash.fetch_query_results(query_id=query_id)
    if not rows:
        raise Exception(f"Redash query {query_id} ({label}) returned no rows")
    logger.info(f"  {label}: {len(rows)} rows from query {query_id}")
    return rows


def run_daily_metrics(**context):
    from utils.slack import SlackNotifier
    from utils.redash import RedashClient
    from utils.slack.slack_config import SLACK_BOT_TOKEN_ALERTS as SLACK_BOT_TOKEN

    logger.info("=" * 60)
    logger.info("TOP-2000 DAILY METRICS — STARTING")
    logger.info("=" * 60)

    from utils.paths import read_config
    global SLACK_CHANNEL_ID, METRICS_QUERY_ID, CLOSED_THRESHOLD, SLA10_THRESHOLD, PENDING48_THRESHOLD
    cfg = read_config(CONFIG_PATH)
    if not cfg.get('enabled', True):
        logger.info('%s disabled via config, skipping', CONFIG_PATH); return
    SLACK_CHANNEL_ID    = os.getenv('TOP2000_SLACK_CHANNEL') or cfg.get('channel_id') or SLACK_CHANNEL_ID
    METRICS_QUERY_ID    = int(cfg.get('metrics_query_id') or METRICS_QUERY_ID)
    CLOSED_THRESHOLD    = int(cfg.get('closed_threshold', CLOSED_THRESHOLD))
    SLA10_THRESHOLD     = int(cfg.get('sla10_threshold', SLA10_THRESHOLD))
    PENDING48_THRESHOLD = int(cfg.get('pending48_threshold', PENDING48_THRESHOLD))

    redash = RedashClient()

    metrics_rows = _fetch(redash, METRICS_QUERY_ID, 'metrics')
    # TEMP DISABLED — may re-enable in separate channel.
    # low_ecu_rows = _fetch(redash, LOW_ECU_QUERY_ID, 'low_ecu')
    # no_traj_rows = _fetch(redash, NO_TRAJ_QUERY_ID, 'no_traj')

    now_ist = datetime.utcnow() + timedelta(hours=5, minutes=30)
    report_date = now_ist.strftime('%a, %d %b %Y')

    message = build_message(metrics_rows, report_date)

    slack = SlackNotifier(bot_token=SLACK_BOT_TOKEN, default_channel_id=SLACK_CHANNEL_ID)
    slack.send_message(text=message, channel_id=SLACK_CHANNEL_ID)  # 429/5xx retried inside SlackNotifier (utils.http)

    logger.info("=" * 60)
    logger.info("TOP-2000 DAILY METRICS — COMPLETE")
    logger.info("=" * 60)


# ==================== DAG DEFINITION ====================

OWNER = 'sarang@emergent.sh'
default_args = {
    'owner': OWNER,
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    # #analytics-pipeline-alerts + @de-oncall, plus mail to the DE group and the DAG owner
    'on_failure_callback': on_failure(email=[DE_TEAM_EMAIL, OWNER]),
}

dag = DAG(
    'top_2000_daily_metrics',
    default_args=default_args,
    description='Daily 09:00 IST Slack post of top-2000 ticket metrics (active-open TTR based)',
    # 03:30 UTC = 09:00 IST
    schedule_interval='30 3 * * *',
    catchup=False,
    tags=['slack_alerting', 'top_2000', 'daily', 'metrics'],
)

daily_metrics_task = PythonOperator(
    task_id='send_top_2000_daily_metrics',
    python_callable=run_daily_metrics,
    dag=dag,
)

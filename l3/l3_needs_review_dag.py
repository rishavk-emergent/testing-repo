"""
L3 Needs Review Tickets — Slack DAG (twice daily, IST)

Standalone DAG: twice a day it posts the currently OPEN/PENDING tickets at level L3
tagged `needs_review` as a single flat list (oldest first) to Slack.

SETTINGS live in a JSON config file (no Redash *config* query anymore — migrated off #43945):
  - Config  data/config/l3_reports/l3_needs_review.json -> channel_id (+ enabled)
  - Data    Redash #43946  [L3 Needs Review] data -> date / ticket_number / ticket_url / status
            (the L3 + OPEN/PENDING + needs_review-tag filter; needs_review tag _id = '6a1e3f824898b62618ffd100')

Schedule: the DAG's own schedule_interval fires 11:30 AM / 11:30 PM IST ('30 11,23 * * *') — no more
hourly tick + in-task trigger-hour gate. Change the channel in the JSON; change the ticket filter in #43946.

Env override (tests): L3_NEEDS_REVIEW_SLACK_CHANNEL redirects the channel.

Data source: trinity_database.v_tickets (real-time Trinity view in BigQuery), read via Redash.
Output: one Slack message — each ticket shown with date, age, Trinity link, status.
On a Redash failure the task posts NOTHING and raises (Airflow retries); a genuine zero-ticket
day still posts the "0 needs review" all-clear (the data query always returns >=1 row).
"""

from datetime import datetime, timedelta, timezone
import logging
import os

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

# ==================== CONFIG ====================
from utils.paths import read_config
from utils.slack import RedashClient
from utils.slack.slack_config import (
    REDASH_API_KEY,
    REDASH_BASE_URL,
    SLACK_BOT_TOKEN_ALERTS as SLACK_BOT_TOKEN,
)
from utils.slack.slack_client import SlackNotifier

# Data query stays in Redash (editable, no code push). Settings come from the JSON config.
DATA_QUERY_ID = 43946   # [L3 Needs Review] data -> ticket rows
CONFIG_PATH   = 'l3_reports/l3_needs_review.json'   # channel_id (+ enabled)

DEFAULT_CHANNEL_ID = 'C0B4CHB1PRD'  # #daily-report-l3-escalations (fallback if config lacks channel)
ENV_CHANNEL = os.getenv('L3_NEEDS_REVIEW_SLACK_CHANNEL')   # test override; unset in prod

# Trinity bucket the message header links to (live needs-review view)
TRINITY_BUCKET_URL = 'https://trinity-base.int.apis.emergentagent.com/tickets?bucket=6a1ee9ad5ad901b459b740b0'

IST = timezone(timedelta(hours=5, minutes=30))


# ==================== MESSAGE BUILDER ====================

def _parse_date_for_sort(date_str):
    try:
        return datetime.strptime(date_str.strip(), "%Y-%m-%d").date()
    except Exception:
        return datetime.max.date()


def _format_date_display(date_str):
    try:
        d = datetime.strptime(date_str.strip(), "%Y-%m-%d").date()
        return d.strftime("%d/%m/%Y")
    except Exception:
        return date_str


def build_slack_message(rows: list) -> tuple:
    """
    Build a single Slack message from the Redash data rows.

    Each row dict has: date (str 'YYYY-MM-DD'), ticket_number, ticket_url, status.
    Returns: (message, ticket_count). Flat list (no team grouping), oldest first.
    """
    today_ist = datetime.now(IST).date()

    parsed = []
    for r in rows:
        status = (r.get("status") or "").strip().upper()
        if status not in ("OPEN", "PENDING"):
            continue
        ds = (r.get("date") or "").strip()
        date_sort = _parse_date_for_sort(ds)
        age_days = (today_ist - date_sort).days if date_sort != datetime.max.date() else 0
        # ticket_number comes back from Redash JSON as a float — render as int
        tn = r.get("ticket_number")
        try:
            ticket = str(int(float(tn))) if tn is not None and str(tn).strip() != "" else ""
        except (TypeError, ValueError):
            ticket = str(tn).strip()
        parsed.append({
            "date_display": _format_date_display(ds),
            "date_sort":    date_sort,
            "age_days":     age_days,
            "ticket":       ticket,
            "url":          (r.get("ticket_url") or "").strip().replace("trinity-base.internal.emergent.host", "trinity-base.int.apis.emergentagent.com"),
            "status":       status,
        })

    # Oldest first (flat list — no team grouping since the source has no team)
    parsed.sort(key=lambda r: r["date_sort"])

    now_ist = datetime.now(IST).strftime("%d/%m/%Y %H:%M IST")
    total = len(parsed)
    header_label = "L3 Needs Review Tickets"

    if total == 0:
        return f"*{header_label}* — {now_ist}\n\n✅ Daily check: 0 needs review", 0

    lines = [f"*{header_label}* — {now_ist}  (<{TRINITY_BUCKET_URL}|{total} open/pending>)", ""]
    for r in parsed:
        age_label     = f"{r['age_days']} day" + ("" if r['age_days'] == 1 else "s")
        age_padded    = age_label.ljust(8)
        status_padded = r["status"].ljust(8)
        ticket_link   = f"<{r['url']}|Trinity #{r['ticket']}>"
        lines.append(
            f"   `{r['date_display']}`  (`{age_padded}`)  {ticket_link}  `{status_padded}`"
        )
    return "\n".join(lines), total


# ==================== MAIN TASK ====================

def run_l3_needs_review_to_slack(**context):
    """
    1. Read channel from the JSON config.
    2. Fetch needs_review OPEN/PENDING L3 tickets from Redash #43946.
    3. Build a single flat-list Slack message and post it via SlackNotifier.
    Timing is the DAG's schedule_interval (11:30 / 23:30 IST) — no in-task gate.
    """
    logger.info("=" * 60)
    logger.info("L3 NEEDS REVIEW: QUERY & PUSH TO SLACK")
    logger.info("=" * 60)

    cfg = read_config(CONFIG_PATH)   # raises if missing (never a silent no-op)
    if not cfg.get('enabled', True):
        logger.info("%s disabled via config, skipping", CONFIG_PATH)
        return
    channel = ENV_CHANNEL or cfg.get('channel_id') or DEFAULT_CHANNEL_ID
    logger.info("channel=%s (config %s)", channel, CONFIG_PATH)

    redash = RedashClient(api_key=REDASH_API_KEY, base_url=REDASH_BASE_URL)

    # Data. RedashClient returns None on a hard failure (it never raises). On failure we post
    # NOTHING and raise so Airflow retries -- never a false "0 needs review" all-clear. #43946
    # always returns >=1 row, so None here unambiguously means the fetch failed, not zero tickets.
    logger.info("[1] Fetching needs_review tickets from Redash #%d...", DATA_QUERY_ID)
    rows = redash.fetch_query_results(query_id=DATA_QUERY_ID, max_retries=3)
    if rows is None:
        logger.error("Redash data fetch failed (#%d) -- posting nothing; raising for Airflow retry", DATA_QUERY_ID)
        raise RuntimeError(f"Redash data fetch failed for query #{DATA_QUERY_ID}")
    logger.info("      ✓ Got %d rows", len(rows))

    logger.info("[2] Building Slack message...")
    message, total = build_slack_message(rows)

    logger.info("[3] Posting (%d tickets) to %s...", total, channel)
    SlackNotifier(SLACK_BOT_TOKEN, channel).send_message(
        message,
        mrkdwn=True,
        unfurl_links=False,
        unfurl_media=False,
    )
    logger.info("=" * 60)
    logger.info("L3 NEEDS REVIEW: COMPLETE")
    logger.info("=" * 60)


# ==================== DAG DEFINITION ====================

default_args = {
    'owner': 'cs_team',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2025, 1, 1, tz='Asia/Kolkata'),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    'l3_needs_review_slack',
    default_args=default_args,
    description='Post L3 needs-review OPEN/PENDING tickets to Slack; channel from data/config/l3_reports/l3_needs_review.json, data from Redash #43946',
    schedule_interval='30 11,23 * * *',  # 11:30 AM / 11:30 PM IST
    catchup=False,
    is_paused_upon_creation=False,
    tags=['slack', 'trinity', 'l3', 'needs_review', 'reporting', 'cs_team'],
)

push_l3_needs_review_task = PythonOperator(
    task_id='push_l3_needs_review_to_slack',
    python_callable=run_l3_needs_review_to_slack,
    dag=dag,
)

"""
L3 reports — a GENERIC, REGISTRY-DRIVEN Slack-poster shell. ONE file builds every L3 report DAG from a
static REGISTRY list below. Per-report *content* + layout live in Redash (the message query); per-report
*settings* (channel, which message query) live in a JSON config file under data/config/l3_reports/ —
so a change never touches this file, and NOTHING is read from a Redash *config* query anymore
(migrated off Redash config queries 48522 / 47574 / 47887 — see infra ask, Dec 2026).

Each generated DAG: load its JSON config -> run its message query -> post. Timing is the DAG's own
schedule_interval (no more every-15-min tick + in-task time gate).
  * l3_eod_report     (daily 23:30 IST)   config l3_reports/l3_eod_report.json     -> message #47886
  * l3_morning_report (daily 11:30 IST)   config l3_reports/l3_morning_report.json -> message #47886
  * l3_weekly_report  (Sun 23:30 IST)     config l3_reports/l3_weekly_report.json  -> message #47573
  (morning + eod share ONE message query #47886 — same 'L3 Report' table.)

Config keys (edit the JSON, no code push): channel_id, message_query_id, enabled. The message query
builds the ENTIRE Slack message (title + table) in pure SQL and stays in Redash.

REGISTRY is a plain in-file list (no Variable / DB read at parse time). The config JSON is read at
task runtime via utils.paths.read_config, which resolves data/config/... identically locally and on
Composer. Env L3_EOD_SLACK_CHANNEL overrides the channel for testing. Ships paused.
"""

from datetime import timedelta
import logging, os

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

ENV_CHANNEL = os.getenv('L3_EOD_SLACK_CHANNEL')   # test override; unset in prod

# The L3 reports this file builds. Add a report = one entry here + its JSON config file.
# config_path is repo-relative under data/config/; schedule is the DAG's own cron (Asia/Kolkata).
REGISTRY = [
    {"dag_id": "l3_eod_report",     "config_path": "l3_reports/l3_eod_report.json",     "schedule": "30 23 * * *", "tags": []},
    {"dag_id": "l3_weekly_report",  "config_path": "l3_reports/l3_weekly_report.json",  "schedule": "30 23 * * 0", "tags": ["weekly"]},
    {"dag_id": "l3_morning_report", "config_path": "l3_reports/l3_morning_report.json", "schedule": "30 11 * * *", "tags": []},
]


def run_report(config_path, **context):
    # Heavy / credential-bearing deps imported lazily so a DAG parse mid plugin-sync
    # can't ImportError the whole file (keep runtime-only SDKs in the task).
    from utils.paths import read_config
    from utils.slack.slack_config import (
        REDASH_API_KEY, REDASH_BASE_URL, SLACK_BOT_TOKEN_ALERTS,
    )
    from utils.slack.redash_client import RedashClient
    from utils.slack.slack_client import SlackNotifier

    cfg = read_config(config_path)   # raises if the file is missing (never a silent no-op)
    if not cfg.get('enabled', True):
        logger.info('%s disabled via config, skipping', config_path)
        return

    channel = ENV_CHANNEL or cfg['channel_id']
    msg_qid = int(cfg['message_query_id'])
    logger.info('L3 REPORT (config %s) -> channel %s, message query %s', config_path, channel, msg_qid)

    redash = RedashClient(REDASH_API_KEY, REDASH_BASE_URL)
    rows = redash.fetch_query_results(msg_qid) or []
    message = (rows[0].get('message') if rows else None)
    if not message:
        raise Exception('message query %s returned no `message`' % msg_qid)

    SlackNotifier(SLACK_BOT_TOKEN_ALERTS).send_message(
        message, channel_id=channel, unfurl_links=False, unfurl_media=False)
    logger.info('posted to %s (message query %s)', channel, msg_qid)


default_args = {
    'owner': 'rishav.k@emergent.sh',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2026, 9, 1, tz='Asia/Kolkata'),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
}


def _build(entry):
    dag = DAG(
        entry['dag_id'],
        default_args=default_args,
        description='Generic L3 poster: table built in Redash (message query); settings in data/config/%s' % entry['config_path'],
        schedule_interval=entry['schedule'],
        catchup=False,
        max_active_runs=1,
        is_paused_upon_creation=True,
        tags=['slack', 'trinity', 'l3', 'report', 'cs_team'] + list(entry.get('tags') or []),
    )
    PythonOperator(
        task_id='run_report', python_callable=run_report,
        op_kwargs={'config_path': entry['config_path']},
        dag=dag,
    )
    return dag


# Airflow discovers DAG objects that live in module globals — emit one per registry entry.
for _entry in REGISTRY:
    globals()[_entry['dag_id']] = _build(_entry)

"""
sentinel_asia_index: which ALOS scenes Sentinel Asia's emergency event folders
hold, for SARimpact's ALOS request form.

SARimpact triggers this DAG when staff pick ALOS scenes or name a Sentinel Asia
folder, and keeps the answer about 15 minutes (scene_catalog/
sentinel_asia_index.py there); nothing schedules it here. conf:

  {"days": 60}
      Every event folder dated within the last `days` days (1 to 366).
  {"event": "20261213-Cook_Islands-Flood-Storm-Other-00667"}
      Only that folder, whatever its date.

Sentinel Asia names its zips with UUIDs, so the scene in each is read from the
zip's end (the pipeline's utils/03_alos/alos_remote.py sentinel-asia, through
ultimate_downloader's core/zip_scenes.py; about a second per new zip, cached on
the cluster, at most 60 s of new reads a run).

The SSH task prints JSON between SA_INDEX_BEGIN and SA_INDEX_END, and SARimpact
reads it from the task's XCom (base64 of its stdout):

  {"state": "ok", "days": 60, "events": {"20261213-Cook_Islands-...": {
     "ARCHIVE": {"scenes": ["ALOS4...-1.1__-"], "zips": 9, "unread": 0},
     "OBSERVE": {...}}}}

state is also "busy" (a manual download, a dl_* Slurm job, is running: the scan
would share its SFTP connections, so it is skipped), or "login" / "no_profile"
/ "error" with a message.

conf reaches the shell only as checked values inside a base64 script.
"""

import base64
import re
import shlex
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator
from airflow.providers.ssh.operators.ssh import SSHOperator

PIPELINE = "/home/ubuntu/insarscripts/stack_processor_aws_dev"
ULTDL = "/home/ubuntu/insarscripts/ultimate_downloader"
DEFAULT_DAYS = 60
BUDGET_S = 60
TIMEOUT_S = 180
# A dated event folder; names may hold spaces and brackets, never a slash.
EVENT = re.compile(r"^\d{8}-[^/\x00-\x1f]{1,190}$")

SCRIPT = r'''
set -u
answer() { echo SA_INDEX_BEGIN; printf '%s\n' "$1"; echo SA_INDEX_END; }
if squeue -h -o %j 2>/dev/null | grep -q '^dl_'; then
    answer '{"state": "busy", "message": "a download is running on the cluster"}'
    exit 0
fi
cd @PIPELINE@ || { answer '{"state": "error", "message": "no pipeline checkout"}'; exit 0; }
py=$(head -1 @ULTDL@/.python 2>/dev/null); py=${py:-python3}; py=${py/#\~/$HOME}
out=$(mktemp)
# One connection, no stagger; ultdl's console goes to stdout, so only --out is read.
SFTP_CONNECT_STAGGER=0 timeout @TIMEOUT@ "$py" -I utils/03_alos/alos_remote.py \
    --dl-home @ULTDL@ --out "$out" sentinel-asia --budget @BUDGET@ @SCOPE@ >/dev/null 2>&1
if [ -s "$out" ]; then answer "$(cat "$out")"; else answer '{"state": "error", "message": "the scan gave no answer (timed out?)"}'; fi
rm -f "$out"
'''


def build_command(**context):
    conf = (context["dag_run"].conf or {}) if context.get("dag_run") else {}
    event = conf.get("event") or ""
    days = conf.get("days", DEFAULT_DAYS)
    if event:
        if not isinstance(event, str) or not EVENT.match(event):
            raise AirflowFailException("event must be a dated event folder name, no slashes")
        scope = f"--event {shlex.quote(event)}"
    else:
        if isinstance(days, bool) or not isinstance(days, int) or not 1 <= days <= 366:
            raise AirflowFailException("days must be a whole number from 1 to 366")
        scope = f"--days {days}"
    script = SCRIPT
    # The scope last: an event name is never read for placeholders.
    for mark, value in (("@PIPELINE@", shlex.quote(PIPELINE)), ("@ULTDL@", shlex.quote(ULTDL)),
                        ("@TIMEOUT@", str(TIMEOUT_S)), ("@BUDGET@", str(BUDGET_S)), ("@SCOPE@", scope)):
        script = script.replace(mark, value)
    return f"echo {base64.b64encode(script.encode()).decode()} | base64 -d | bash"


with DAG(
    dag_id="sentinel_asia_index",
    schedule_interval=None,
    start_date=datetime(2022, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["sarimpact", "alos"],
    doc_md=__doc__,
) as dag:
    command = PythonOperator(
        task_id="build_command",
        python_callable=build_command,
        doc_md="Check conf and build the command",
    )

    read_index = SSHOperator(
        task_id="read_index",
        ssh_conn_id="ssh",
        command="{{ ti.xcom_pull(task_ids='build_command') }}",
        cmd_timeout=TIMEOUT_S + 60,
        conn_timeout=60,
        execution_timeout=timedelta(minutes=6),
        doc_md="Read the scenes in Sentinel Asia's event folders, on aws-hpc-c3",
    )

    command >> read_index

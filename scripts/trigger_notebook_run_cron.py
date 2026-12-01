# -----------------------------------------------------------
# ClickHouse tidak akan "berteriak" sendiri saat datanya mencapai 1000. 
# Harus ada satu komponen kecil yang rutin mengecek, 
# lalu menjalankan notebook kalau syaratnya terpenuhi yaitu dengan Script ini.

# Windows
# Jadwalkan di Windows (pengganti cron, jalan tiap 15 menit):
# schtasks /create /sc minute /mo 15 /tn "ai4i_trigger_check" /tr "\"C:\path\ke\python.exe\" \"D:\Coding\ai4i-thesis-erp\notebooks\trigger_check.py\""

# Mac
# crontab -e
# Tambahkan satu baris:
# */15 * * * * /usr/bin/env python3 ~/Coding/ai4i-thesis-erp/notebooks/trigger_check.py >> ~/Coding/ai4i-thesis-erp/notebooks/trigger.log 2>&1

# -----------------------------------------------------------
import os, json, pathlib
from datetime import datetime
import clickhouse_connect
import papermill as pm

CH_HOST     = os.getenv("CH_HOST", "localhost")
CH_PORT     = int(os.getenv("CH_PORT", "8123"))             # HTTP port
CH_USER     = os.getenv("CH_USER", "airflow_etl")
CH_PASSWORD = os.getenv("CH_PASSWORD", "airflow_etl")
CH_DATABASE = os.getenv("CH_DATABASE", "erp_ai4i")
CH_TABLE    = os.getenv("CH_TABLE", "machine_operation")

THRESHOLD     = int(os.getenv("RETRAIN_THRESHOLD", "1000"))

# Windows
# NOTEBOOK_PATH = pathlib.Path(os.getenv(
#     "NOTEBOOK_PATH",
#     r"D:\Coding\ai4i-thesis-erp\notebooks\SMOTE_ai4i2020_xgboost_machine_failure_gridsearch.ipynb",
# ))

# Mac/Linux
# NOTEBOOK_PATH = pathlib.Path(os.getenv(
#     "NOTEBOOK_PATH",
#     "~/Coding/ai4i-thesis-erp/notebooks/SMOTE_ai4i2020_xgboost_machine_failure_gridsearch.ipynb",
# )).expanduser()

RUNS_DIR   = NOTEBOOK_PATH.parent / "runs"
STATE_FILE = NOTEBOOK_PATH.parent / "trigger_state.json"
LOCK_FILE  = NOTEBOOK_PATH.parent / "trigger.lock"

# Jangan jalan kalau run sebelumnya belum selesai (gridsearch bisa lama)
if LOCK_FILE.exists():
    raise SystemExit("Run sebelumnya masih berjalan, skip.")

client = clickhouse_connect.get_client(
    host=CH_HOST, port=CH_PORT,
    username=CH_USER, password=CH_PASSWORD,
    database=CH_DATABASE,
)

total_now  = client.query(f"SELECT count() FROM {CH_TABLE}").result_rows[0][0]
last_count = json.loads(STATE_FILE.read_text())["last_count"] if STATE_FILE.exists() else 0
new_rows   = total_now - last_count

print(f"[{datetime.now():%H:%M:%S}] baris baru: {new_rows} (threshold {THRESHOLD})")

if new_rows >= THRESHOLD:
    RUNS_DIR.mkdir(exist_ok=True)
    LOCK_FILE.touch()
    try:
        out = RUNS_DIR / f"run_{datetime.now():%Y%m%d_%H%M%S}.ipynb"
        pm.execute_notebook(
            str(NOTEBOOK_PATH),
            str(out),
            cwd=str(NOTEBOOK_PATH.parent),   # supaya path relatif di notebook tetap benar
        )
        STATE_FILE.write_text(json.dumps({"last_count": total_now}))
    finally:
        LOCK_FILE.unlink(missing_ok=True)
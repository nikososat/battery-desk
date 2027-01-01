# Databricks notebook source
# MAGIC %md
# MAGIC # 7. Job settings (run once)
# MAGIC Creates the `battery-desk` job, or updates the one you have, so that it runs the notebooks in this folder.
# MAGIC Adds two retries to each download and two kinds of email: one if the job fails, and one if a download fails after its last retry.
# MAGIC The second is needed because the job carries on without the download, and Databricks then counts the run as a success.

# COMMAND ----------
import os
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
api, me = w.api_client, w.current_user.me().user_name
folder = os.path.dirname(dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get())
STEPS = {"fetch_grid": "01_fetch_grid", "fetch_weather": "01b_fetch_weather", "bronze": "02_bronze", "silver": "03_silver", "gold": "04_gold", "governance": "05_governance"}
DOWNLOADS = ["fetch_grid", "fetch_weather"]  # these two run side by side

jobs = api.do("GET", "/api/2.2/jobs/list", query={"name": "battery-desk"}).get("jobs", [])
if len(jobs) > 1:
    raise ValueError(f"Expected one job called battery-desk, found {len(jobs)}. Delete the extra ones first.")
old = api.do("GET", "/api/2.2/jobs/get", query={"job_id": jobs[0]["job_id"]})["settings"] if jobs else {}
old_tasks = {t["task_key"]: t for t in old.get("tasks", [])}
if set(old_tasks) - set(STEPS):
    raise ValueError(f"The job's tasks should be named {list(STEPS)}, but they are {list(old_tasks)}.")

tasks, before = [], None
for key, notebook in STEPS.items():
    task = {**old_tasks.get(key, {}), "task_key": key, "notebook_task": {"notebook_path": f"{folder}/{notebook}", "source": "WORKSPACE"}}
    if key in DOWNLOADS:  # the only steps that need the internet
        task.update(max_retries=2, min_retry_interval_millis=60000, email_notifications={"on_failure": [me]},
                    notification_settings={"alert_on_last_attempt": True})  # one email after the last try, not one for each try
    elif key == "bronze":  # carry on if a website is down: the quality check decides what reaches gold
        task.update(depends_on=[{"task_key": d} for d in DOWNLOADS], run_if="ALL_DONE")
    else:
        task["depends_on"] = [{"task_key": before}]
    tasks.append(task)
    before = key
settings = {"name": "battery-desk", "tasks": tasks, "email_notifications": {"on_failure": [me]}, "max_concurrent_runs": 1,
            "description": "Battery Desk: Greek power prices and grid data, from raw files to governed gold tables."}
if not jobs:  # an existing job keeps the triggers it has
    settings["trigger"] = {"pause_status": "UNPAUSED", "file_arrival": {"url": "/Volumes/workspace/battery_bronze/landing/prices/"}}
if jobs:
    job_id = jobs[0]["job_id"]
    api.do("POST", "/api/2.2/jobs/update", body={"job_id": job_id, "new_settings": settings})
else:
    job_id = api.do("POST", "/api/2.2/jobs/create", body=settings)["job_id"]

# COMMAND ----------
s = api.do("GET", "/api/2.2/jobs/get", query={"job_id": job_id})["settings"]
for t in s["tasks"]:
    print(f"{t['task_key']:13} {t['notebook_task']['notebook_path']}  after {[d['task_key'] for d in t.get('depends_on', [])]}  retries {t.get('max_retries', 0)}")
print("Trigger:", s.get("triggers") or s.get("trigger"))
print("Failure email set:", bool(s.get("email_notifications", {}).get("on_failure")))
alerts = [t["task_key"] for t in s["tasks"] if t.get("email_notifications", {}).get("on_failure") and t.get("notification_settings", {}).get("alert_on_last_attempt")]
print("Email after the last failed try:", alerts)
assert len(s["tasks"]) == 6, "The job should have six tasks."
assert alerts == DOWNLOADS, "Both downloads should send an email when they fail."

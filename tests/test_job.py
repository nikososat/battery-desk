"""Runs the job settings notebook against a stand-in for Databricks. Usage: python tests/test_job.py"""
import os, sys, types as t
import databricks.sdk
PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "pipeline", "07_job_settings.py")
N, saved = t.SimpleNamespace, {}


class Api:
    def do(self, method, path, query=None, body=None):
        if path.endswith("/list"): return {"jobs": [{"job_id": 1}]} if saved else {}
        if path.endswith("/get"): return {"settings": saved}
        saved.update(body.get("new_settings", body))
        return {"job_id": 1}


databricks.sdk.WorkspaceClient = lambda: N(api_client=Api(), current_user=N(me=lambda: N(user_name="me@example.com")))
context = N(notebookPath=lambda: N(get=lambda: "/Users/me/battery-desk/pipeline/07_job_settings"))
dbutils = N(notebook=N(entry_point=N(getDbutils=lambda: N(notebook=lambda: N(getContext=lambda: context)))))
for turn in ("create", "update"):  # the second run must change nothing
    exec(compile(open(PATH).read(), PATH, "exec"), {"dbutils": dbutils})
    tasks = {k["task_key"]: k for k in saved["tasks"]}
    for d in ("fetch_grid", "fetch_weather"):
        assert tasks[d]["email_notifications"] == {"on_failure": ["me@example.com"]} and tasks[d]["notification_settings"] == {"alert_on_last_attempt": True} and tasks[d]["max_retries"] == 2
    assert tasks["bronze"]["run_if"] == "ALL_DONE" and "email_notifications" not in tasks["bronze"] and saved["email_notifications"] == {"on_failure": ["me@example.com"]}
print("JOB CHECKS PASSED")

"""Run real scheduled DAGs via Airflow REST API and save verifiable evidence.

Uses only Python stdlib on the host. Never resets or truncates the warehouse.
"""
import argparse
import base64
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
DAG = "de2_product_pipeline"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default="evidence/demo", help="Evidence directory (relative to de2)")
    args = parser.parse_args()
    env = {}
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip()
    auth = base64.b64encode(f"{env['AIRFLOW_ADMIN_USER']}:{env['AIRFLOW_ADMIN_PASSWORD']}".encode()).decode()
    base = f"http://127.0.0.1:{env.get('AIRFLOW_PORT', '8082')}/api/v1"
    output = ROOT / args.output
    if output.exists() and any(output.iterdir()):
        parser.error("Output already contains evidence. Use --output evidence/local/<new-name>.")
    output.mkdir(parents=True, exist_ok=True)

    def api(path, method="GET", data=None, plain=False):
        request = Request(base + path, method=method,
                          data=None if data is None else json.dumps(data).encode(),
                          headers={"Authorization": "Basic " + auth, "Content-Type": "application/json",
                                   "Accept": "text/plain" if plain else "application/json"})
        with urlopen(request, timeout=30) as response:
            body = response.read().decode()
            return body if plain else json.loads(body)

    def save(path, obj):
        (output / path).write_text(json.dumps(obj, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    deadline = time.monotonic() + 180
    while True:
        try:
            api(f"/dags/{DAG}")
            break
        except (URLError, HTTPError, ConnectionError):
            if time.monotonic() > deadline:
                raise TimeoutError("Airflow API or DAG is not ready")
            time.sleep(3)
    api(f"/dags/{DAG}", "PATCH", {"is_paused": False})
    graph = api(f"/dags/{DAG}/tasks")
    save("dag_tasks.json", graph)
    graph_lines = ["flowchart LR"]
    for task in graph["tasks"]:
        for downstream in task["downstream_task_ids"]:
            graph_lines.append(f"    {task['task_id']} --> {downstream}")
    (output / "dag_graph.mmd").write_text("\n".join(graph_lines) + "\n", encoding="utf-8")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
    steps = [("01_initial", "batch_001", "success"), ("02_increment", "batch_002", "success"),
             ("03_replay", "batch_002", "success"), ("04_bad", "batch_bad", "failed")]
    snapshots = []
    summary = []
    for label, batch_id, expected in steps:
        run_id = f"demo_{stamp}_{label}"
        print(f"Trigger {label}: {batch_id} ({run_id})", flush=True)
        api(f"/dags/{DAG}/dagRuns", "POST", {"dag_run_id": run_id, "conf": {"batch_id": batch_id}})
        path = f"/dags/{DAG}/dagRuns/{quote(run_id, safe='')}"
        deadline = time.monotonic() + 600
        while True:
            run = api(path)
            if run["state"] in ("success", "failed"):
                break
            if time.monotonic() > deadline:
                raise TimeoutError(f"DAG run timed out: {run_id}")
            time.sleep(2)
        save(f"{label}_run.json", run)
        tasks = api(path + "/taskInstances")
        save(f"{label}_tasks.json", tasks)
        for task in tasks["task_instances"]:
            if task["state"] in ("success", "failed"):
                # Preserve all actual attempts, including retries.
                for attempt in range(1, max(task["try_number"], 1) + 1):
                    log = api(path + f"/taskInstances/{task['task_id']}/logs/{attempt}", plain=True)
                    (output / f"{label}_{task['task_id']}_try{attempt}.log").write_text(log, encoding="utf-8")
        if run["state"] != expected:
            raise AssertionError(f"Expected {expected}, got {run['state']}; see {output}")
        if expected == "failed":
            states = {task["task_id"]: task["state"] for task in tasks["task_instances"]}
            assert states["validate_raw"] == "failed", states
            assert states["dbt_build"] == "upstream_failed", states
        result = subprocess.run(["docker", "compose", "exec", "-T", "airflow-scheduler", "python", "-m", "src.inspect"],
                                cwd=ROOT, capture_output=True, text=True, encoding="utf-8", check=True)
        snapshot = json.loads(result.stdout)
        save(f"{label}_snapshot.json", snapshot)
        snapshots.append(snapshot)
        summary.append({"step": label, "batch_id": batch_id, "run_id": run_id, "state": run["state"],
                        "counts": snapshot["counts"], "uniqueness": snapshot["event_uniqueness"],
                        "checks": snapshot["checks"]})
        print(f"{label}: {run['state']}; {snapshot['counts']}", flush=True)
    # Compare complete ordered rows, not just counts: catches silent overwrites.
    for section in ("batches", "raw", "events", "history", "current"):
        assert snapshots[1][section] == snapshots[2][section], f"Replay changed {section}"
        assert snapshots[1]["fingerprints"][section] == snapshots[2]["fingerprints"][section]
    for section in ("events", "history", "current"):
        assert snapshots[2][section] == snapshots[3][section], f"Bad input changed {section}"
    assert snapshots[2]["event_uniqueness"] == {"rows": 7, "unique_keys": 7}
    assert snapshots[2]["counts"]["history"] == 7
    assert snapshots[2]["counts"]["current"] == 3
    assert all(not any(s["checks"].values()) for s in snapshots)
    versions = [v for v in snapshots[2]["history"] if v["product_id"] == 101]
    assert [v["price"] for v in versions] == ["5000.00", "4700.00", "4500.00"]
    assert [v["is_current"] for v in versions] == [False, False, True]
    deleted = [v for v in snapshots[2]["history"] if v["product_id"] == 102 and v["is_current"]]
    assert len(deleted) == 1 and deleted[0]["is_deleted"]
    save("summary.json", {"generated_at": datetime.now(timezone.utc).isoformat(), "runs": summary,
                          "replay_identical": True, "bad_input_did_not_change_ods": True,
                          "scd2_late_event_and_delete_verified": True})
    print(f"All assertions passed. Evidence: {output}", flush=True)


if __name__ == "__main__":
    main()

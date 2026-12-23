"""Run isolated synthetic experiments against the explicitly named local context."""
import argparse
import json
import re
import shutil
import subprocess
import sys
import time
import uuid

BASE = (["kubectl"] if shutil.which("kubectl") else ["minikube", "-p", "ds-a4", "kubectl", "--"])
BASE += ["--context", "ds-a4", "-n", "ds-a4"]


def command(*args, timeout=120):
    result = subprocess.run([*BASE, *args], text=True, encoding="utf-8", errors="replace",
                            capture_output=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"{args}: {result.stderr or result.stdout}")
    return result.stdout.strip()


def sql(query):
    return command("exec", "statefulset/postgres", "--", "sh", "-ec",
                   'PGPASSWORD="$POSTGRES_PASSWORD" psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" '
                   '-d "$POSTGRES_DB" -At -c "$1"', "--", query)


def fixture(mode, run, *args):
    output = command("exec", "deploy/producer", "--", "python", "-m", "app.fixture", mode, run, *args)
    print(output, flush=True)
    return [json.loads(line) for line in output.splitlines() if line.strip()]


def wait_for(predicate, description, timeout=120):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(2)
    raise RuntimeError(f"timed out waiting for {description}")


def count(run, group):
    return int(sql(f"SELECT count(*) FROM processed_events WHERE consumer_group='{group}' AND account_id LIKE '{run}-%'"))


def both(run, expected):
    wait_for(lambda: count(run, "analytics") == expected and count(run, "fraud") == expected,
             f"{expected} rows in each group for {run}")


def groups():
    for group in ("analytics", "fraud"):
        print(command("exec", "statefulset/kafka", "--", "/opt/kafka/bin/kafka-consumer-groups.sh",
                      "--bootstrap-server", "kafka:9092", "--describe", "--group", group, "--members", "--verbose"))


def stable_consumers():
    """Require only ready current pods and their stable Kafka assignments before producing."""
    previous = None
    consecutive = 0
    end = time.monotonic() + 180
    while time.monotonic() < end:
        snapshot = []
        for group, expected in (("analytics", 2), ("fraud", 1)):
            pods = json.loads(command("get", "pods", "-l", f"app={group}", "-o", "json"))["items"]
            names = sorted(p["metadata"]["name"] for p in pods
                           if not p["metadata"].get("deletionTimestamp")
                           and any(c["type"] == "Ready" and c["status"] == "True"
                                   for c in p.get("status", {}).get("conditions", [])))
            if len(pods) != expected or len(names) != expected:
                snapshot = []
                break
            members = command("exec", "statefulset/kafka", "--", "/opt/kafka/bin/kafka-consumer-groups.sh",
                              "--bootstrap-server", "kafka:9092", "--describe", "--group", group,
                              "--members", "--verbose")
            rows = [line.split() for line in members.splitlines() if line.startswith(group + " ")]
            # Columns are GROUP, CONSUMER-ID, HOST, CLIENT-ID, #PARTITIONS, ASSIGNMENT.
            if len(rows) != expected or sorted(row[3] for row in rows if len(row) >= 6) != names:
                snapshot = []
                break
            if sum(int(row[4]) for row in rows) != 3:
                snapshot = []
                break
            snapshot.append((group, tuple(names), tuple(sorted(tuple(row) for row in rows))))
        if snapshot and snapshot == previous:
            consecutive += 1
            if consecutive >= 3:
                return
        else:
            consecutive = 0
        previous = snapshot
        time.sleep(2)
    raise RuntimeError("timed out waiting for ready pods and stable Kafka group membership")


def experiment(n, run):
    print(f"\n=== experiment {n} run={run} ===", flush=True)
    if n == 1:
        stable_consumers()
        fixture("send", run, "--count", "60")
        both(run, 60)
        wait_for(lambda: int(sql("SELECT count(DISTINCT pod) FROM processed_events "
                     f"WHERE consumer_group='analytics' AND account_id LIKE '{run}-%'")) == 2,
                 "both analytics pods to process this run")
        groups()
        print(sql("SELECT consumer_group,pod,count(*) FROM processed_events "
                  f"WHERE account_id LIKE '{run}-%' GROUP BY consumer_group,pod ORDER BY 1,2"))
    elif n == 2:
        pods = json.loads(command("get", "pods", "-l", "app=analytics", "-o", "json"))["items"]
        ready = [p["metadata"]["name"] for p in pods if p["status"].get("phase") == "Running"]
        if len(ready) != 2:
            raise RuntimeError("expected exactly two analytics pods")
        process = subprocess.Popen([*BASE, "exec", "deploy/producer", "--", "python", "-m", "app.fixture",
                                    "send", run, "--count", "80", "--delay", "0.1"],
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8")
        try:
            time.sleep(3)
            if process.poll() is not None:
                raise RuntimeError("producer stopped before the failure injection")
            print(command("delete", "pod", ready[0], "--wait=false"))
            out, err = process.communicate(timeout=180)
            print(out)
            if process.returncode:
                raise RuntimeError(f"producer failed: {err}")
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate()
        command("rollout", "status", "deployment/analytics", "--timeout=180s")
        both(run, 80)
        groups()
        print(command("logs", "-l", "app=analytics", "--all-containers=true", "--prefix=true", "--tail=200"))
    elif n == 3:
        records = fixture("send", run, "--duplicate")
        second = records[1]["kafka"]
        marker = f"partition={second['partition']} offset={second['offset']} outcome=duplicate"
        for group in ("analytics", "fraud"):
            wait_for(lambda: marker in command("logs", "-l", f"app={group}", "--all-containers=true", "--tail=500"),
                     f"{group} to process duplicate")
        both(run, 1)
        print(sql("SELECT consumer_group,count(*) FROM processed_events "
                  f"WHERE account_id LIKE '{run}-%' GROUP BY consumer_group ORDER BY 1"))
        print(sql(f"SELECT account_id,balance_delta,event_count FROM analytics_totals WHERE account_id LIKE '{run}-%'"))
        if sql(f"SELECT balance_delta,event_count FROM analytics_totals WHERE account_id='{run}-account-0'") != "100|1":
            raise RuntimeError("duplicate changed financial effect")
    elif n == 4:
        for i in range(3):
            fixture("send", f"{run}-{i}", "--count", "5", "--same-account")
        both(run, 15)
        for group in ("analytics", "fraud"):
            for i in range(3):
                account = f"{run}-{i}-account-0"
                rows = sql("SELECT partition_id,offset_id,amount FROM processed_events "
                           f"WHERE consumer_group='{group}' AND account_id='{account}' ORDER BY offset_id")
                print(group, account, rows)
                parts = [line.split("|") for line in rows.splitlines()]
                if len(parts) != 5 or len({p[0] for p in parts}) != 1 or [int(p[2]) for p in parts] != list(range(100, 105)):
                    raise RuntimeError("account ordering mismatch")
    elif n == 5:
        fixture("invalid", run)
        fixture("recover", run)
        both(run, 1)
        print(sql("SELECT consumer_group,event_id,amount FROM processed_events "
                  f"WHERE account_id LIKE '{run}-%' ORDER BY consumer_group"))
    elif n == 6:
        records = fixture("send", run, "--count", "5", "--same-account")
        both(run, 5)
        first = records[0]["kafka"]
        partition, offset = first["partition"], first["offset"]
        try:
            command("scale", "deployment/analytics", "--replicas=0")
            command("rollout", "status", "deployment/analytics", "--timeout=120s")
            wait_for(lambda: not json.loads(command("get", "pods", "-l", "app=analytics", "-o", "json"))["items"],
                     "analytics group to stop")
            print(command("exec", "statefulset/kafka", "--", "/opt/kafka/bin/kafka-consumer-groups.sh",
                          "--bootstrap-server", "kafka:9092", "--group", "analytics", "--reset-offsets",
                          "--topic", f"banking-events:{partition}", "--to-offset", str(offset), "--execute"))
        finally:
            command("scale", "deployment/analytics", "--replicas=2")
        command("rollout", "status", "deployment/analytics", "--timeout=180s")
        marker = f"partition={partition} offset={offset} outcome=duplicate"
        wait_for(lambda: marker in command("logs", "-l", "app=analytics", "--all-containers=true", "--tail=500"),
                 "replayed duplicate in analytics logs")
        both(run, 5)
        print(f"Replayed {marker}; rows remain 5 per group")
        print(sql(f"SELECT account_id,balance_delta,event_count FROM analytics_totals WHERE account_id LIKE '{run}-%'"))
        if sql(f"SELECT event_count FROM analytics_totals WHERE account_id='{run}-account-0'") != "5":
            raise RuntimeError("replay changed financial effect")
        groups()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("experiment", choices=["all", "1", "2", "3", "4", "5", "6"])
    args = parser.parse_args()
    run = "a4-" + uuid.uuid4().hex[:12]
    for n in (range(1, 7) if args.experiment == "all" else [int(args.experiment)]):
        experiment(n, f"{run}-{n}")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        sys.exit(1)

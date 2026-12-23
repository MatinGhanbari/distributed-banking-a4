# Assignment 4: Financial event processing with Kafka

A local Kubernetes demo that publishes banking events to Apache Kafka and processes them independently in two consumer groups: `analytics` and `fraud`. Built for coursework, not as a real bank or production ledger.

## How it works

```
Producer API -> banking-events (3 partitions) -> analytics (2 pods) / fraud (1 pod) -> PostgreSQL
                                              \-> banking-events-dlq (invalid or conflicting events)
```

Each event uses `account_id` (UTF-8) as the Kafka key, so all events for one account land on the same partition. `analytics` maintains a net deposit-minus-withdrawal figure (`balance_delta`) per account, while `fraud` flags any event with an amount of `1,000,000` minor units or more. Both groups write their own rows with the source partition, offset, and pod name so results can be traced directly in SQL.

Kafka 4.4.0 runs as a single KRaft broker backed by a 2 GiB persistent volume (`replication factor 1`, producer `acks=all`). PostgreSQL 16 runs with its own 1 GiB persistent volume. Because there is only one broker, losing that disk loses acknowledged records. Replication and bonus extensions are intentionally omitted. Credentials and plaintext traffic are for isolated local runs only.

## Event contract and error handling

Send JSON to `POST /events`. Keep the same `event_id` and payload if a request returns `503` and needs a retry:

```json
{
  "schema_version": 1,
  "event_id": "298130ef-2a83-47ea-89c4-5e13db0261c1",
  "account_id": "account-1",
  "type": "deposit",
  "amount": 125,
  "occurred_at": "2026-01-01T00:00:00Z"
}
```

Rules enforced by the producer and consumers:

- `event_id`: UUID (canonicalized before fingerprinting).
- `account_id`: non-empty valid Unicode string without NUL bytes, max 200 characters.
- `type`: `deposit` or `withdrawal`.
- `amount`: positive signed 64-bit integer (minor currency units).
- `occurred_at`: ISO-8601 timestamp with timezone. Missing or extra fields are rejected.

Each consumer writes `(consumer_group, event_id)` and its computed output inside one PostgreSQL transaction, then commits the Kafka offset synchronously. If the same canonical event arrives again, it produces no second financial effect. Reusing an `event_id` with different content sends the record to `banking-events-dlq` instead of accepting it.

Malformed JSON, schema errors, and conflicting IDs go to `banking-events-dlq` with the source group, topic, partition, offset, timestamp, reason, and base64-encoded raw key/value under key `group/topic/partition/offset`. If a pod crashes between DLQ acknowledgement and offset commit, the DLQ can receive the same key twice. Transient infrastructure failures retry up to three times, then exit without advancing the offset so Kubernetes restarts the pod.

`banking-events` caps `max.message.bytes` at `524,288` bytes so the base64 DLQ wrapper still fits under Kafka's default 1 MiB limit.

## Run locally (Windows)

Requirements: Docker Desktop, Minikube, PowerShell, and Python 3.12+ on `PATH`. The Minikube profile and Kubernetes context must both be named `ds-a4`.

```powershell
cd C:\Users\Matin\Desktop\distributed-banking-a4
minikube -p ds-a4 start --driver=docker --container-runtime=containerd --kubernetes-version=v1.37.0 --cpus=3 --memory=5120 --keep-context
powershell -NoProfile -File .\scripts\start.ps1
```

`start.ps1` builds `ds-a4-app:local`, loads it into Minikube, applies namespace `ds-a4`, runs the topic and schema setup jobs, restarts the three app deployments, and waits until pods are ready. Existing PVCs are left intact. Infrastructure images are `apache/kafka:4.4.0` and `postgres:16`; the app deployment uses `imagePullPolicy: Never`.

## Experiments

Run all six in sequence or pass a number (`1` through `6`) to run one scenario. Each run generates a fresh prefix so earlier rows stay untouched. Do not run experiments concurrently.

```powershell
python .\scripts\experiments.py all
```

| # | Scenario | What is checked |
|---|---|---|
| 1 | Parallel consumption | 60 accounts across 3 partitions; verifies group assignment and per-pod SQL counts |
| 2 | Pod crash during load | 80 events while deleting an `analytics` pod; checks rebalance and full SQL totals |
| 3 | Duplicate event | Sends one event twice; confirms both groups apply the amount `100` once |
| 4 | Ordering per account | 3 accounts x 5 ordered events; checks single partition per account and offset order |
| 5 | Invalid event and DLQ | Sends negative amount to Kafka; inspects DLQ entries in both groups and recovers via API |
| 6 | Offset replay | Resets `analytics` partition 0 to its first recorded offset; confirms replay leaves counts at 5 and total at 510 |

Quick manual inspection commands:

```powershell
kubectl --context ds-a4 -n ds-a4 get pods,svc,pvc
kubectl --context ds-a4 -n ds-a4 logs -l app=analytics --all-containers=true --prefix=true --tail=100
kubectl --context ds-a4 -n ds-a4 exec statefulset/kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic banking-events
```

## Unit tests and manifest check

```powershell
docker build -t ds-a4-app:local .
docker run --rm --network none -v "${PWD}:/work:ro" -w /work -e PYTHONDONTWRITEBYTECODE=1 ds-a4-app:local python -m unittest discover -s tests -v
kubectl kustomize .\k8s
```

Unit tests mock Kafka and PostgreSQL failures; end-to-end evidence lives in `docs/evidence/`.

## References

- [Apache Kafka Docker quickstart](https://kafka.apache.org/44/getting-started/docker/)
- [Kafka single-node KRaft example](https://github.com/apache/kafka/tree/trunk/docker/examples/docker-compose-files/single-node/plaintext)
- [Confluent Python client](https://docs.confluent.io/kafka-clients/python/current/overview.html)
- [PostgreSQL Docker image](https://hub.docker.com/_/postgres)

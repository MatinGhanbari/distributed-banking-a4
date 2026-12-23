import os

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "banking-events")
DLQ = os.getenv("KAFKA_DLQ", "banking-events-dlq")
DSN = os.getenv("DATABASE_URL", "postgresql://bank:bank@postgres:5432/bank")

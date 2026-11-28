import os

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:vault@localhost:5432/vault")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
POSTINGS_TOPIC = "ledger.postings.v1"

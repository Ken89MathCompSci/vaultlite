import os

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:vault@localhost:5432/vault")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
POSTINGS_TOPIC = "ledger.postings.v1"
API_URL = os.getenv("API_URL", "http://api:8000")
# Published outbox rows are deleted after this long. Matches Kafka retention (7 days): beyond that the
# events are no longer replayable from Kafka either, and Postgres postings remain the system of record.
OUTBOX_RETENTION_S = float(os.getenv("OUTBOX_RETENTION_HOURS", "168")) * 3600
OUTBOX_PRUNE_EVERY_S = float(os.getenv("OUTBOX_PRUNE_EVERY_S", "60"))


def kafka_client_config() -> dict:
    """Connection + security settings shared by every Kafka client, read from the environment at call time.

    Local (docker-compose): only KAFKA_BOOTSTRAP is set -> PLAINTEXT.
    Production (deploy/k8s): KAFKA_SECURITY_PROTOCOL=SASL_SSL, KAFKA_SASL_MECHANISM=SCRAM-SHA-512,
    KAFKA_SASL_USERNAME / KAFKA_SASL_PASSWORD from the Strimzi KafkaUser secret, and
    KAFKA_SSL_CA_LOCATION pointing at the mounted cluster CA certificate.
    """
    cfg = {
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", KAFKA_BOOTSTRAP),
        "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
    }
    mechanism = os.getenv("KAFKA_SASL_MECHANISM")
    if mechanism:
        cfg["sasl.mechanism"] = mechanism
        cfg["sasl.username"] = os.environ["KAFKA_SASL_USERNAME"]   # fail fast if half-configured
        cfg["sasl.password"] = os.environ["KAFKA_SASL_PASSWORD"]
    ca = os.getenv("KAFKA_SSL_CA_LOCATION")
    if ca:
        cfg["ssl.ca.location"] = ca
    return cfg

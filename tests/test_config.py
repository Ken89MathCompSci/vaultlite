import pytest

from vaultlite.config import kafka_client_config

KAFKA_VARS = ["KAFKA_BOOTSTRAP", "KAFKA_SECURITY_PROTOCOL", "KAFKA_SASL_MECHANISM",
              "KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD", "KAFKA_SSL_CA_LOCATION"]


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for v in KAFKA_VARS:
        monkeypatch.delenv(v, raising=False)


def test_local_defaults_are_plaintext():
    assert kafka_client_config() == {"bootstrap.servers": "localhost:9092", "security.protocol": "PLAINTEXT"}


def test_production_sasl_ssl(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP", "vaultlite-kafka-kafka-bootstrap:9093")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "vaultlite-relay")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "s3cret")
    monkeypatch.setenv("KAFKA_SSL_CA_LOCATION", "/etc/kafka-ca/ca.crt")
    assert kafka_client_config() == {
        "bootstrap.servers": "vaultlite-kafka-kafka-bootstrap:9093",
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "SCRAM-SHA-512",
        "sasl.username": "vaultlite-relay",
        "sasl.password": "s3cret",
        "ssl.ca.location": "/etc/kafka-ca/ca.crt",
    }


def test_sasl_without_credentials_fails_fast(monkeypatch):
    monkeypatch.setenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
    with pytest.raises(KeyError):
        kafka_client_config()

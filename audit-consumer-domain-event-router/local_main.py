"""
Local development entry point.
Run with: python local_main.py
"""
import os
import socket

# Force Python to prefer IPv4 for 'localhost' resolution.
_original_getaddrinfo = socket.getaddrinfo

def _ipv4_first_getaddrinfo(*args, **kwargs):
    """Wrapper that sorts getaddrinfo results to prefer IPv4 (AF_INET)."""
    results = _original_getaddrinfo(*args, **kwargs)
    results.sort(key=lambda x: x[0] != socket.AF_INET)
    return results

socket.getaddrinfo = _ipv4_first_getaddrinfo

# ── Kafka consumer configuration ────────────────────────────────────────────
os.environ.setdefault("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
os.environ.setdefault("KAFKA_CONSUMER_TOPIC", "secgov.audit.events")
os.environ.setdefault("KAFKA_CONSUMER_GROUP_ID", "domain-event-router-group")
os.environ.setdefault("KAFKA_CONSUMER_AUTO_OFFSET_RESET", "earliest")
os.environ.setdefault("KAFKA_CONSUMER_ENABLE_AUTO_COMMIT", "false")

# ── Kafka producer configuration ────────────────────────────────────────────
os.environ.setdefault("KAFKA_PRODUCER_ENABLE_IDEMPOTENCE", "true")
os.environ.setdefault("KAFKA_PRODUCER_ACKS", "all")
os.environ.setdefault("KAFKA_PRODUCER_COMPRESSION_TYPE", "snappy")

# ── Kafka SASL authentication ───────────────────────────────────────────────
os.environ.setdefault("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
os.environ.setdefault("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
os.environ.setdefault("KAFKA_SASL_USERNAME", "admin")
os.environ.setdefault("KAFKA_SASL_PASSWORD", "admin-secret")

# ── Routing table ────────────────────────────────────────────────────────────
os.environ.setdefault("ROUTER_ROUTING_TABLE", '{"decision-service": "secgov.decision.audit.events"}')

# ── Logging ──────────────────────────────────────────────────────────────────
os.environ.setdefault("LOG_LEVEL", "INFO")


if __name__ == "__main__":
    from app.main import run

    print("=" * 60)
    print("Starting Domain Event Router in LOCAL DEVELOPMENT mode")
    print("=" * 60)
    print(f"Kafka:    {os.environ.get('KAFKA_BOOTSTRAP_SERVERS')}")
    print(f"Topic:    {os.environ.get('KAFKA_CONSUMER_TOPIC')}")
    print(f"Group:    {os.environ.get('KAFKA_CONSUMER_GROUP_ID')}")
    print(f"Routing:  {os.environ.get('ROUTER_ROUTING_TABLE')}")
    print(f"Log:      {os.environ.get('LOG_LEVEL')}")
    print("=" * 60)
    print("\nPress Ctrl+C to stop.")
    print("=" * 60)
    run()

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

# ── Kafka consumer configuration ─────────────────────────────────────────────
os.environ.setdefault("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
os.environ.setdefault("KAFKA_CONSUMER_TOPICS", "opa_create,opa_update,opa_delete")
os.environ.setdefault("KAFKA_CONSUMER_GROUP_ID", "opa-management-consumer-group")
os.environ.setdefault("KAFKA_CONSUMER_AUTO_OFFSET_RESET", "earliest")
os.environ.setdefault("KAFKA_CONSUMER_ENABLE_AUTO_COMMIT", "false")

# ── Kafka SASL authentication ─────────────────────────────────────────────────
os.environ.setdefault("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
os.environ.setdefault("KAFKA_SASL_MECHANISM", "PLAIN")
os.environ.setdefault("KAFKA_SASL_USERNAME", "admin")
#os.environ.setdefault("KAFKA_SASL_PASSWORD", "")

# ── Kafka audit topic ─────────────────────────────────────────────────────────
os.environ.setdefault("KAFKA_AUDIT_TOPIC", "secgov.audit.events")

# ── GitHub configuration ──────────────────────────────────────────────────────
# GITHUB_PAT must be set in the environment before running locally.
os.environ.setdefault("GITHUB_AUTH_METHOD", "github_app")
#os.environ.setdefault("GITHUB_PAT", "ghp_your_personal_access_token")
os.environ.setdefault("GITHUB_OWNER", "Accenture-NEU")
os.environ.setdefault("GITHUB_REPO", "312826_OPA")
os.environ.setdefault("GITHUB_TARGET_BRANCH", "dev")
os.environ.setdefault("GITHUB_APP_ID", "your_app_id")
os.environ.setdefault("GITHUB_APP_PRIVATE_KEY", "your_private_key")
os.environ.setdefault("GITHUB_APP_INSTALLATION_ID", "your_installation_id")


# ── Logging ───────────────────────────────────────────────────────────────────
os.environ.setdefault("LOG_LEVEL", "INFO")


if __name__ == "__main__":
    from app.main import run

    print("=" * 60)
    print("Starting OPA Management Consumer in LOCAL DEVELOPMENT mode")
    print("=" * 60)
    print(f"Kafka:    {os.environ.get('KAFKA_BOOTSTRAP_SERVERS')}")
    print(f"Topics:   {os.environ.get('KAFKA_CONSUMER_TOPICS')}")
    print(f"GitHub:   {os.environ.get('GITHUB_OWNER')}/{os.environ.get('GITHUB_REPO')} "
          f"@ {os.environ.get('GITHUB_TARGET_BRANCH')}")
    print("=" * 60)
    run()

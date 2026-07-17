"""
Script to discover the GitHub App Installation ID.

Uses the App's private key to generate a JWT and queries the GitHub API
to list all installations for this app.
"""
import jwt
import time
import httpx
from pathlib import Path

# Configuration
APP_ID = "4004795"
KEY_PATH = Path(__file__).parent.parent / "privateKey" / "riai-sec-gov-opapolicymanager-app.2026-06-08.private-key.pem"

def main():
    # Load private key
    if not KEY_PATH.exists():
        print(f"ERROR: Private key file not found: {KEY_PATH}")
        return

    private_key = KEY_PATH.read_text()
    print(f"✅ Private key loaded from: {KEY_PATH.name}")

    # Generate JWT (valid for 10 minutes)
    now = int(time.time())
    payload = {
        "iat": now - 60,        # issued 60s in past (clock drift)
        "exp": now + (10 * 60), # expires in 10 minutes
        "iss": APP_ID,
    }
    token = jwt.encode(payload, private_key, algorithm="RS256")
    print(f"✅ JWT generated successfully (length: {len(token)})")

    # List installations for this app
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }

    print("\n--- Querying GitHub API for installations ---\n")

    resp = httpx.get(
        "https://api.github.com/app/installations",
        headers=headers,
        timeout=30,
    )

    print(f"Status: {resp.status_code}")

    if resp.status_code == 200:
        installations = resp.json()
        print(f"Found {len(installations)} installation(s):\n")
        for inst in installations:
            print(f"  Installation ID: {inst['id']}")
            print(f"  Account: {inst['account']['login']}")
            print(f"  Target type: {inst['target_type']}")
            print(f"  Permissions: {list(inst.get('permissions', {}).keys())}")
            print(f"  Repository selection: {inst.get('repository_selection', 'N/A')}")
            print(f"  Created: {inst['created_at']}")
            print()

        if installations:
            print("=" * 50)
            print(f"Use this in your .env:")
            print(f"GITHUB_APP_INSTALLATION_ID={installations[0]['id']}")
            print("=" * 50)
    else:
        print(f"Error response: {resp.text}")


if __name__ == "__main__":
    main()
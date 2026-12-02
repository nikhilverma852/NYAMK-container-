"""Safe Terminal49 API connection & container test utility for NYAMK.

Usage:
  1. Safe read-only API key & connectivity test (creates ZERO tracking requests):
       python3 test_terminal49_connection.py

  2. Track an actual container number supplied by you:
       python3 test_terminal49_connection.py MSKU9012345
"""

import json
import sys

from providers import TrackingService


def main() -> int:
    service = TrackingService()
    info = service.provider_info()
    print(f"Active Mode: {info['api_state']} (provider={info['provider']})")

    conn = service.test_live_connection()
    print("Connection Check:", json.dumps(conn, indent=2))
    if not conn.get("ok"):
        return 1

    if len(sys.argv) > 1:
        container_no = sys.argv[1].strip()
        print(f"\nTracking user-supplied number: {container_no}")
        result = service.track_one(container_no)
        print(json.dumps(result, indent=2))
        return 0 if not result.get("error") else 2

    print("\nSafe read-only check complete. Pass a real container number as an argument to test live tracking.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

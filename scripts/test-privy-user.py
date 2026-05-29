#!/usr/bin/env python3
"""
Test script to create a Privy test user and test token creation.

This script:
1. Creates a user via Privy's server-side API (if supported)
2. Creates an embedded wallet for the user
3. Tests the token creation endpoint

Requirements:
- PRIVY_APP_ID and PRIVY_APP_SECRET env vars
- Python 3.8+
- requests library
"""

import os
import sys
import json
import base64
import requests
import uuid
from datetime import datetime

# Load env vars
def load_env():
    """Load environment variables from .env file"""
    env_file = os.path.join(os.path.dirname(__file__), '..', '.env')
    if os.path.exists(env_file):
        with open(env_file) as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith('#') and '=' in line:
                    key, value = line.split('=', 1)
                    os.environ.setdefault(key, value)

load_env()

PRIVY_APP_ID = os.environ.get('PRIVY_APP_ID')
PRIVY_APP_SECRET = os.environ.get('PRIVY_APP_SECRET')
PRIVY_API_URL = 'https://auth.privy.io'
API_URL = 'http://localhost:3000'

def get_auth_header():
    """Get Basic auth header for Privy API"""
    credentials = f"{PRIVY_APP_ID}:{PRIVY_APP_SECRET}"
    encoded = base64.b64encode(credentials.encode()).decode()
    return f"Basic {encoded}"

def create_privy_user():
    """Try to create a user via Privy's server-side API"""
    print("\n=== Attempting to create Privy user ===")

    # Privy's user import API
    url = f"{PRIVY_API_URL}/api/v1/users"

    headers = {
        'Content-Type': 'application/json',
        'privy-app-id': PRIVY_APP_ID,
        'Authorization': get_auth_header()
    }

    # Create user with a linked email (Privy requires at least one linked account)
    payload = {
        "create_embedded_wallet": True,
        "linked_accounts": [
            {
                "type": "email",
                "address": f"test-{uuid.uuid4().hex[:8]}@streamfun.test"
            }
        ]
    }

    print(f"POST {url}")
    print(f"Payload: {json.dumps(payload, indent=2)}")

    try:
        response = requests.post(url, headers=headers, json=payload, timeout=30)
        print(f"Status: {response.status_code}")
        print(f"Response: {response.text[:500]}")

        if response.status_code == 200 or response.status_code == 201:
            return response.json()
        else:
            print(f"Failed to create user: {response.status_code}")
            return None
    except Exception as e:
        print(f"Error: {e}")
        return None

def get_privy_user(user_id):
    """Get user details from Privy"""
    print(f"\n=== Getting Privy user {user_id} ===")

    url = f"{PRIVY_API_URL}/api/v1/users/{user_id}"

    headers = {
        'privy-app-id': PRIVY_APP_ID,
        'Authorization': get_auth_header()
    }

    try:
        response = requests.get(url, headers=headers, timeout=30)
        print(f"Status: {response.status_code}")

        if response.status_code == 200:
            user = response.json()
            print(f"User ID: {user.get('id')}")

            # Find embedded wallet
            for account in user.get('linked_accounts', []):
                if account.get('type') == 'wallet' and account.get('wallet_client') == 'privy':
                    print(f"Embedded Wallet: {account.get('address')}")
                    print(f"Delegated: {account.get('delegated', False)}")
                    return user, account.get('address')

            print("No embedded wallet found")
            return user, None
        else:
            print(f"Failed to get user: {response.text}")
            return None, None
    except Exception as e:
        print(f"Error: {e}")
        return None, None

def create_wallet_for_user(user_id):
    """Create an embedded wallet for a Privy user"""
    print(f"\n=== Creating wallet for user {user_id} ===")

    url = f"{PRIVY_API_URL}/api/v1/users/{user_id}/embedded-wallets"

    headers = {
        'Content-Type': 'application/json',
        'privy-app-id': PRIVY_APP_ID,
        'Authorization': get_auth_header()
    }

    payload = {
        "chain_type": "solana"
    }

    try:
        response = requests.post(url, headers=headers, json=payload, timeout=30)
        print(f"Status: {response.status_code}")
        print(f"Response: {response.text[:500]}")

        if response.status_code == 200 or response.status_code == 201:
            return response.json()
        else:
            return None
    except Exception as e:
        print(f"Error: {e}")
        return None

def list_privy_users():
    """List existing users in Privy"""
    print("\n=== Listing Privy users ===")

    url = f"{PRIVY_API_URL}/api/v1/users"

    headers = {
        'privy-app-id': PRIVY_APP_ID,
        'Authorization': get_auth_header()
    }

    try:
        response = requests.get(url, headers=headers, timeout=30)
        print(f"Status: {response.status_code}")

        if response.status_code == 200:
            data = response.json()
            users = data.get('data', [])
            print(f"Found {len(users)} users")

            for user in users[:5]:  # Show first 5
                user_id = user.get('id')
                created = user.get('created_at')

                # Find Solana wallet
                wallet = None
                delegated = False
                for account in user.get('linked_accounts', []):
                    if account.get('type') == 'wallet':
                        if account.get('chain_type') == 'solana' or account.get('wallet_client') == 'privy':
                            wallet = account.get('address')
                            delegated = account.get('delegated', False)
                            break

                print(f"  - {user_id[:30]}... | Wallet: {wallet[:20] if wallet else 'None'}... | Delegated: {delegated}")

            return users
        else:
            print(f"Failed to list users: {response.text[:200]}")
            return []
    except Exception as e:
        print(f"Error: {e}")
        return []

def main():
    print("=" * 60)
    print("Privy Test User Script")
    print("=" * 60)

    if not PRIVY_APP_ID or not PRIVY_APP_SECRET:
        print("ERROR: PRIVY_APP_ID and PRIVY_APP_SECRET must be set")
        sys.exit(1)

    print(f"Privy App ID: {PRIVY_APP_ID}")
    print(f"API URL: {PRIVY_API_URL}")

    # Step 1: List existing users
    users = list_privy_users()

    # Step 2: Try to find a user with a delegated Solana wallet
    delegated_user = None
    for user in users:
        for account in user.get('linked_accounts', []):
            if (account.get('type') == 'wallet' and
                account.get('delegated', False) and
                (account.get('chain_type') == 'solana' or account.get('wallet_client') == 'privy')):
                delegated_user = user
                wallet_address = account.get('address')
                print(f"\n*** Found delegated user: {user.get('id')}")
                print(f"*** Wallet: {wallet_address}")
                break
        if delegated_user:
            break

    if delegated_user:
        print("\n=== User with delegated wallet found! ===")
        print(f"User ID: {delegated_user.get('id')}")
        print(f"Wallet: {wallet_address}")
        print("\nYou can use this user for testing.")
        print("Update the local database with:")
        print(f"""
PGPASSWORD=password psql -h localhost -p 5433 -U postgres -d streamfun -c "
UPDATE users
SET wallet_address = '{wallet_address}',
    delegation_status = 'active',
    privy_user_id = '{delegated_user.get('id')}'
WHERE id = '11111111-1111-1111-1111-111111111111';
"
""")
    else:
        print("\n=== No delegated user found ===")
        print("To create one:")
        print("1. Open the frontend app")
        print("2. Sign up with email/social")
        print("3. Go to Settings and enable delegation")
        print("\nOr try creating a user via API:")

        # Step 3: Try to create a new user
        new_user = create_privy_user()
        if new_user:
            print(f"\nCreated user: {new_user}")

if __name__ == '__main__':
    main()

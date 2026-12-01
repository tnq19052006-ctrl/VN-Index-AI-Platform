"""Authentication & stateless HMAC-SHA256 token management for VN-Index AI."""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import time
from pathlib import Path
from typing import Any, Dict, Optional

import vn_market

TOKEN_COOKIE_NAME = 'vnindex_token'
TOKEN_TTL_SECONDS = int(os.getenv('AUTH_TOKEN_TTL_SECONDS', str(7 * 24 * 3600)))
PBKDF2_ITERATIONS = 100_000

_AUTH_INITIALIZED = False
_CACHED_SECRET: Optional[str] = None


def _load_dotenv() -> None:
    """Load key=value pairs from project .env file if present."""
    env_path = Path(__file__).resolve().parent.parent / '.env'
    if not env_path.is_file():
        return
    try:
        for raw in env_path.read_text(encoding='utf-8').splitlines():
            line = raw.strip()
            if not line or line.startswith('#') or '=' not in line:
                continue
            key, val = line.split('=', 1)
            key = key.strip()
            val = val.strip().strip('"').strip("'")
            if key:
                os.environ.setdefault(key, val)
    except Exception:
        pass


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b'=').decode('ascii')


def _b64url_decode(data: str) -> bytes:
    padding = '=' * (-len(data) % 4)
    return base64.urlsafe_b64decode(data + padding)


def hash_password(password: str, salt: Optional[str] = None) -> str:
    """Hash a password using PBKDF2-HMAC-SHA256 with a random 16-byte hex salt."""
    salt_hex = salt or secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac('sha256', password.encode('utf-8'), salt_hex.encode('ascii'), PBKDF2_ITERATIONS)
    return f'pbkdf2_sha256${PBKDF2_ITERATIONS}${salt_hex}${dk.hex()}'


def verify_password(password: str, stored_hash: str) -> bool:
    """Verify a plaintext password against a stored PBKDF2 hash in constant time."""
    try:
        scheme, iter_str, salt_hex, hash_hex = stored_hash.split('$', 3)
        if scheme != 'pbkdf2_sha256':
            return False
        dk = hashlib.pbkdf2_hmac('sha256', password.encode('utf-8'), salt_hex.encode('ascii'), int(iter_str))
        return hmac.compare_digest(dk.hex(), hash_hex)
    except Exception:
        return False


def ensure_auth_tables() -> None:
    """Initialize users and auth_config tables and seed admin account from env if configured."""
    global _AUTH_INITIALIZED
    if _AUTH_INITIALIZED:
        return
    _load_dotenv()
    with vn_market._db() as con:
        con.execute('''
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                role TEXT NOT NULL DEFAULT 'user',
                created_at REAL NOT NULL
            )
        ''')
        con.execute('''
            CREATE TABLE IF NOT EXISTS auth_config (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
        ''')

        # Ensure signing secret exists persistently across restarts
        row = con.execute("SELECT value FROM auth_config WHERE key = 'signing_secret'").fetchone()
        if not row:
            con.execute(
                "INSERT INTO auth_config (key, value) VALUES ('signing_secret', ?)",
                (secrets.token_hex(32),)
            )

        # Seed default user from environment variables (.env) if provided
        default_user = os.getenv('DEFAULT_ADMIN_USER', '').strip()
        default_pass = os.getenv('DEFAULT_ADMIN_PASS', '')
        if default_user and default_pass:
            existing = con.execute("SELECT id FROM users WHERE username = ?", (default_user,)).fetchone()
            if not existing:
                con.execute(
                    "INSERT INTO users (username, password_hash, role, created_at) VALUES (?, ?, ?, ?)",
                    (default_user, hash_password(default_pass), 'admin', time.time())
                )
        con.commit()
    _AUTH_INITIALIZED = True


def _get_signing_secret() -> bytes:
    global _CACHED_SECRET
    env_secret = os.getenv('AUTH_SECRET_KEY')
    if env_secret:
        return env_secret.encode('utf-8')
    if _CACHED_SECRET:
        return _CACHED_SECRET.encode('utf-8')
    ensure_auth_tables()
    with vn_market._db() as con:
        row = con.execute("SELECT value FROM auth_config WHERE key = 'signing_secret'").fetchone()
        _CACHED_SECRET = row['value']
    return _CACHED_SECRET.encode('utf-8')


def has_any_user() -> bool:
    """Return True if at least one user exists in the database."""
    ensure_auth_tables()
    with vn_market._db() as con:
        row = con.execute("SELECT 1 FROM users LIMIT 1").fetchone()
    return row is not None


def authenticate_user(username: str, password: str) -> Optional[Dict[str, Any]]:
    """Validate credentials and return user dict if valid, else None."""
    ensure_auth_tables()
    clean_user = (username or '').strip()
    if not clean_user or not password:
        return None
    with vn_market._db() as con:
        row = con.execute(
            "SELECT id, username, password_hash, role FROM users WHERE LOWER(username) = LOWER(?)",
            (clean_user,)
        ).fetchone()
    if not row or not verify_password(password, row['password_hash']):
        return None
    return {'id': row['id'], 'username': row['username'], 'role': row['role']}


def create_access_token(user: Dict[str, Any]) -> str:
    """Create an HMAC-SHA256 signed token with expiration."""
    now = int(time.time())
    header = _b64url_encode(json.dumps({'alg': 'HS256', 'typ': 'JWT'}, separators=(',', ':')).encode('utf-8'))
    payload = _b64url_encode(json.dumps({
        'sub': user['username'],
        'role': user.get('role', 'user'),
        'iat': now,
        'exp': now + TOKEN_TTL_SECONDS
    }, separators=(',', ':')).encode('utf-8'))
    signing_input = f'{header}.{payload}'.encode('ascii')
    sig = _b64url_encode(hmac.new(_get_signing_secret(), signing_input, hashlib.sha256).digest())
    return f'{header}.{payload}.{sig}'


def verify_access_token(token: str) -> Optional[Dict[str, Any]]:
    """Verify token signature and expiration; returns claims dict or None."""
    if not token or token.count('.') != 2:
        return None
    try:
        header_b64, payload_b64, sig_b64 = token.split('.', 2)
        signing_input = f'{header_b64}.{payload_b64}'.encode('ascii')
        expected_sig = _b64url_encode(hmac.new(_get_signing_secret(), signing_input, hashlib.sha256).digest())
        if not hmac.compare_digest(sig_b64, expected_sig):
            return None
        claims = json.loads(_b64url_decode(payload_b64).decode('utf-8'))
        if int(claims.get('exp', 0)) < int(time.time()):
            return None
        return claims
    except Exception:
        return None


def extract_token_from_request(request: Any) -> Optional[str]:
    """Extract bearer token from Authorization header or auth cookie."""
    auth_header = request.headers.get('Authorization', '')
    if auth_header.lower().startswith('bearer '):
        token = auth_header[7:].strip()
        if token:
            return token
    cookie_token = request.cookies.get(TOKEN_COOKIE_NAME)
    if cookie_token:
        return cookie_token.strip()
    return None

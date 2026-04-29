"""
snowflake_oauth.py
──────────────────
OAuth 2.0 PKCE flow for Snowflake LOCAL_APPLICATION security integration.

Account  : yk74321.ap-southeast-1
Auth URL : https://yk74321.ap-southeast-1.snowflakecomputing.com/oauth/authorize
Token URL: https://yk74321.ap-southeast-1.snowflakecomputing.com/oauth/token-request

Usage
-----
    from snowflake_oauth import SnowflakeOAuth
    oauth = SnowflakeOAuth(cfg["snowflake"]["oauth"])
    token = oauth.get_access_token()          # opens browser, spins local server
"""

import base64
import hashlib
import logging
import os
import secrets
import threading
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlencode, urlparse

import requests

log = logging.getLogger(__name__)


# ─────────────────────────────────────────────
# PKCE helpers
# ─────────────────────────────────────────────

def _generate_code_verifier(length: int = 64) -> str:
    """Return a cryptographically random code verifier (RFC 7636)."""
    return secrets.token_urlsafe(length)[:128]


def _generate_code_challenge(verifier: str) -> str:
    """SHA-256 hash of the verifier, base64url-encoded (no padding)."""
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


# ─────────────────────────────────────────────
# Tiny local HTTP server to capture redirect
# ─────────────────────────────────────────────

class _CallbackHandler(BaseHTTPRequestHandler):
    """Captures ?code= from Snowflake's redirect and stores it on the server."""

    auth_code: str | None = None
    error: str | None = None

    def do_GET(self):                                          # noqa: N802
        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)
        if "code" in params:
            _CallbackHandler.auth_code = params["code"][0]
            body = b"<h2>Authorization successful! You may close this tab.</h2>"
        elif "error" in params:
            _CallbackHandler.error = params.get("error_description", ["Unknown error"])[0]
            body = b"<h2>Authorization failed. Check the terminal for details.</h2>"
        else:
            body = b"<h2>Unexpected response.</h2>"

        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):  # silence default access log
        pass


class SnowflakeOAuth:
    """
    Handles the OAuth 2.0 PKCE authorization-code flow for a Snowflake
    PUBLIC LOCAL_APPLICATION with PKCE enforcement.

    Parameters (from config.yaml → snowflake.oauth)
    -----------------------------------------------
    auth_endpoint  : Snowflake /oauth/authorize URL
    token_endpoint : Snowflake /oauth/token-request URL
    client_id      : OAuth client ID registered in Snowflake
    redirect_uri   : Must match the URI registered in the security integration
                     (default: http://localhost:8080/callback)
    scope          : e.g. "session:role:SYSADMIN"
    """

    def __init__(self, oauth_cfg: dict):
        self.auth_endpoint = oauth_cfg["auth_endpoint"]
        self.token_endpoint = oauth_cfg["token_endpoint"]
        self.client_id = oauth_cfg["client_id"]
        self.redirect_uri = oauth_cfg.get("redirect_uri", "http://localhost:8080/callback")
        self.scope = oauth_cfg.get("scope", "")
        self._access_token: str | None = None
        self._refresh_token: str | None = None

    # ── public ──────────────────────────────────────────────────────────────

    def get_access_token(self) -> str:
        """
        Returns a valid access token, fetching a new one if necessary.
        Opens the system browser for the Snowflake login page.
        """
        if self._access_token:
            return self._access_token

        code_verifier = _generate_code_verifier()
        code_challenge = _generate_code_challenge(code_verifier)

        auth_url = self._build_auth_url(code_challenge)
        auth_code = self._browser_authorize(auth_url)

        tokens = self._exchange_code(auth_code, code_verifier)
        self._access_token = tokens["access_token"]
        self._refresh_token = tokens.get("refresh_token")

        log.info("✅ Snowflake OAuth token acquired successfully.")
        return self._access_token

    def refresh_access_token(self) -> str:
        """Use the stored refresh_token to obtain a new access token."""
        if not self._refresh_token:
            raise RuntimeError("No refresh token available — run get_access_token() first.")

        payload = {
            "grant_type": "refresh_token",
            "refresh_token": self._refresh_token,
            "client_id": self.client_id,
            "redirect_uri": self.redirect_uri,
        }
        resp = requests.post(self.token_endpoint, data=payload, timeout=30)
        resp.raise_for_status()
        tokens = resp.json()
        self._access_token = tokens["access_token"]
        if "refresh_token" in tokens:
            self._refresh_token = tokens["refresh_token"]
        log.info("🔄 Snowflake OAuth token refreshed.")
        return self._access_token

    # ── private ─────────────────────────────────────────────────────────────

    def _build_auth_url(self, code_challenge: str) -> str:
        params = {
            "response_type": "code",
            "client_id": self.client_id,
            "redirect_uri": self.redirect_uri,
            "scope": self.scope,
            "code_challenge": code_challenge,
            "code_challenge_method": "S256",
            "state": secrets.token_urlsafe(16),
        }
        return f"{self.auth_endpoint}?{urlencode(params)}"

    def _browser_authorize(self, auth_url: str) -> str:
        """
        Spin up a local callback server, open the browser, and wait for the
        authorization code to arrive via redirect.
        """
        parsed = urlparse(self.redirect_uri)
        port = parsed.port or 8080

        # Reset state
        _CallbackHandler.auth_code = None
        _CallbackHandler.error = None

        server = HTTPServer(("localhost", port), _CallbackHandler)

        def _serve():
            server.handle_request()   # serve exactly one request then stop

        t = threading.Thread(target=_serve, daemon=True)
        t.start()

        log.info("🌐 Opening browser for Snowflake login…")
        log.info("   If the browser does not open, visit:\n   %s", auth_url)
        webbrowser.open(auth_url)

        t.join(timeout=120)   # wait up to 2 minutes

        if _CallbackHandler.error:
            raise RuntimeError(f"OAuth authorization failed: {_CallbackHandler.error}")
        if not _CallbackHandler.auth_code:
            raise TimeoutError("Timed out waiting for OAuth callback. Re-run and complete login within 2 minutes.")

        return _CallbackHandler.auth_code

    def _exchange_code(self, auth_code: str, code_verifier: str) -> dict:
        payload = {
            "grant_type": "authorization_code",
            "code": auth_code,
            "redirect_uri": self.redirect_uri,
            "client_id": self.client_id,
            "code_verifier": code_verifier,
        }
        log.debug("Exchanging auth code for tokens at %s", self.token_endpoint)
        resp = requests.post(self.token_endpoint, data=payload, timeout=30)
        if not resp.ok:
            raise RuntimeError(
                f"Token exchange failed [{resp.status_code}]: {resp.text}"
            )
        return resp.json()

"""Unit tests for IDeaS SFTP retry helpers (no live network)."""

from __future__ import annotations

import ideas.sftp_client as sftp_client


def test_is_retryable_proxy_connection_error_ruleset():
    assert sftp_client.is_retryable_proxy_connection_error(
        OSError("Socket error: 0x02: Connection not allowed by ruleset")
    )
    assert sftp_client.is_retryable_proxy_connection_error(
        ConnectionError("SFTP connection error: 0x02: Connection not allowed by ruleset")
    )
    assert sftp_client.is_retryable_proxy_connection_error(
        OSError("Socket error: 0x04: Host unreachable")
    )


def test_is_retryable_proxy_connection_error_rejects_auth():
    class _Auth(Exception):
        pass

    # Without paramiko AuthenticationException available as the real type,
    # message-only auth failures should not match retryable needles.
    assert not sftp_client.is_retryable_proxy_connection_error(
        ValueError("bad credentials")
    )
    assert not sftp_client.is_retryable_proxy_connection_error(
        _Auth("permission denied")
    )
    assert not sftp_client.is_retryable_proxy_connection_error(
        ConnectionError("SFTP authentication failed. Confirm IDEAS_SFTP_*")
    )


def test_exhausted_connect_error_not_multiplied():
    assert sftp_client._is_exhausted_connect_error(
        ConnectionError("SFTP connection error: Socket error: 0x02: Connection not allowed by ruleset")
    )
    assert sftp_client._is_exhausted_connect_error(
        ConnectionError("SFTP authentication failed. Confirm IDEAS_SFTP_*")
    )
    assert not sftp_client._is_exhausted_connect_error(
        OSError("Socket error: 0x02: Connection not allowed by ruleset")
    )


def test_retry_delay_grows_and_caps(monkeypatch):
    monkeypatch.setattr(sftp_client, "IDEAS_SFTP_RETRY_BACKOFF_SEC", 2.0)
    monkeypatch.setattr(sftp_client, "IDEAS_SFTP_RETRY_BACKOFF_MAX_SEC", 10.0)
    monkeypatch.setattr(sftp_client.random, "random", lambda: 0.0)

    assert sftp_client._retry_delay_seconds(1) == 2.0
    assert sftp_client._retry_delay_seconds(2) == 4.0
    assert sftp_client._retry_delay_seconds(3) == 8.0
    assert sftp_client._retry_delay_seconds(4) == 10.0
    assert sftp_client._retry_delay_seconds(8) == 10.0


if __name__ == "__main__":
    import sys

    # Minimal runner without requiring pytest installed.
    failures = 0
    for name, fn in list(globals().items()):
        if not name.startswith("test_") or not callable(fn):
            continue
        try:
            if "monkeypatch" in fn.__code__.co_varnames:

                class _MP:
                    def setattr(self, obj, key, value):
                        setattr(obj, key, value)

                fn(_MP())
            else:
                fn()
            print(f"PASS {name}")
        except Exception as exc:
            failures += 1
            print(f"FAIL {name}: {exc}")
    sys.exit(1 if failures else 0)

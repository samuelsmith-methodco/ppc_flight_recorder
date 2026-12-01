"""
IDeaS SFTP/FTPS client — list and download .tar.gz archives from SFTPCloud.

SOCKS5 proxies used for SFTPCloud egress occasionally return
``0x02: Connection not allowed by ruleset``. That is treated as a transient
proxy failure: exponential backoff retries, then optional direct fallback.
"""

from __future__ import annotations

import ftplib
import io
import logging
import random
import re
import socket
import time
import urllib.request
from dataclasses import dataclass
from typing import Callable, Protocol, TypeVar
from urllib.parse import unquote, urlparse

try:
    import paramiko
except ImportError:
    paramiko = None

try:
    import socks
except ImportError:
    socks = None  # type: ignore[assignment]

from config import (
    IDEAS_FTPS_PORT,
    IDEAS_SFTP_ALLOW_DIRECT_FALLBACK,
    IDEAS_SFTP_HOST,
    IDEAS_SFTP_MAX_RETRIES,
    IDEAS_SFTP_PASSWORD,
    IDEAS_SFTP_PORT,
    IDEAS_SFTP_PROTOCOL,
    IDEAS_SFTP_PROXY,
    IDEAS_SFTP_PROXY_CONNECT_ATTEMPTS,
    IDEAS_SFTP_PROXY_HOST,
    IDEAS_SFTP_PROXY_PASSWORD,
    IDEAS_SFTP_PROXY_PORT,
    IDEAS_SFTP_PROXY_TYPE,
    IDEAS_SFTP_PROXY_USERNAME,
    IDEAS_SFTP_REMOTE_DIR,
    IDEAS_SFTP_RETRY_BACKOFF_MAX_SEC,
    IDEAS_SFTP_RETRY_BACKOFF_SEC,
    IDEAS_SFTP_USERNAME,
)

logger = logging.getLogger(__name__)

# ftplib.all_errors is already a tuple; concatenate instead of nesting in except.
_FTPLIB_RETRY_EXCEPTIONS = (ConnectionError, OSError, TimeoutError) + ftplib.all_errors

FILE_DATE_RE = re.compile(r"^\d{4}_(\d{8})_\d{4}\.tar\.gz$")

T = TypeVar("T")

_RETRYABLE_PROXY_NEEDLES = (
    "connection not allowed by ruleset",
    "0x02",
    "failed to establish a new connection",
    "socks5",
    "socks4",
    "generalproxyerror",
    "proxy error",
    "timed out",
    "timeout",
    "connection refused",
    "connection reset",
    "network is unreachable",
    "host unreachable",
    "0x04",
    "temporarily unavailable",
)


class IdeasSftpError(Exception):
    """SFTP/FTPS failed after retries; caller should abort sync gracefully."""


def is_retryable_proxy_connection_error(exc: BaseException) -> bool:
    """True for SOCKS/proxy connection failures that often clear on retry (e.g. 0x02)."""
    if paramiko is not None and isinstance(exc, paramiko.AuthenticationException):
        return False
    msg = str(exc).lower()
    return any(needle in msg for needle in _RETRYABLE_PROXY_NEEDLES)


def _retry_delay_seconds(attempt: int) -> float:
    """Exponential backoff with light jitter, capped by IDEAS_SFTP_RETRY_BACKOFF_MAX_SEC."""
    base = IDEAS_SFTP_RETRY_BACKOFF_SEC * (2 ** max(0, attempt - 1))
    delay = min(base, IDEAS_SFTP_RETRY_BACKOFF_MAX_SEC)
    return delay + (delay * 0.2 * random.random())


@dataclass(frozen=True)
class _SftpProxyConfig:
    proxy_type: int
    host: str
    port: int
    username: str | None
    password: str | None


def _proxy_type_from_scheme(scheme: str) -> int:
    if socks is None:
        raise ConnectionError("IDEAS_SFTP_PROXY is set but PySocks is not installed")
    normalized = (scheme or "socks5").lower()
    if normalized in ("socks5", "socks5h"):
        return socks.SOCKS5
    if normalized in ("socks4", "socks4a"):
        return socks.SOCKS4
    if normalized == "http":
        return socks.HTTP
    raise ValueError(f"Unsupported IDEAS_SFTP_PROXY type '{scheme}'. Use socks5.")


def _resolve_sftp_proxy_config() -> _SftpProxyConfig | None:
    if IDEAS_SFTP_PROXY:
        parsed = urlparse(IDEAS_SFTP_PROXY)
        if not parsed.hostname or not parsed.port:
            raise ValueError(
                "IDEAS_SFTP_PROXY must look like socks5://user:pass@host:port"
            )
        return _SftpProxyConfig(
            proxy_type=_proxy_type_from_scheme(parsed.scheme),
            host=parsed.hostname,
            port=parsed.port,
            username=unquote(parsed.username) if parsed.username else None,
            password=unquote(parsed.password) if parsed.password else None,
        )

    if not IDEAS_SFTP_PROXY_HOST:
        return None
    if not IDEAS_SFTP_PROXY_PORT:
        raise ValueError("IDEAS_SFTP_PROXY_HOST is set but IDEAS_SFTP_PROXY_PORT is missing")

    return _SftpProxyConfig(
        proxy_type=_proxy_type_from_scheme(IDEAS_SFTP_PROXY_TYPE),
        host=IDEAS_SFTP_PROXY_HOST,
        port=int(IDEAS_SFTP_PROXY_PORT),
        username=IDEAS_SFTP_PROXY_USERNAME or None,
        password=IDEAS_SFTP_PROXY_PASSWORD or None,
    )


def sftp_proxy_enabled() -> bool:
    try:
        return _resolve_sftp_proxy_config() is not None
    except ValueError:
        return False


def _proxy_requests_url(proxy: _SftpProxyConfig) -> str:
    scheme = IDEAS_SFTP_PROXY_TYPE if IDEAS_SFTP_PROXY else "socks5"
    if proxy.username and proxy.password:
        from urllib.parse import quote

        user = quote(proxy.username, safe="")
        password = quote(proxy.password, safe="")
        return f"{scheme}://{user}:{password}@{proxy.host}:{proxy.port}"
    return f"{scheme}://{proxy.host}:{proxy.port}"


def _connect_socket(
    host: str,
    port: int,
    *,
    timeout: float,
    force_direct: bool = False,
) -> socket.socket:
    proxy = None if force_direct else _resolve_sftp_proxy_config()
    if proxy is None:
        return socket.create_connection((host, port), timeout=timeout)

    if socks is None:
        raise ConnectionError("IDEAS_SFTP_PROXY is set but PySocks is not installed")

    sock = socks.socksocket()
    sock.set_proxy(
        proxy.proxy_type,
        proxy.host,
        proxy.port,
        rdns=True,
        username=proxy.username,
        password=proxy.password,
    )
    sock.settimeout(timeout)
    sock.connect((host, port))
    return sock


def _connect_ftps_via_proxy(host: str, port: int, *, timeout: float) -> ftplib.FTP_TLS:
    sock = _connect_socket(host, port, timeout=timeout)
    ftp = ftplib.FTP_TLS(timeout=timeout)
    ftp.sock = sock
    ftp.host = host
    ftp.port = port
    ftp.af = socket.AF_INET
    ftp.file = sock.makefile("r", encoding=ftp.encoding)
    ftp.welcome = ftp.getresp()
    return ftp


class RemoteClient(Protocol):
    def list_names(self, remote_dir: str) -> list[str]: ...
    def download_bytes(self, remote_path: str) -> bytes: ...
    def close(self) -> None: ...


def normalize_date(value: str) -> str:
    cleaned = value.strip().replace("-", "")
    if not re.fullmatch(r"\d{8}", cleaned):
        raise ValueError(f"Invalid date '{value}'. Use YYYY-MM-DD or YYYYMMDD.")
    return cleaned


def extract_file_date(filename: str) -> str | None:
    match = FILE_DATE_RE.match(filename)
    return match.group(1) if match else None


def normalize_remote_dir(remote_dir: str) -> str:
    remote_dir = remote_dir.strip() or "/"
    if not remote_dir.startswith("/"):
        remote_dir = f"/{remote_dir}"
    return remote_dir.rstrip("/") or "/"


def join_remote(remote_dir: str, filename: str) -> str:
    remote_dir = normalize_remote_dir(remote_dir)
    if remote_dir == "/":
        return f"/{filename}"
    return f"{remote_dir}/{filename}"


def filter_files(
    filenames: list[str],
    *,
    date_filter: str | None = None,
    from_date: str | None = None,
    date_filters: list[str] | None = None,
) -> list[str]:
    matched: list[str] = []
    for name in filenames:
        file_date = extract_file_date(name)
        if file_date is None:
            continue
        if date_filters is not None:
            if file_date in date_filters:
                matched.append(name)
        elif date_filter is not None:
            if file_date == date_filter:
                matched.append(name)
        elif from_date is not None:
            if file_date >= from_date:
                matched.append(name)
        else:
            matched.append(name)
    return sorted(matched)


def public_ip() -> str:
    """Return egress IP seen by SFTPCloud (via proxy when IDEAS_SFTP_PROXY is set)."""
    proxy = None
    try:
        proxy = _resolve_sftp_proxy_config()
    except ValueError:
        return "unknown"

    if proxy is not None:
        try:
            import requests

            proxy_url = _proxy_requests_url(proxy)
            resp = requests.get(
                "https://api.ipify.org",
                proxies={"http": proxy_url, "https": proxy_url},
                timeout=5,
            )
            resp.raise_for_status()
            return resp.text.strip()
        except Exception:
            return f"unknown (via proxy {proxy.host}:{proxy.port})"

    try:
        with urllib.request.urlopen("https://api.ipify.org", timeout=5) as resp:
            return resp.read().decode("utf-8").strip()
    except OSError:
        return "unknown"


def _stat_is_dir(attr: paramiko.SFTPAttributes) -> bool:
    import stat

    return stat.S_ISDIR(attr.st_mode)


def _is_exhausted_connect_error(exc: BaseException) -> bool:
    """True when connect_sftp/connect_ftps already finished their proxy retry loop."""
    if not isinstance(exc, ConnectionError):
        return False
    msg = str(exc)
    return (
        msg.startswith("SFTP connection error:")
        or msg.startswith("FTPS connection error:")
        or "authentication failed" in msg.lower()
        or "proxy failed, direct fallback failed" in msg.lower()
    )


def _call_with_retries(label: str, fn: Callable[[], T]) -> T:
    """
    Retry list/download with exponential backoff for mid-operation failures.

    Proxy CONNECT flaps (SOCKS 0x02) are retried inside ``connect_sftp`` /
    ``connect_ftps`` only — do not multiply those attempts here.
    """
    last_exc: Exception | None = None
    max_attempts = max(1, IDEAS_SFTP_MAX_RETRIES)

    for attempt in range(1, max_attempts + 1):
        try:
            return fn()
        except IdeasSftpError:
            raise
        except _FTPLIB_RETRY_EXCEPTIONS as exc:
            last_exc = exc
            # connect_* already exhausted proxy retries / auth — surface once.
            if _is_exhausted_connect_error(exc):
                raise IdeasSftpError(f"{label} failed: {exc}") from exc
            retryable = is_retryable_proxy_connection_error(exc)
            logger.warning(
                "IDeaS SFTP %s failed (attempt %d/%d)%s: %s",
                label,
                attempt,
                max_attempts,
                " [retryable proxy/network]" if retryable else "",
                exc,
            )
            if attempt >= max_attempts or not retryable:
                break
            delay = _retry_delay_seconds(attempt)
            logger.info("IDeaS SFTP %s retrying in %.1fs", label, delay)
            time.sleep(delay)

    raise IdeasSftpError(f"{label} failed after {max_attempts} attempts: {last_exc}") from last_exc


class SftpRemoteClient:
    def __init__(self, sftp: paramiko.SFTPClient, ssh: paramiko.SSHClient) -> None:
        self._sftp = sftp
        self._ssh = ssh

    def list_names(self, remote_dir: str) -> list[str]:
        remote_dir = normalize_remote_dir(remote_dir)
        entries = self._sftp.listdir_attr(remote_dir)
        return sorted(
            attr.filename
            for attr in entries
            if not attr.filename.startswith(".") and not _stat_is_dir(attr)
        )

    def download_bytes(self, remote_path: str) -> bytes:
        with self._sftp.open(remote_path, "rb") as handle:
            return handle.read()

    def close(self) -> None:
        self._sftp.close()
        self._ssh.close()


class FtpsRemoteClient:
    def __init__(self, ftp: ftplib.FTP_TLS) -> None:
        self._ftp = ftp

    def list_names(self, remote_dir: str) -> list[str]:
        remote_dir = normalize_remote_dir(remote_dir)
        if remote_dir == "/":
            names = self._ftp.nlst()
        else:
            names = self._ftp.nlst(remote_dir)
        return sorted(name for name in names if not name.endswith("/"))

    def download_bytes(self, remote_path: str) -> bytes:
        buffer = io.BytesIO()
        self._ftp.retrbinary(f"RETR {remote_path}", buffer.write)
        return buffer.getvalue()

    def close(self) -> None:
        try:
            self._ftp.quit()
        except ftplib.all_errors:
            self._ftp.close()


def _ssh_connect(*, force_direct: bool = False, timeout: float = 30.0) -> SftpRemoteClient:
    if paramiko is None:
        raise ConnectionError("paramiko is required. Install with: pip install paramiko")

    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    sock: socket.socket | None = None
    try:
        sock = _connect_socket(
            IDEAS_SFTP_HOST,
            IDEAS_SFTP_PORT,
            timeout=timeout,
            force_direct=force_direct,
        )
        ssh.connect(
            hostname=IDEAS_SFTP_HOST,
            port=IDEAS_SFTP_PORT,
            username=IDEAS_SFTP_USERNAME,
            password=IDEAS_SFTP_PASSWORD,
            look_for_keys=False,
            allow_agent=False,
            timeout=timeout,
            sock=sock,
        )
        return SftpRemoteClient(ssh.open_sftp(), ssh)
    except paramiko.AuthenticationException:
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        try:
            ssh.close()
        except Exception:
            pass
        raise
    except Exception:
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        try:
            ssh.close()
        except Exception:
            pass
        raise


def connect_sftp() -> SftpRemoteClient:
    if paramiko is None:
        raise ConnectionError("paramiko is required. Install with: pip install paramiko")
    if not IDEAS_SFTP_USERNAME or not IDEAS_SFTP_PASSWORD:
        raise ConnectionError("IDEAS_SFTP_USERNAME and IDEAS_SFTP_PASSWORD must be set in .env")

    use_proxy = sftp_proxy_enabled()
    max_attempts = max(1, IDEAS_SFTP_PROXY_CONNECT_ATTEMPTS) if use_proxy else 1
    last_exc: BaseException | None = None

    for attempt in range(1, max_attempts + 1):
        try:
            return _ssh_connect(force_direct=False)
        except paramiko.AuthenticationException as exc:
            raise ConnectionError(
                "SFTP authentication failed. Confirm IDEAS_SFTP_* credentials in .env. "
                f"If correct, whitelist public IP ({public_ip()}) in SFTPCloud."
            ) from exc
        except Exception as exc:
            last_exc = exc
            if (
                use_proxy
                and attempt < max_attempts
                and is_retryable_proxy_connection_error(exc)
            ):
                delay = _retry_delay_seconds(attempt)
                logger.warning(
                    "IDeaS SFTP proxy/connection error on attempt %s/%s; retrying in %.1fs: %s",
                    attempt,
                    max_attempts,
                    delay,
                    exc,
                )
                time.sleep(delay)
                continue
            break

    if use_proxy and IDEAS_SFTP_ALLOW_DIRECT_FALLBACK and last_exc is not None:
        if is_retryable_proxy_connection_error(last_exc):
            logger.warning(
                "IDeaS SFTP proxy exhausted after %s attempts; trying direct connect "
                "(IDEAS_SFTP_ALLOW_DIRECT_FALLBACK=1). Last proxy error: %s",
                max_attempts,
                last_exc,
            )
            try:
                return _ssh_connect(force_direct=True)
            except paramiko.AuthenticationException as exc:
                raise ConnectionError(
                    "SFTP authentication failed on direct fallback. Confirm the host "
                    f"public IP ({public_ip()}) is whitelisted in SFTPCloud, or keep "
                    "using the proxy path."
                ) from exc
            except Exception as exc:
                raise ConnectionError(
                    f"SFTP connection error (proxy failed, direct fallback failed): {exc}"
                ) from exc

    raise ConnectionError(f"SFTP connection error: {last_exc}") from last_exc


def connect_ftps() -> FtpsRemoteClient:
    if not IDEAS_SFTP_USERNAME or not IDEAS_SFTP_PASSWORD:
        raise ConnectionError("IDEAS_SFTP_USERNAME and IDEAS_SFTP_PASSWORD must be set in .env")

    use_proxy = sftp_proxy_enabled()
    max_attempts = max(1, IDEAS_SFTP_PROXY_CONNECT_ATTEMPTS) if use_proxy else 1
    last_exc: BaseException | None = None

    for attempt in range(1, max_attempts + 1):
        ftp: ftplib.FTP_TLS | None = None
        try:
            if use_proxy:
                ftp = _connect_ftps_via_proxy(IDEAS_SFTP_HOST, IDEAS_FTPS_PORT, timeout=30)
            else:
                ftp = ftplib.FTP_TLS(timeout=30)
                ftp.connect(IDEAS_SFTP_HOST, IDEAS_FTPS_PORT)
            ftp.login(IDEAS_SFTP_USERNAME, IDEAS_SFTP_PASSWORD)
            ftp.prot_p()
            return FtpsRemoteClient(ftp)
        except ftplib.error_perm as exc:
            if ftp is not None:
                try:
                    ftp.close()
                except Exception:
                    pass
            raise ConnectionError(f"FTPS authentication failed: {exc}") from exc
        except (ValueError, *_FTPLIB_RETRY_EXCEPTIONS) as exc:
            last_exc = exc
            if ftp is not None:
                try:
                    ftp.close()
                except Exception:
                    pass
            if (
                use_proxy
                and attempt < max_attempts
                and is_retryable_proxy_connection_error(exc)
            ):
                delay = _retry_delay_seconds(attempt)
                logger.warning(
                    "IDeaS FTPS proxy/connection error on attempt %s/%s; retrying in %.1fs: %s",
                    attempt,
                    max_attempts,
                    delay,
                    exc,
                )
                time.sleep(delay)
                continue
            break

    if use_proxy and IDEAS_SFTP_ALLOW_DIRECT_FALLBACK and last_exc is not None:
        if is_retryable_proxy_connection_error(last_exc):
            logger.warning(
                "IDeaS FTPS proxy exhausted; trying direct connect "
                "(IDEAS_SFTP_ALLOW_DIRECT_FALLBACK=1). Last proxy error: %s",
                last_exc,
            )
            try:
                ftp = ftplib.FTP_TLS(timeout=30)
                ftp.connect(IDEAS_SFTP_HOST, IDEAS_FTPS_PORT)
                ftp.login(IDEAS_SFTP_USERNAME, IDEAS_SFTP_PASSWORD)
                ftp.prot_p()
                return FtpsRemoteClient(ftp)
            except ftplib.error_perm as exc:
                raise ConnectionError(f"FTPS authentication failed on direct fallback: {exc}") from exc
            except (ValueError, *_FTPLIB_RETRY_EXCEPTIONS) as exc:
                raise ConnectionError(
                    f"FTPS connection error (proxy failed, direct fallback failed): {exc}"
                ) from exc

    raise ConnectionError(f"FTPS connection error: {last_exc}") from last_exc


def connect_client(protocol: str | None = None) -> RemoteClient:
    protocol = (protocol or IDEAS_SFTP_PROTOCOL).lower()
    if protocol == "sftp":
        return connect_sftp()
    if protocol == "ftps":
        return connect_ftps()
    if protocol != "auto":
        raise ValueError(f"Unknown protocol '{protocol}'. Use sftp, ftps, or auto.")

    errors: list[str] = []
    for candidate in ("sftp", "ftps"):
        try:
            if candidate == "sftp":
                return connect_sftp()
            return connect_ftps()
        except ConnectionError as exc:
            errors.append(f"{candidate.upper()}: {exc}")

    raise ConnectionError("Could not connect using SFTP or FTPS.\n" + "\n".join(errors))


def connect_client_with_retries(protocol: str | None = None) -> RemoteClient:
    """Connect with up to IDEAS_SFTP_MAX_RETRIES attempts."""
    return _call_with_retries("connect", lambda: connect_client(protocol))


def list_remote_archives(
    *,
    remote_dir: str | None = None,
    date_filter: str | None = None,
    from_date: str | None = None,
    date_filters: list[str] | None = None,
    protocol: str | None = None,
) -> list[str]:
    def _do() -> list[str]:
        remote_dir_norm = normalize_remote_dir(remote_dir or IDEAS_SFTP_REMOTE_DIR)
        client = connect_client(protocol)
        try:
            all_names = client.list_names(remote_dir_norm)
            return filter_files(
                all_names,
                date_filter=date_filter,
                from_date=from_date,
                date_filters=date_filters,
            )
        finally:
            client.close()

    return _call_with_retries("list archives", _do)


def download_archive_bytes(
    *,
    archive_name: str,
    remote_dir: str | None = None,
    protocol: str | None = None,
) -> bytes:
    def _do() -> bytes:
        remote_dir_norm = normalize_remote_dir(remote_dir or IDEAS_SFTP_REMOTE_DIR)
        remote_path = join_remote(remote_dir_norm, archive_name)
        client = connect_client(protocol)
        try:
            return client.download_bytes(remote_path)
        finally:
            client.close()

    return _call_with_retries(f"download {archive_name}", _do)

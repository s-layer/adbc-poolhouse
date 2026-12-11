"""Build connection URLs from decomposed config fields."""

from __future__ import annotations

import ipaddress
from urllib.parse import quote, urlencode


def build_url(
    scheme: str,
    *,
    user: str | None = None,
    password: str | None = None,
    host: str | None = None,
    port: int | None = None,
    path: str = "",
    query: dict[str, str] | None = None,
) -> str:
    """
    Build a ``scheme://`` URL from its parts.

    The user, password and query values are percent-encoded with no safe
    characters. An IPv6 address host is wrapped in brackets so the port
    still parses; any other host, including one that already carries a
    ``host:port`` or a libpq multi-host list, goes in as given. ``path``
    goes in as given, so encode it first.

    Args:
        scheme: URL scheme, for example ``"postgresql"``.
        user: User name, or ``None``.
        password: Password, or ``None``. Kept even when ``user`` is ``None``.
        host: Host name or IP address, or ``None``.
        port: Port number, or ``None``.
        path: Percent-encoded URL path, starting with ``/``, or ``""``.
        query: Query parameters, in order. Empty or ``None`` adds no query.

    Returns:
        The URL, for example ``postgresql://me@db.example.com:5433/mydb``.
    """
    netloc = ""
    if user is not None or password is not None:
        netloc = quote(user or "", safe="")
        if password is not None:
            netloc += ":" + quote(password, safe="")
        netloc += "@"
    if host is not None:
        # RFC 6874: a zone ID's "%" is written "%25" inside the brackets.
        netloc += f"[{host.replace('%', '%25')}]" if _is_ipv6(host) else host
    if port is not None:
        netloc += f":{port}"
    url = f"{scheme}://{netloc}{path}"
    if query:
        url += "?" + urlencode(query, quote_via=quote)
    return url


def _is_ipv6(host: str) -> bool:
    """Whether ``host`` is a bare IPv6 address (with or without a ``%zone``)."""
    try:
        return isinstance(ipaddress.ip_address(host), ipaddress.IPv6Address)
    except ValueError:
        return False


def libpq_style_url(
    scheme: str,
    *,
    user: str | None,
    password: str | None,
    host: str | None,
    port: int | None,
    database: str | None,
    sslmode: str | None,
) -> str | None:
    """
    Build a libpq-style URL, as PostgreSQL and Redshift read it.

    Args:
        scheme: ``"postgresql"`` or ``"redshift"``.
        user: User name, or ``None``.
        password: Password, or ``None``.
        host: Host name or IP address, or ``None``.
        port: Port number, or ``None``.
        database: Database name, or ``None``. Encoded as one path segment.
        sslmode: Value of the ``sslmode`` query parameter, or ``None``.

    An empty string counts as unset, as an unset environment variable does:
    an empty ``sslmode`` adds no query parameter, which libpq would reject.

    Returns:
        The URL, or ``None`` when no field is set, so the driver falls back
        to its own defaults (libpq reads the ``PG*`` environment variables).
    """
    if port is None and not any((user, password, host, database, sslmode)):
        return None
    return build_url(
        scheme,
        user=user,
        password=password,
        host=host,
        port=port,
        path="/" + quote(database, safe="") if database is not None else "",
        query={"sslmode": sslmode} if sslmode else None,
    )

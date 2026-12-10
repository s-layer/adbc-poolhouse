"""Build connection URLs from decomposed config fields."""

from __future__ import annotations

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
    characters. An IPv6 literal host is wrapped in brackets so the port
    still parses. ``path`` goes in as given, so encode it first.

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
        netloc += f"[{host}]" if ":" in host and not host.startswith("[") else host
    if port is not None:
        netloc += f":{port}"
    url = f"{scheme}://{netloc}{path}"
    if query:
        url += "?" + urlencode(query, quote_via=quote)
    return url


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

    Returns:
        The URL, or ``None`` when every field is ``None``, so the driver
        falls back to its own defaults.
    """
    if all(f is None for f in (user, password, host, port, database, sslmode)):
        return None
    return build_url(
        scheme,
        user=user,
        password=password,
        host=host,
        port=port,
        path="/" + quote(database, safe="") if database is not None else "",
        query={"sslmode": sslmode} if sslmode is not None else None,
    )

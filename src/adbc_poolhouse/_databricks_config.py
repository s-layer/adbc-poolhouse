"""Databricks warehouse configuration."""

from __future__ import annotations

from typing import Self
from urllib.parse import quote

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import SettingsConfigDict
from typing_extensions import override

from adbc_poolhouse._base_config import BaseWarehouseConfig
from adbc_poolhouse._exceptions import ConfigurationError  # noqa: TC001
from adbc_poolhouse._url import build_url


class DatabricksConfig(BaseWarehouseConfig):
    """
    Databricks warehouse configuration.

    Uses the Columnar ADBC Databricks driver (Foundry-distributed, not on
    PyPI). Install via the ADBC Driver Foundry.

    Supports PAT (personal access token) and OAuth (U2M and M2M) auth.
    Supports two connection modes:

    - URI mode: set ``uri`` with the full DSN string.
    - Decomposed mode: set ``host``, ``http_path``, and ``token`` together.

    At least one mode must be fully specified — construction raises
    ``ConfigurationError`` if neither is provided.

    Pool tuning fields are inherited and loaded from DATABRICKS_* env vars.

    Note: This driver is distributed via the ADBC Driver Foundry, not PyPI.
    See the installation guide for Foundry setup instructions.
    """

    model_config = SettingsConfigDict(env_prefix="DATABRICKS_")

    uri: SecretStr | None = None
    """Full connection URI: databricks://token:<token>@<host>:443/<http-path>
    May contain credentials — stored as SecretStr. Env: DATABRICKS_URI."""

    host: str | None = None
    """Databricks workspace hostname (e.g. 'adb-xxx.azuredatabricks.net').
    Alternative to embedding host in URI. Env: DATABRICKS_HOST."""

    http_path: str | None = None
    """SQL warehouse HTTP path (e.g. '/sql/1.0/warehouses/abc123').
    Env: DATABRICKS_HTTP_PATH."""

    token: SecretStr | None = None
    """Personal access token for PAT auth. Env: DATABRICKS_TOKEN."""

    auth_type: str | None = None
    """OAuth auth type: 'OAuthU2M' (browser-based) or 'OAuthM2M' (service
    principal). Omit for PAT auth. Env: DATABRICKS_AUTH_TYPE."""

    client_id: str | None = None
    """OAuth M2M service principal client ID. Env: DATABRICKS_CLIENT_ID."""

    client_secret: SecretStr | None = None
    """OAuth M2M service principal client secret. Env: DATABRICKS_CLIENT_SECRET."""

    catalog: str | None = None
    """Default Unity Catalog. Env: DATABRICKS_CATALOG."""

    schema_: str | None = Field(default=None, validation_alias="schema", alias="schema")
    """Default schema. Python attribute is schema_ to avoid Pydantic conflicts.
    Env: DATABRICKS_SCHEMA."""

    @model_validator(mode="after")
    def check_connection_spec(self) -> Self:
        """Raise ConfigurationError if neither uri nor all minimum decomposed fields are set."""
        has_uri = self.uri is not None
        has_decomposed = (
            self.host is not None and self.http_path is not None and self.token is not None
        )
        if not has_uri and not has_decomposed:
            raise ConfigurationError(
                "DatabricksConfig requires either 'uri' or all three of "
                "'host', 'http_path', and 'token'. Got none of these."
            )
        return self

    @override
    def _driver_path(self) -> str:
        return "databricks"

    @override
    def to_adbc_kwargs(self) -> dict[str, str]:
        """
        Convert Databricks config fields to ADBC driver kwargs.

        Supports two modes:

        - **URI mode** (`uri` set): extracts the `SecretStr` value and returns
          it verbatim as `{"uri": ...}`. The URI is never mutated, so any
          catalog/schema you want must already be in the DSN.
        - **Decomposed mode**: builds `databricks://token:{encoded}@{host}:443{http_path}`
          from `host`, `http_path`, and `token`, percent-encoding the token
          and the path. When `catalog` or `schema_` is
          set, each is appended to the DSN as a URL-encoded query parameter
          (`?catalog=...&schema=...`) so unqualified table and view names resolve
          against that default namespace. When both are unset, no query string
          is added.

        Returns:
            ADBC driver kwargs for `adbc_driver_manager.dbapi.connect()`.
        """
        if self.uri is not None:
            return {"uri": self.uri.get_secret_value()}

        # Decomposed mode -- model_validator guarantees all three are set.
        assert self.host is not None
        assert self.http_path is not None
        assert self.token is not None

        # The Databricks Go SQL driver reads catalog/schema from the DSN query
        # string, so append them when set to honour the default namespace.
        params: dict[str, str] = {}
        if self.catalog is not None:
            params["catalog"] = self.catalog
        if self.schema_ is not None:
            params["schema"] = self.schema_

        uri = build_url(
            "databricks",
            user="token",
            password=self.token.get_secret_value(),
            host=self.host,
            port=443,
            path=quote(self.http_path, safe="/"),
            query=params,
        )

        return {"uri": uri}

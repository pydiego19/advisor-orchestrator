from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import httpx
from dagster import InitResourceContext

from advisor_orchestrator.config.settings import get_settings


@dataclass
class ApiClient:
    base_url: str
    token: str = ""
    timeout: int = 30

    async def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        headers = kwargs.pop("headers", {})
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        async with httpx.AsyncClient(base_url=self.base_url, timeout=self.timeout) as client:
            response = await client.request(method, path, headers=headers, **kwargs)
            response.raise_for_status()
            if response.content:
                try:
                    return response.json()
                except Exception:
                    return response.text
            return None

    async def get(self, path: str, **kwargs: Any) -> Any:
        return await self._request("GET", path, **kwargs)

    async def post(self, path: str, **kwargs: Any) -> Any:
        return await self._request("POST", path, **kwargs)

    async def patch(self, path: str, **kwargs: Any) -> Any:
        return await self._request("PATCH", path, **kwargs)


def platform_api_resource(_: InitResourceContext) -> ApiClient:
    s = get_settings()
    return ApiClient(s.platform_api_base_url, s.platform_api_token, s.http_timeout_seconds)


def solidia_project_api_resource(_: InitResourceContext) -> ApiClient:
    s = get_settings()
    return ApiClient(s.solidia_project_api_base_url, s.solidia_project_api_token, s.http_timeout_seconds)


def advisor_report_api_resource(_: InitResourceContext) -> ApiClient:
    s = get_settings()
    return ApiClient(s.advisor_report_api_base_url, s.advisor_report_api_token, s.http_timeout_seconds)


def kpis_scoring_api_resource(_: InitResourceContext) -> ApiClient:
    s = get_settings()
    return ApiClient(s.kpis_scoring_api_base_url, s.kpis_scoring_api_token, s.http_timeout_seconds)


def interpreter_api_resource(_: InitResourceContext) -> ApiClient:
    s = get_settings()
    return ApiClient(s.interpreter_api_base_url, s.interpreter_api_token, s.http_timeout_seconds)


def clickup_api_resource(_: InitResourceContext) -> ApiClient:
    s = get_settings()
    return ApiClient(s.clickup_base_url, s.clickup_api_token, s.http_timeout_seconds)

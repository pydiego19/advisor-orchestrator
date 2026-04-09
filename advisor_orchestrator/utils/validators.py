from __future__ import annotations


def assert_required(value: str | None, field_name: str) -> None:
    if not value:
        raise ValueError(f"{field_name} is required")

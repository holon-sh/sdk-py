from __future__ import annotations

from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel, Field

from holon.context import Caller, get_context

__all__ = ["Binding", "EgressDestination", "current_caller"]


class EgressDestination(BaseModel):
    """A host and port list that a bound app needs egress access to."""

    host: str
    ports: list[int]


class Binding(BaseModel):
    """Environment variables and egress rules returned by a service binding tool."""

    env: dict[str, str] = Field(default_factory=dict)
    egress: list[EgressDestination] = Field(default_factory=list)


def current_caller() -> Caller:
    """Return the active request's Holon caller, or raise ToolError when absent."""
    caller = get_context().caller
    if caller is None:
        raise ToolError("Binding tools require a Holon caller context.")
    return caller

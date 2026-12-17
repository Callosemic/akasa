"""Origins and Authority, the vocabulary (Ring 0, no imports): the origin classes and what each may do.

Every call carries an origin saying who started it, and the origin's class decides what the call may do. Origins are
inherited from the caller and never invented from a transport; entry points name them (the HTTP entry 'ui', a CLI
entry 'cli', boot 'system', a host's dispatchers 'mcp', 'routine' or 'agent'). The checks that read the active frame
live in akasa.context, which re-exports these names.
"""
import typing

HUMAN_ORIGINS: typing.FrozenSet[str] = frozenset({"ui", "cli"})
SYSTEM_ORIGINS: typing.FrozenSet[str] = frozenset({"system"})
MACHINE_ORIGINS: typing.FrozenSet[str] = frozenset({"mcp", "routine", "agent", "public", "external", "scheduled"})

# What each class may do: the one table every authority check reads. Machines may only call routes declared for them.
ORIGIN_PERMISSIONS: typing.Dict[str, typing.FrozenSet[str]] = {
    "human": frozenset({"call_human_only", "write_configuration", "write_secret", "approve", "read_git"}),
    "system": frozenset({"write_configuration", "read_git"}),
    "machine": frozenset(),
}


def origin_class(origin: typing.Optional[str]) -> str:
    """'human', 'system' or 'machine'. A missing or unknown origin is machine, so a bug never grants authority."""
    if origin in HUMAN_ORIGINS:
        return "human"
    if origin in SYSTEM_ORIGINS:
        return "system"
    return "machine"


class AuthorityRefusal(PermissionError):
    """The active origin may not do this (an audience, configuration or secret check said no): a refusal to report,
    as 403 over HTTP. Not a disk permission error, and not MissingOriginError (a bug at the call site)."""


class MissingOriginError(PermissionError):
    """A call reached an authority check with no origin. A missing origin is a bug: the call site must say who started it."""

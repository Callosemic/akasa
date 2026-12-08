"""Template placeholders ({{ var }}, {{ var | fallback | default }}) shared by hosts' prompt and routine templates."""
import json
import re
import typing

_TEMPLATE_VAR_RE = re.compile(r'\{\{\s*(?:macro_)?([a-zA-Z0-9_.\[\]-]+)(?:\s*\|\s*([^{}]*?))?\s*\}\}')
_INNERMOST_MUSTACHE_RE = re.compile(r'\{\{\s*([^{}|]+?)(?:\s*\|\s*([^{}]*?))?\s*\}\}')
# A host's own template words (DI, like the sutram JS helper's options). akasa knows none of them.
_RESERVED_MACROS: typing.Set[str] = set()  # never a user variable
_RESERVED_PREFIXES: typing.List[str] = []  # never a user variable; those ending in "." are runtime namespaces
_PASSTHROUGH_NAMES: typing.Set[str] = set()  # left in the text for the host to expand
_PASSTHROUGH_PREFIXES: typing.List[str] = []


def register_template_vocabulary(*, reserved_macros: typing.Iterable[str] = (), reserved_prefixes: typing.Iterable[str] = (),
                                 passthrough_names: typing.Iterable[str] = (), passthrough_prefixes: typing.Iterable[str] = ()) -> None:
    """A host names its template words: reserved macros and prefixes are never user variables (a fallback naming a
    prefix that ends in '.' is a runtime namespace and resolves to ''); passthrough tokens are left in the text."""
    _RESERVED_MACROS.update(reserved_macros)
    _RESERVED_PREFIXES.extend(p for p in reserved_prefixes if p not in _RESERVED_PREFIXES)
    _PASSTHROUGH_NAMES.update(passthrough_names)
    _PASSTHROUGH_PREFIXES.extend(p for p in passthrough_prefixes if p not in _PASSTHROUGH_PREFIXES)


def _snapshot_vocabulary(empty: bool = False) -> typing.Tuple[set, list, set, list]:
    """The registered vocabulary (or an empty one), for tests that swap it."""
    return (set(), [], set(), []) if empty else (set(_RESERVED_MACROS), list(_RESERVED_PREFIXES), set(_PASSTHROUGH_NAMES), list(_PASSTHROUGH_PREFIXES))


def _restore_vocabulary(snapshot: typing.Tuple[set, list, set, list]) -> None:
    for live, saved in zip((_RESERVED_MACROS, _RESERVED_PREFIXES, _PASSTHROUGH_NAMES, _PASSTHROUGH_PREFIXES), snapshot):
        live.clear()
        live.update(saved) if isinstance(live, set) else live.extend(saved)


def extract_template_variables(text: str) -> typing.List[typing.Dict[str, typing.Any]]:
    """
    Scans text for {{ var }} or {{ var | default }} placeholders (including {{ macro_var }}),
    ignoring the host's registered macros, prefixes and runtime namespaces.
    Returns a deduplicated list of {'name': str, 'default': Optional[str], 'required': bool, 'description': str}.
    """
    if not text or "{{" not in text:
        return []
    vars_map: typing.Dict[str, typing.Dict[str, typing.Any]] = {}
    for m in _TEMPLATE_VAR_RE.finditer(text):
        name = m.group(1).strip()
        if (
            not name
            or "." in name
            or "[" in name
            or name.startswith(tuple(_RESERVED_PREFIXES))
            or name in _RESERVED_MACROS
        ):
            continue
        default_val = m.group(2).strip() if m.group(2) is not None else None
        if default_val and default_val.startswith(tuple(_RESERVED_PREFIXES)):
            default_val = None
        if name not in vars_map:
            vars_map[name] = {
                "name": name,
                "default": default_val,
                "required": default_val is None,
                "description": f"Template parameter '{name}'" + (f" (default: {default_val})" if default_val else ""),
            }
        elif vars_map[name]["default"] is None and default_val is not None:
            vars_map[name]["default"] = default_val
            vars_map[name]["required"] = False
            vars_map[name]["description"] = f"Template parameter '{name}' (default: {default_val})"
    return list(vars_map.values())


def interpolate_template_variables(
    text: str,
    values: typing.Optional[typing.Dict[str, typing.Any]] = None,
    resolver: typing.Optional[typing.Callable[[str], typing.Any]] = None,
) -> str:
    """
    Inside-out template variable interpolator for {{ var }}, {{ var | fallback_var | default }},
    and nested {{ var | {{ fallback }} }} placeholders.
    """
    if not text or "{{" not in text:
        return text or ""
    normalized_vals: typing.Dict[str, typing.Any] = {}
    for raw_k, raw_v in (values or {}).items():
        if raw_v is None:
            continue
        clean_k = raw_k[len("macro_"):] if str(raw_k).startswith("macro_") else str(raw_k)
        normalized_vals[clean_k] = raw_v

    def _lookup(token: str) -> typing.Any:
        clean_tok = token[len("macro_"):] if token.startswith("macro_") else token
        if clean_tok in normalized_vals:
            return normalized_vals[clean_tok]
        if resolver is not None:
            return resolver(clean_tok)
        return None

    def _format_val(val: typing.Any) -> str:
        if isinstance(val, (dict, list)):
            return json.dumps(val)
        return str(val)

    def _repl(match: typing.Match) -> str:
        raw_head = (match.group(1) or "").strip()
        if (
            not raw_head
            or raw_head.startswith(tuple(_PASSTHROUGH_PREFIXES))
            or raw_head in _PASSTHROUGH_NAMES
            or "*" in raw_head
        ):
            return match.group(0)
        raw_tail = match.group(2)
        candidates = [raw_head] + ([p.strip() for p in raw_tail.split("|")] if raw_tail is not None else [])
        for idx, cand in enumerate(candidates):
            if not cand:
                continue
            val = _lookup(cand)
            if val is not None and val != "":
                return _format_val(val)
            # If this is the final pipe segment and not a runtime namespace reference, treat it as a literal default
            if idx == len(candidates) - 1 and idx > 0:
                if not cand.startswith(tuple(p for p in _RESERVED_PREFIXES if p.endswith("."))):
                    return cand.strip("'\"")
                return ""
        return "" if resolver is not None else match.group(0)

    current = text
    for _ in range(4):
        if "{{" not in current:
            break
        next_str = _INNERMOST_MUSTACHE_RE.sub(_repl, current)
        if next_str == current:
            break
        current = next_str
    return current

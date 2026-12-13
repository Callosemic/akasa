"""
HTTP answers for writes that didn't land, shared by every route (the extension route wrapper and the settings route):
held 202 with the holder's answer, refused with the refuser's code (403 by default; a write refusal or an
authority refusal), failed 500 without the
write's paths or OS error. A held or refused answer carries `also` when the raiser marked earlier writes in the request
as failed or of unknown outcome (`earlier_writes`). Ring 4, beside akasa.extension: it knows status codes, not Flask.
"""
import traceback
from typing import Any, Dict, Tuple

from akasa.origins import AuthorityRefusal, MissingOriginError
from akasa.vfs_tickets import VFSWriteError, VFSWriteHeld, VFSWriteNotLanded, VFSWriteRefused

# What write_failure_answer answers as a refusal or a write outcome (routes catch these; anything else is a bug or 500).
WRITE_FAILURES = (AuthorityRefusal, VFSWriteNotLanded)


def write_failure_answer(exc: Exception) -> Tuple[Dict[str, Any], int]:
    """The (body, status) to answer a request whose write raised `exc`. A missing origin is a bug at the call site,
    not a refusal: it is raised again."""
    if isinstance(exc, MissingOriginError):
        raise exc
    # Set by the code that raised it (SettingsManager.update) when earlier writes in the request failed or may not have
    # landed: "failed" or "unknown". Read from the error itself, not inferred from whatever its __cause__ is.
    earlier = getattr(exc, "earlier_writes", None)
    if earlier and exc.__cause__ is not None:  # the "also" note sends readers here
        cause = exc.__cause__
        print("Write Error (an earlier write in the request): " + "".join(traceback.format_exception(type(cause), cause, cause.__traceback__)))
    also = {"also": "An earlier write in this request failed (details in the server log)."} if earlier == "failed" else \
        {"also": "An earlier write in this request may not have landed (details in the server log)."} if earlier == "unknown" else {}
    if isinstance(exc, VFSWriteHeld):
        return {**also, **exc.body}, 202  # the holder's own fields win
    if isinstance(exc, (VFSWriteRefused, AuthorityRefusal)):
        code = getattr(exc, "status_code", None)
        code = code if isinstance(code, int) and 400 <= code < 600 else 403
        return {"status": "error", "error": f"{code} {'Forbidden' if code == 403 else 'Refused'}: {exc}", **also}, code
    print("Write Error: " + "".join(traceback.format_exception(type(exc), exc, exc.__traceback__)))
    if isinstance(exc, VFSWriteError):
        return {"status": "error", "error": "Not saved: the write failed on disk."}, 500
    return {"status": "error", "error": "Not saved: an internal error (see the server log)."}, 500  # its text may hold paths

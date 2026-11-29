"""Diagnostic errors; preserve raw Hrana codes/messages without attaching local secrets."""


class Error(Exception):
    """An error is never permission to replay. Known SQL errors may have effects."""

    def __init__(
        self,
        code: str,
        *,
        message: str | None = None,
        outcome_unknown: bool = False,
        request_id: str | None = None,
    ):
        self.code = code
        self.message = message
        self.outcome_unknown = outcome_unknown
        self.request_id = request_id
        if code and message:
            detail = f"{code}: {message}"
        elif code:
            detail = code
        elif message:
            detail = message
        else:
            detail = "ERROR"
        super().__init__(
            f"{detail} (outcome_unknown={outcome_unknown})"
            + (f" [request_id={request_id}]" if request_id else "")
        )


KNOWN_SQL_ERRORS = frozenset(
    {
        "SQLITE_ERROR",
        "SQLITE_UNKNOWN",
        "SQLITE_BUSY",
        "SQLITE_LOCKED",
        "SQLITE_CONSTRAINT",
        "SQLITE_READONLY",
        "SQLITE_MISMATCH",
        "SQLITE_RANGE",
        "SQLITE_TOOBIG",
        "SQLITE_FULL",
        "SQLITE_ABORT",
        "SQLITE_INTERRUPT",
        "SQLITE_AUTH",
        "SQLITE_PERM",
        "ARGS_INVALID",
        "ARGS_BOTH_POSITIONAL_AND_NAMED",
        "SQL_NO_STATEMENT",
        "SQL_MANY_STATEMENTS",
        "SQL_PARSE_ERROR",
    }
)


def sql_error(code: str, message: str | None = None) -> Error:
    return Error(code, message=message, outcome_unknown=code not in KNOWN_SQL_ERRORS)


def invalid_response() -> Error:
    return Error("INVALID_RESPONSE", outcome_unknown=True)

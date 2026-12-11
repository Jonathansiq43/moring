"""The one error type the API returns."""

from typing import Any


class ApiError(Exception):
    """An error with an HTTP status and a stable code."""

    def __init__(self, status: int, code: str, message: str, details: dict | None = None,
                 headers: dict | None = None):
        """Build the error.

        @param status - HTTP status
        @param code - Stable machine-readable code
        @param message - Human-readable message
        @param details - Extra fields for the client
        @param headers - Extra response headers, e.g. Retry-After
        """
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details or {}
        self.headers = headers or {}

    def body(self, call_id: str | None = None) -> dict[str, Any]:
        """Error body in the documented shape.

        @param call_id - Call ID when one exists
        @returns - JSON-serialisable body
        """
        err: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.details:
            err["details"] = self.details
        out: dict[str, Any] = {"error": err}
        if call_id:
            out["call_id"] = call_id
        return out

"""JSON logging with a request ID carried through each call."""

import contextvars
import json
import logging
import logging.handlers
import queue
import sys
import time

request_id_var: contextvars.ContextVar[str] = contextvars.ContextVar("request_id", default="-")
# Seconds spent inside tools for this request; a list so child tasks add to the same total.
tool_time_var: contextvars.ContextVar[list] = contextvars.ContextVar("tool_time", default=[0.0])


class JsonFormatter(logging.Formatter):
    """Formats each record as one JSON line."""

    def format(self, record: logging.LogRecord) -> str:
        """Render a record.

        @param record - Log record
        @returns - JSON line
        """
        out = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)) + f".{int(record.msecs):03d}Z",
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
            "request_id": getattr(record, "request_id", None) or request_id_var.get(),
        }
        extra = getattr(record, "fields", None)
        if extra:
            out.update(extra)
        if record.exc_info:
            out["exc"] = self.formatException(record.exc_info)
        return json.dumps(out, default=str)


class _ContextQueueHandler(logging.handlers.QueueHandler):
    """Captures the request ID before the record leaves the request's context."""

    def prepare(self, record: logging.LogRecord) -> logging.LogRecord:
        """Stamp the request ID, then hand over as usual.

        @param record - Log record
        @returns - Record for the queue
        """
        if not getattr(record, "request_id", None):
            record.request_id = request_id_var.get()
        return record


_listener: logging.handlers.QueueListener | None = None


def setup_logging() -> None:
    """Send all logs to stdout as JSON, written by a background thread.

    A blocked stdout (slow pipe, full log driver) must never stall the event loop.
    """
    global _listener
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    q: queue.SimpleQueue = queue.SimpleQueue()
    if _listener:
        _listener.stop()
    _listener = logging.handlers.QueueListener(q, handler)
    _listener.start()
    root = logging.getLogger()
    root.handlers = [_ContextQueueHandler(q)]
    root.setLevel(logging.INFO)
    for noisy in ("uvicorn.access", "httpx", "httpcore"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


log = logging.getLogger("gateway")


def info(msg: str, **fields) -> None:
    """Log an info line with structured fields.

    @param msg - Message
    @param fields - Extra JSON fields
    """
    log.info(msg, extra={"fields": fields})


def warn(msg: str, **fields) -> None:
    """Log a warning line with structured fields.

    @param msg - Message
    @param fields - Extra JSON fields
    """
    log.warning(msg, extra={"fields": fields})

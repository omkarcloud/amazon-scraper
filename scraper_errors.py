"""Shared failure taxonomy for every scraper package.

Each scraper's transport (`<site>/fetch.py`) raises the same four kinds of
error; subclassing these bases lets ONE route layer (route_glue.py) map
them to HTTP for every site:

    UpstreamError   transport failure / 5xx            -> 502, retryable
    Blocked         anti-bot challenge / 403 / 429     -> 502, retryable on a new exit/identity
    BadRequest      upstream rejected the params        -> 400, never retried
    NotFound        entity / page does not exist        -> 404, never retried
    AccessRequired  we serve this only on request       -> 403, never retried

A site keeps its own names for readability and for `except` clauses inside
its package:

    class AlibabaUpstreamError(UpstreamError): ...
    class AlibabaBlocked(AlibabaUpstreamError, Blocked): ...
    class AlibabaBadRequest(BadRequest): ...
    class AlibabaNotFound(NotFound): ...

THE RECORD OF EVERY PROXIED TRY (exit_log.py) reads its verdict from these
classes: an error made in a thread right after a proxied try in that thread is
the scraper's own judgement of that try. Blocked (or a class that also inherits
BlockSignal) = the exit was refused, a 200 block page included; NotFound /
BadRequest = the site answered; any other UpstreamError = the site failed;
Unavailable = nothing was sent. The hook costs one dict lookup and does nothing
where exit_log is not loaded (the browser boxes, tests).

A site whose own refusal is not one of these (a private `_Refused(Exception)`)
adds BlockSignal as a first base, which changes nothing else about the class:

    class _Refused(BlockSignal, Exception): ...

A site that spots a refusal without raising anything calls count_as_blocked().
"""
import sys


def _judge(error):
    log = sys.modules.get("exit_log")
    if log is not None:
        try:
            log.judged(error)
        except Exception:
            pass


def count_as_blocked():
    """The proxied try this thread made last was refused (a block page the scraper spotted without raising)."""
    _judge(BlockSignal.__new__(BlockSignal))


class BlockSignal(Exception):
    """A mark, nothing else: an error of a class with this base counts its try as blocked
    in the record of every proxied try. route_glue and every `except` clause see the
    class as they did before."""

    def __new__(cls, *args, **kwargs):
        self = super().__new__(cls, *args, **kwargs)
        _judge(self)
        return self


class UpstreamError(Exception):
    """Transport failure or 5xx — retryable."""

    def __new__(cls, *args, **kwargs):
        self = super().__new__(cls, *args, **kwargs)
        _judge(self)
        return self


class Blocked(UpstreamError):
    """Anti-bot challenge / 403 / 429 — retryable after a fresh exit or identity."""


class Unavailable(UpstreamError):
    """The site is refusing us right now and the scraper has STOPPED calling
    it (a breaker or a pause): nothing was attempted for this request. The
    routes answer 503 with Retry-After — retry in minutes, not seconds."""
    retry_after = 120


class BadRequest(Exception):
    """Upstream rejected the params — never retried."""

    def __new__(cls, *args, **kwargs):
        self = super().__new__(cls, *args, **kwargs)
        _judge(self)
        return self


class NotFound(Exception):
    """Entity / page does not exist — never retried."""

    def __new__(cls, *args, **kwargs):
        self = super().__new__(cls, *args, **kwargs)
        _judge(self)
        return self


class AccessRequired(Exception):
    """An endpoint (or one of its options) that is not open to every caller:
    the message tells the caller whom to ask. The routes answer 403 with the
    message as it is — never retried, never cached."""

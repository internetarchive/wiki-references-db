"""The query layer: plain functions taking the ``Database`` and returning
response models. Raise ``NotFound`` / ``BadRequest`` for the HTTP errors."""
from __future__ import annotations

#: the largest ``offset`` a paged route takes: deeper pages cost a scan of every row before
#: them (plan §43); a client that needs more narrows the request instead
MAX_OFFSET = 100_000


class NotFound(Exception):
    pass


class BadRequest(Exception):
    pass


class Unavailable(Exception):
    """A Parquet dataset the endpoint needs has not been built."""

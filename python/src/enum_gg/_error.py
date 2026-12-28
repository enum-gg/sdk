import aiohttp


class EnumError(Exception):
    """Every failure this package reports about the API. Check ``code``. The message is for people."""

    def __init__(self, status: int, code: str, message: str, retry_after: int | None = None) -> None:
        super().__init__(message)
        self.status = status
        """The HTTP status, or 0 when there was no answer."""
        self.code = code
        """For example "invalid_key", "no_answer" or "rate_limited"."""
        self.message = message
        self.retry_after = retry_after
        """Seconds to wait, when the API said so."""


def without_key(err: BaseException | None) -> BaseException | None:
    """An error to chain. aiohttp puts the request headers, and so the key, in the repr of some."""
    return None if isinstance(err, aiohttp.ClientResponseError) else err

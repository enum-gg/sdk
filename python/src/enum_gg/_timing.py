from dataclasses import dataclass


@dataclass
class Timing:
    """Seconds, and one number of messages. Changed in tests."""

    heartbeat: float = 60
    silence: float = 20
    connect: float = 20
    goodbye: float = 2
    first_wait: float = 1
    max_wait: float = 30
    # The least to wait when the API says it is busy, and up to how much more. A
    # small spread would bring everybody back at once, to the same answer.
    try_later: float = 10
    try_later_spread: float = 5
    # No event says that a server was added or removed.
    read_again: float = 10 * 60
    # The first wait before reading again what was from before the event.
    early: float = 0.25
    # Between two reads of a list that is too long to be sent.
    long_list: float = 60
    slow_handler: float = 60
    # Messages that may wait for your handlers.
    max_waiting: int = 10_000


timing = Timing()

import time
from typing import Literal

from yarl import URL

from ._models import Server


def chart_url(
    server: Server,
    *,
    size: Literal["small", "medium", "large"] | None = None,
    background: str | None = None,
    color: str | None = None,
    hours: Literal[6, 12, 24] | None = None,
    title: bool | None = None,
    version: str | None = None,
) -> str:
    """The address of a picture of the last day's players, for an embed or a web page.

    Enum hosts it and it needs no key. It stops working when the server leaves
    your project.

    ``size`` is 400, 600 or 800 wide, and medium when left out. ``background`` is
    "dark", "light", "transparent" or six hex digits, and ``color`` is the bars.
    ``title`` is the line of text above them, on unless you turn it off.

    Discord keeps a picture for as long as its address is the same, so ``version``
    changes the address. Left out, it is the current minute. Pass the id of an
    event to change it only when something happened.
    """
    options = {
        "size": size,
        "background": background and background.removeprefix("#"),
        "color": color and color.removeprefix("#"),
        "hours": hours,
        "title": None if title is None else "on" if title else "off",
        "v": format(int(time.time() // 60), "x") if version is None else version,
    }
    return str(URL(server.chart_url).update_query({k: v for k, v in options.items() if v is not None}))

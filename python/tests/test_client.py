import asyncio
import json
import re
from pathlib import Path
from typing import Any

import pytest
from aiohttp import web
from fake import at, event, id_of, page, running, server

from enum_gg import EnumClient, EnumError, __version__, chart_url
from enum_gg._models import to_server


async def test_every_call() -> None:
    async with running() as api:
        client, said = api.client, {"state": "empty", "count": 0, "max": 10, "players": [], "asOf": at(1)}
        api.body = lambda path: (
            {
                "/v1/servers?limit=200": {"servers": [server(id="a")], "nextCursor": "a&b"},
                "/v1/servers?limit=200&cursor=a%26b": page(server(id="b")),
                "/v1/servers/a": server(id="a"),
                "/v1/servers/a/uptime": {"percent24h": 100, "percent7d": 99.4, "percent30d": None},
                "/v1/servers/a/players": said,
            }.get(path)
            or {"events": [event(3)["event"]], "cursor": id_of(3), "hasMore": True}
        )
        assert [one.id for one in await client.list_servers()] == ["a", "b"]
        assert (await client.get_server("a")).id == "a"
        assert (await client.get_uptime("a")).percent_7d == 99.4
        assert (await client.get_players("a")).state == "empty"
        found = await client.list_events(after=id_of(2), limit=1)
        assert (found.events[0].id, found.cursor, found.has_more) == (id_of(3), id_of(3), True)
        await client.list_events()
        assert api.calls[-2:] == [f"GET /v1/events?after={id_of(2)}&limit=1", "GET /v1/events"]

        api.body = lambda _: server(id="new")
        assert (await client.add_server("a:1", label="EU 1")).id == "new"
        await client.add_server("a:1")
        assert api.sent == [{"address": "a:1", "label": "EU 1"}, {"address": "a:1", "label": None}]
        api.reads = 204
        await client.remove_server("../x?y")
        assert api.calls[-1] == "DELETE /v1/servers/..%2Fx%3Fy"


def test_adding_sends_what_the_contract_shows(examples: Path) -> None:
    want = json.loads((examples / "AddServer.json").read_text())

    async def main() -> None:
        async with running() as api:
            api.body = lambda _: server()
            await api.client.add_server(want["address"], label=want["label"])
            assert api.sent == [want]

    asyncio.run(main())


async def test_a_refusal_has_its_code_and_message() -> None:
    async with running() as api:
        api.status = 422
        api.body = lambda _: {"error": "no_answer", "message": "Nothing answered."}
        with pytest.raises(EnumError) as err:
            await api.client.add_server("a:1")
        found = err.value
        assert (found.status, found.code, found.message, str(found)) == (
            422,
            "no_answer",
            "Nothing answered.",
            "Nothing answered.",
        )
        api.body = lambda _: "<html>"
        with pytest.raises(EnumError, match="answered 422") as err:
            await api.client.get_server("s")
        assert err.value.code == "internal"
        api.status, api.retry_after = 429, 31
        with pytest.raises(EnumError) as err:
            await api.client.get_server("s")
        assert err.value.retry_after == 31
        assert len(api.calls) == 3, "waiting that long is for the caller to decide"


async def test_a_write_is_tried_again_only_when_it_was_refused_for_being_too_soon() -> None:
    async with running() as api:
        api.retry_after, api.reads = 0, 429

        def body(_: str) -> Any:
            if len(api.calls) == 2:
                api.reads = 201
            return server() if api.reads == 201 and len(api.calls) > 2 else {"error": "rate_limited"}

        api.body = body
        assert (await api.client.add_server("a:1")).id == "s"
        assert len(api.calls) == 3
        api.reads = 503
        with pytest.raises(EnumError) as err:
            await api.client.add_server("a:1")
        assert (err.value.status, len(api.calls)) == (503, 4)
        with pytest.raises(EnumError):
            await api.client.get_server("s")
        assert len(api.calls) == 7, "a read is tried three times"


async def test_an_api_that_cannot_be_reached() -> None:
    client = EnumClient("k", base_url="http://127.0.0.1:1")
    async with client:
        with pytest.raises(EnumError) as err:
            await client.list_servers()
        assert (err.value.status, err.value.code) == (0, "unreachable")
        assert err.value.__cause__


def test_a_client_can_outlive_its_event_loop() -> None:
    async def once() -> None:
        async with running() as api:
            async with api.client as client:
                await client.list_servers()
            await client.list_servers()

    asyncio.run(once())
    asyncio.run(once())


async def test_the_key_stays_out_of_logs_and_off_plain_http(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ENUM_KEY", raising=False)
    client = EnumClient("enum_secret")
    assert "enum_secret" not in f"{client!r} {client} {client.stream()!r}"
    for bad in ("http://api.enum.gg", "http://localhost.evil.example", "ftp://localhost", "api.enum.gg"):
        with pytest.raises(ValueError, match="https"):
            EnumClient("k", base_url=bad)
    for empty in ("", None):
        with pytest.raises(ValueError, match="ENUM_KEY"):
            EnumClient(empty)
    monkeypatch.setenv("ENUM_KEY", "enum_env")
    monkeypatch.setenv("ENUM_URL", "http://localhost:1/path")
    assert EnumClient()._base == "http://localhost:1"
    with pytest.raises(ValueError, match="ENUM_KEY"):
        EnumClient("")


async def test_the_key_is_not_in_an_error_or_sent_to_another_address() -> None:
    elsewhere: list[str | None] = []

    async def other(request: web.Request) -> web.Response:
        elsewhere.append(request.headers.get("Authorization"))
        return web.Response(status=400)

    app = web.Application()
    app.router.add_route("*", "/{path:.*}", other)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()

    async def away(request: web.Request) -> web.Response:
        raise web.HTTPTemporaryRedirect(f"http://localhost:{runner.addresses[0][1]}/")

    app = web.Application()
    app.router.add_route("*", "/{path:.*}", away)
    first = web.AppRunner(app)
    await first.setup()
    await web.TCPSite(first, "127.0.0.1", 0).start()
    try:
        async with EnumClient("enum_secret", base_url=f"http://127.0.0.1:{first.addresses[0][1]}") as client:
            with pytest.raises(EnumError, match="answered 307") as err:
                await client.list_servers()
            assert not elsewhere
            stream = client.stream()
            errors: list[Exception] = []

            @stream.on("error")
            async def failed(err: Exception) -> None:
                errors.append(err)
                await stream.close()

            await stream.run()
            said = "".join(repr(e) + repr(e.__cause__) for e in [err.value, *errors])
            assert errors and "enum_secret" not in said
            assert not any(elsewhere)
    finally:
        await first.cleanup()
        await runner.cleanup()


def test_chart_url() -> None:
    one = to_server(server())
    assert (
        chart_url(
            one, size="large", background="#1a2b3c", color="ff0000", hours=12, title=False, version="evt_1"
        )
        == "https://api.enum.gg/v1/charts/abc.png"
        "?size=large&background=1a2b3c&color=ff0000&hours=12&title=off&v=evt_1"
    )
    assert re.fullmatch(r"https://api\.enum\.gg/v1/charts/abc\.png\?v=[0-9a-f]+", chart_url(one))


def test_version() -> None:
    assert re.fullmatch(r"\d+\.\d+\.\d+", __version__)

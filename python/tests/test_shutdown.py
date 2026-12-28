"""Programs of their own, stopped the ways people stop them. Python complains about what was left
open only when it exits, so nothing less shows it."""

import asyncio
import os
import signal
import sys

import pytest
from fake import Say, Socket, event, running, subscribed

# A shell starts a job in the background with Ctrl+C ignored, and that is inherited.
START = """
import asyncio, signal, sys
from enum_gg import EnumClient

signal.signal(signal.SIGINT, signal.default_int_handler)

def ready(*_):
    print("ready", flush=True)

"""

PROGRAMS = {
    "run": """
async def main():
    async with EnumClient() as api:
        stream = api.stream()
        stream.on("event")(ready)
        await stream.run()
""",
    "run, inside a slow handler": """
async def main():
    async with EnumClient() as api:
        stream = api.stream()

        @stream.on("event")
        async def slow(event):
            ready()
            await asyncio.sleep(60)

        await stream.run()
""",
    "connect, and something else to run": """
async def main():
    async with EnumClient() as api:
        stream = api.stream()

        @stream.on("event")
        async def slow(event):
            ready()
            await asyncio.sleep(60)

        await stream.connect()
        await asyncio.sleep(60)
""",
    "nothing is ever closed": """
async def main():
    api = EnumClient()
    stream = api.stream()
    stream.on("event")(ready)
    await stream.connect()
    await asyncio.sleep(60)
""",
    "while it is connecting": """
async def main():
    api = EnumClient(base_url="http://127.0.0.1:1")
    stream = api.stream()
    stream.on("error")(ready)
    await stream.run()
""",
}


@pytest.mark.parametrize("name", PROGRAMS)
async def test_ctrl_c_leaves_nothing_behind(name: str) -> None:
    code = (
        START
        + PROGRAMS[name]
        + "\ntry:\n    asyncio.run(main())\nexcept KeyboardInterrupt:\n    sys.exit(7)\n"
    )
    said = await _stop(code, expect=7)
    assert said == "", "Python complained"


async def test_a_program_that_ends_by_itself() -> None:
    code = (
        START
        + """
async def main():
    api = EnumClient()
    stream = api.stream()
    stream.on("event")(ready)
    await stream.connect()
    await asyncio.sleep(0.2)

asyncio.run(main())
"""
    )
    assert await _stop(code, expect=0, interrupt=False) == ""


async def _stop(code: str, expect: int, interrupt: bool = True) -> str:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send(subscribed(m), event(1))

    async with running(talk) as api:
        env = {**os.environ, "ENUM_KEY": "enum_test", "ENUM_URL": api.client._base}
        # -X dev: everything Python can complain about.
        program = await asyncio.create_subprocess_exec(
            *(sys.executable, "-X", "dev", "-c", code),
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        assert program.stdout
        async with asyncio.timeout(20):
            assert (await program.stdout.readline()).strip() == b"ready"
            if interrupt:
                program.send_signal(signal.SIGINT)
            _, said = await program.communicate()
        assert program.returncode == expect, said.decode()
        # It also says when a step took over 0.1 seconds, which is about the machine.
        lines = said.decode().splitlines()
        return "\n".join(line for line in lines if not line.startswith("Executing <"))

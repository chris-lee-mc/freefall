"""Exercise routine replay against synthetic Session frames and command results."""

import asyncio

import pytest

from freefall.capture.ring import META_GRACE_S
from freefall.server.session import HEADER
from test_protocol_spec import jpeg
from test_routine_steps import BUTTON
from test_routines import app


async def frame(client, number, *, captured=None, client_ts=0.75):
    seq = client.session.ring.seq + 1
    client.session.clock.t0_mono -= 0.05
    client.session.media(HEADER.pack(1, client_ts, seq) + jpeg())
    await client.receive(
        "ax.elements", table=f"t{seq}", frame_seq=seq, frame=[128, 96], elements=[dict(BUTTON, n=number)]
    )
    if captured is not None:
        await client.receive("media.frame.meta", seq=seq, display=7, captured=captured)
    return seq


async def begin(client):
    client.session.cfg.app_response_timeout_s = 0.3
    await client.register()
    client.reply = None
    await client.receive("input.text.append", text="run weekly report")
    await asyncio.wait_for(client.blocked.wait(), 2)
    assert client.lines == ['type #1 "Jev"']


async def acknowledge(client):
    client.reply = {"ok": True}
    await client.receive(
        "computer.command.results", results=[dict(cmd_id=client.commands[0]["cmd_id"], at=0.5, ok=True)]
    )
    # Wait for the brain to record receipt time before sending a queued JPEG.
    async with asyncio.timeout(2):
        while client.session.planning._last_dispatch_t is None:
            await asyncio.sleep(0)


async def finish(client, state, target=None):
    await asyncio.wait_for(client.session.job, 2)
    assert client.lines == ['type #1 "Jev"'] + ([f"press #{target}"] if target else [])
    assert client.data("task.updated")[-1]["state"] == state


@pytest.mark.parametrize("metadata_delay", [None, 0.02, META_GRACE_S + 0.02], ids=["together", "split", "beyond-grace"])
def test_late_preinput_frame_cannot_select_the_next_control(tmp_path, monkeypatch, metadata_delay):
    async def run():
        async with app(tmp_path, monkeypatch, mode="background") as client:
            await client.receive("media.frame.meta", seq=1, display=7, captured=0.05)
            await begin(client)
            await acknowledge(client)
            # The JPEG's envelope was stamped after the input. Only the
            # capture timestamp says this Search control is from before it.
            seq = await frame(client, 7, captured=0.4 if metadata_delay is None else None)
            await asyncio.sleep(0.02 if metadata_delay is None else metadata_delay)
            assert client.lines == ['type #1 "Jev"']
            if metadata_delay is not None:
                await client.receive("media.frame.meta", seq=seq, display=7, captured=0.4)
            await frame(client, 8, captured=0.6)
            await finish(client, "done", 8)

    asyncio.run(run())


@pytest.mark.parametrize("before_ack", [True, False])
def test_fresh_unchanged_frame_can_select_the_next_control(tmp_path, monkeypatch, before_ack):
    async def run():
        async with app(tmp_path, monkeypatch, mode="background") as client:
            await begin(client)
            if before_ack:
                await frame(client, 8, captured=0.6)
            await acknowledge(client)
            if not before_ack:
                await frame(client, 8, captured=0.6)
            assert not client.session.ring.newest().changed
            await finish(client, "done", 8)

    asyncio.run(run())


@pytest.mark.parametrize(
    "observation",
    ["no-frame", "preinput", "capture-tie", "missing-metadata", "legacy-pre-ack", "legacy-early-header", "legacy-tie"],
)
def test_routine_timeout_and_legacy_fallback(tmp_path, monkeypatch, observation):
    async def run():
        async with app(tmp_path, monkeypatch, mode="background") as client:
            if observation == "missing-metadata":
                await client.receive("media.frame.meta", seq=1, display=7, captured=0.05)
            await begin(client)
            if observation == "legacy-pre-ack":
                await frame(client, 7)
            await acknowledge(client)
            if observation == "preinput":
                await frame(client, 7, captured=0.4)
            elif observation == "capture-tie":
                await frame(client, 7, captured=0.5, client_ts=0.5)
            elif observation == "missing-metadata":
                await frame(client, 7)
            elif observation == "legacy-early-header":
                await frame(client, 7, client_ts=0.45)
            elif observation == "legacy-tie":
                await frame(client, 8, client_ts=0.5)
                await finish(client, "done", 8)
                return
            await finish(client, "stopped")

    asyncio.run(run())


@pytest.mark.parametrize("replacement_capture", [0.4, 0.7])
def test_replay_revalidates_a_replacement_frame_after_the_table_wait(tmp_path, monkeypatch, replacement_capture):
    async def run():
        async with app(tmp_path, monkeypatch, mode="background") as client:
            store = client.session.elements
            original = store.wait_for

            async def wait_for(seq, *args):
                if seq == 2:
                    await frame(client, 8, captured=replacement_capture)
                return await original(seq, *args)

            monkeypatch.setattr(store, "wait_for", wait_for)
            await begin(client)
            await acknowledge(client)
            await frame(client, 7, captured=0.6)
            if replacement_capture < 0.5:
                await finish(client, "stopped")
            else:
                await finish(client, "done", 8)

    asyncio.run(run())


@pytest.mark.parametrize("metadata_on_candidate", [True, False])
def test_late_metadata_can_invalidate_a_legacy_fallback_during_the_table_wait(
    tmp_path, monkeypatch, metadata_on_candidate
):
    async def run():
        async with app(tmp_path, monkeypatch, mode="background") as client:
            store = client.session.elements
            original = store.wait_for

            async def wait_for(seq, *args):
                if seq == 2:
                    # Either the candidate is known stale or the stream is now
                    # known to send split metadata and the candidate has none.
                    await client.receive(
                        "media.frame.meta",
                        seq=seq if metadata_on_candidate else 1,
                        display=7,
                        captured=0.4 if metadata_on_candidate else 0.05,
                    )
                return await original(seq, *args)

            monkeypatch.setattr(store, "wait_for", wait_for)
            await begin(client)
            await acknowledge(client)
            await frame(client, 7)
            await finish(client, "stopped")

    asyncio.run(run())

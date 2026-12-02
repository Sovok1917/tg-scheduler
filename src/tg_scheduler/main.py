from __future__ import annotations

import asyncio
import logging
import secrets
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, tzinfo
from typing import Any

from aiohttp import web
from telethon import TelegramClient, events, utils
from telethon.errors import MessageNotModifiedError, RPCError
from telethon.sessions import StringSession
from telethon.tl.functions import PingRequest
from telethon.tl.functions.channels import CreateChannelRequest
from telethon.tl.functions.messages import SendReactionRequest
from telethon.tl.types import (
    Channel,
    MessageActionPinMessage,
    PeerChannel,
    PeerChat,
    ReactionEmoji,
)

from tg_scheduler.config import Config, RuntimeSettings, parse_timezone, tz_label

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("tg_scheduler")

DEFAULT_CONTROL_TITLE = "TG Scheduler Control"


@dataclass
class ScheduledJob:
    job_id: str
    target_label: str
    target_peer: Any
    message: str
    target_dt: datetime
    source_msg_id: int
    task: asyncio.Task[None] | None = None


@dataclass
class BotState:
    settings: RuntimeSettings
    control_entity: Any
    control_peer_id: int
    jobs: dict[str, ScheduledJob] = field(default_factory=dict)
    msg_to_job: dict[int, str] = field(default_factory=dict)
    last_seen_text: dict[int, str] = field(default_factory=dict)
    status_msg_id: int | None = None
    last_event: str = "Ready. Send `/send <target> <time> <message>` below."
    bg_tasks: set[asyncio.Task[None]] = field(default_factory=set)


def parse_target_time(raw: str, tz: tzinfo) -> datetime:
    """
    Accepts:
      - HH:MM
      - HH:MM:SS
      - HH:MM:SS.fff
      - YYYY-MM-DDTHH:MM:SS(.fff) or YYYY-MM-DD_HH:MM:SS
    If only time is given and it already passed today, schedules for tomorrow.
    """
    now = datetime.now(tz)
    for fmt in ("%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d_%H:%M:%S"):
        try:
            dt = datetime.strptime(raw, fmt).replace(tzinfo=tz)
            if dt <= now:
                raise ValueError("Target datetime is already in the past.")
            return dt
        except ValueError as err:
            if "already in the past" in str(err):
                raise

    for fmt in ("%H:%M:%S.%f", "%H:%M:%S", "%H:%M"):
        try:
            t = datetime.strptime(raw, fmt).time()
            dt = datetime.combine(now.date(), t, tzinfo=tz)
            if dt <= now:
                dt += timedelta(days=1)
            return dt
        except ValueError:
            continue

    raise ValueError(
        "Invalid time format. Use HH:MM, HH:MM:SS, HH:MM:SS.mmm, or YYYY-MM-DDTHH:MM:SS"
    )


async def measure_min_rtt(client: TelegramClient, samples: int = 3) -> float:
    """Measures minimum round-trip time (seconds) to the connected Telegram DC."""
    best = float("inf")
    for _ in range(samples):
        t0 = time.perf_counter()
        await client(PingRequest(ping_id=secrets.randbits(63)))
        elapsed = time.perf_counter() - t0
        best = min(best, elapsed)
    return best


def render_dashboard(state: BotState) -> str:
    s = state.settings
    now_local = datetime.now(s.tz)
    lines = [
        "🟢 **TG Scheduler Control**",
        f"• Clock: `{now_local.strftime('%Y-%m-%d %H:%M:%S')}` (`{tz_label(s.tz)}`)",
        f"• Offset: `{s.offset_ms:+.1f} ms` | Lead: `{s.lead_sec:.1f} s` "
        f"| ID: `{state.control_peer_id}`",
        "",
        f"**Status:** {state.last_event}",
    ]
    if state.jobs:
        lines.append("")
        lines.append(f"**Pending ({len(state.jobs)}):**")
        for job in list(state.jobs.values())[-5:]:
            ts_str = job.target_dt.strftime("%H:%M:%S.%f")[:-3]
            lines.append(f"• `{job.job_id}` → `{job.target_label}` at `{ts_str}`")
    lines.append("")
    lines.append("_Use `↑` on your last `/send` to edit & reschedule. `/help` for commands._")
    return "\n".join(lines)


async def update_dashboard(
    client: TelegramClient,
    state: BotState,
    last_event: str | None = None,
) -> None:
    if last_event is not None:
        state.last_event = last_event

    text = render_dashboard(state)
    if state.status_msg_id is not None:
        try:
            await client.edit_message(state.control_entity, state.status_msg_id, text)
            return
        except MessageNotModifiedError:
            return
        except RPCError:
            state.status_msg_id = None

    msg = await client.send_message(state.control_entity, text)
    state.status_msg_id = msg.id
    try:
        await msg.pin(notify=False)
        async for recent in client.iter_messages(state.control_entity, limit=5):
            if isinstance(getattr(recent, "action", None), MessageActionPinMessage):
                await recent.delete()
    except RPCError:
        pass


async def react_safe(
    client: TelegramClient,
    peer: Any,
    msg_id: int,
    emoji: str,
) -> None:
    try:
        await client(
            SendReactionRequest(
                peer=peer,
                msg_id=msg_id,
                reaction=[ReactionEmoji(emoticon=emoji)],
            )
        )
    except RPCError:
        pass


def spawn_temp_toast(
    client: TelegramClient,
    state: BotState,
    text: str,
    delay: float = 4.0,
) -> None:
    async def _toast() -> None:
        try:
            msg = await client.send_message(state.control_entity, text)
            await asyncio.sleep(delay)
            await msg.delete()
        except RPCError:
            pass

    task = asyncio.create_task(_toast())
    state.bg_tasks.add(task)
    task.add_done_callback(state.bg_tasks.discard)


async def resolve_control_channel(client: TelegramClient, cfg: Config) -> Any:
    """
    Uses CONTROL_CHAT from env if provided; otherwise finds an existing
    private 'TG Scheduler Control' channel owned by you, or creates one.
    """
    dialogs = await client.get_dialogs(limit=100)

    if cfg.control_chat:
        lookup: int | str = (
            int(cfg.control_chat)
            if cfg.control_chat.lstrip("-").isdigit()
            else cfg.control_chat
        )
        return await client.get_entity(lookup)

    for dialog in dialogs:
        entity = dialog.entity
        if (
            isinstance(entity, Channel)
            and entity.title == DEFAULT_CONTROL_TITLE
            and entity.creator
        ):
            return entity

    result = await client(
        CreateChannelRequest(
            title=DEFAULT_CONTROL_TITLE,
            about="Command center for TG Scheduler userbot",
            megagroup=False,
        )
    )
    return result.chats[0]


async def resolve_target_peer(client: TelegramClient, target_raw: str) -> Any:
    """
    Resolves @usernames, marked IDs (-100...), or raw positive IDs copied
    from Telegram Desktop's 'Show Peer IDs in Profile' (e.g. 2202296046).
    """
    if not target_raw.lstrip("-").isdigit():
        return await client.get_input_entity(target_raw)

    raw_num = int(target_raw)
    candidates: list[Any] = [raw_num]
    if raw_num > 0:
        candidates.extend([PeerChannel(raw_num), PeerChat(raw_num)])

    for attempt in range(2):
        for candidate in candidates:
            try:
                return await client.get_input_entity(candidate)
            except ValueError:
                continue
        if attempt == 0:
            await client.get_dialogs(limit=300)

    raise ValueError(f"Cannot find any user, group, or channel with ID '{target_raw}'.")


async def precision_send_job(
    client: TelegramClient,
    job: ScheduledJob,
    state: BotState,
) -> None:
    tz = state.settings.tz
    try:
        target_ts = job.target_dt.timestamp()
        wake_up_delay = (target_ts - state.settings.lead_sec) - time.time()
        if wake_up_delay > 0:
            await asyncio.sleep(wake_up_delay)

        if not client.is_connected():
            await client.connect()

        rtt = await measure_min_rtt(client, samples=3)
        one_way_delay = min(rtt / 2.0, 0.250)
        fire_ts = target_ts - one_way_delay + (state.settings.offset_ms / 1000.0)

        remaining = fire_ts - time.time()
        if remaining > 0.002:
            await asyncio.sleep(remaining - 0.002)

        deadline = time.perf_counter() + max(0.0, fire_ts - time.time())
        while time.perf_counter() < deadline:
            pass

        fired_local = datetime.now(tz)
        sent = await client.send_message(job.target_peer, job.message)
        ack_local = datetime.now(tz)

        server_time = sent.date.astimezone(tz)
        report = (
            f"✅ Sent `{job.job_id}` → `{job.target_label}` | "
            f"Target `{job.target_dt.strftime('%H:%M:%S.%f')[:-3]}` | "
            f"RTT comp `{one_way_delay * 1000:.1f} ms` | "
            f"Fired `{fired_local.strftime('%H:%M:%S.%f')[:-3]}` | "
            f"Ack `{ack_local.strftime('%H:%M:%S.%f')[:-3]}` | "
            f"Server `{server_time.strftime('%H:%M:%S')}`"
        )
        state.jobs.pop(job.job_id, None)
        await react_safe(client, state.control_entity, job.source_msg_id, "🔥")
        await update_dashboard(client, state, report)
    except asyncio.CancelledError:
        logger.info("Job %s cancelled.", job.job_id)
        raise
    except Exception as exc:
        logger.exception("Failed job %s", job.job_id)
        state.jobs.pop(job.job_id, None)
        await react_safe(client, state.control_entity, job.source_msg_id, "👎")
        await update_dashboard(client, state, f"❌ Job `{job.job_id}` failed: `{exc}`")
    finally:
        state.jobs.pop(job.job_id, None)


async def start_http_server(
    port: int,
    client: TelegramClient,
    jobs: dict[str, ScheduledJob],
) -> None:
    """Lightweight HTTP server for Render Web Services & external keep-alive pingers."""

    async def health(_request: web.Request) -> web.Response:
        status = {
            "ok": True,
            "telegram_connected": client.is_connected(),
            "pending_jobs": len(jobs),
        }
        return web.json_response(status)

    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host="0.0.0.0", port=port)
    await site.start()
    logger.info("HTTP health server listening on 0.0.0.0:%d", port)


async def async_main() -> None:
    cfg = Config.from_env()
    settings = RuntimeSettings.load(cfg)

    client = TelegramClient(
        StringSession(cfg.string_session),
        cfg.api_id,
        cfg.api_hash,
    )
    await client.start()
    me = await client.get_me()
    logger.info("Logged in as %s (id=%s)", me.username or me.first_name, me.id)

    control_entity = await resolve_control_channel(client, cfg)
    control_peer_id = utils.get_peer_id(control_entity)
    logger.info("Using control chat: %s (id=%s)", DEFAULT_CONTROL_TITLE, control_peer_id)

    state = BotState(
        settings=settings,
        control_entity=control_entity,
        control_peer_id=control_peer_id,
    )
    await update_dashboard(client, state)

    @client.on(events.NewMessage(chats=[control_peer_id]))
    @client.on(events.MessageEdited(chats=[control_peer_id]))
    async def on_control_message(
        event: events.NewMessage.Event | events.MessageEdited.Event,
    ) -> None:
        if event.id == state.status_msg_id:
            return

        text = (event.raw_text or "").strip()

        if isinstance(event, events.MessageEdited.Event):
            if state.last_seen_text.get(event.id) == text:
                return

        if len(state.last_seen_text) >= 200:
            state.last_seen_text.pop(next(iter(state.last_seen_text)))
        state.last_seen_text[event.id] = text

        if not text.startswith("/"):
            return

        parts = text.split(maxsplit=3)
        cmd = parts[0].lower()

        if cmd == "/help":
            await event.reply(
                "**Commands:**\n"
                "`/send <@user_or_id> <HH:MM[:SS[.mmm]]> <message>`\n"
                "`/chats [filter]` — list your chat IDs\n"
                "`/list` — show pending jobs\n"
                "`/cancel [id]` — cancel job (or last scheduled if no ID)\n"
                "`/clear [count]` — delete chat history (keeps pinned dashboard)\n"
                "`/settings` — refresh pinned status panel\n"
                "`/tz <zone>` — set timezone (e.g. `Europe/Minsk`, `UTC+3`)\n"
                "`/offset <ms>` — set timing offset in ms\n"
                "`/lead <sec>` — set pre-warm lead time in seconds\n"
                "💡 _Press `↑` on your `/send` command to edit & re-run it._"
            )
            return

        if cmd == "/chats":
            query = text.split(maxsplit=1)[1].strip().lower() if len(parts) >= 2 else ""
            dialogs = await client.get_dialogs(limit=100)
            lines = []
            for dialog in dialogs:
                name = dialog.name or "(unnamed)"
                if query and query not in name.lower():
                    continue
                username = getattr(dialog.entity, "username", None)
                u_str = f" (@{username})" if username else ""
                lines.append(f"• `{dialog.id}` — {name}{u_str}")
                if len(lines) >= 25:
                    break
            if not lines:
                await event.reply("No matching chats found.")
            else:
                await event.reply("**Chats (use the ID with `/send`):**\n" + "\n".join(lines))
            return

        if cmd == "/settings":
            await react_safe(client, control_entity, event.id, "👍")
            await update_dashboard(client, state, "Refreshed settings.")
            return

        if cmd == "/tz":
            if len(parts) < 2:
                now_local = datetime.now(settings.tz)
                spawn_temp_toast(
                    client,
                    state,
                    f"Timezone: `{tz_label(settings.tz)}` (`{now_local.strftime('%H:%M:%S')}`)",
                )
                return
            raw_tz = text.split(maxsplit=1)[1].strip()
            try:
                new_tz = parse_timezone(raw_tz)
            except ValueError as err:
                spawn_temp_toast(client, state, f"❌ {err}")
                return
            settings.timezone_str = raw_tz
            settings.tz = new_tz
            settings.save()
            await react_safe(client, control_entity, event.id, "👍")
            await update_dashboard(client, state, f"Timezone set to `{tz_label(new_tz)}`.")
            return

        if cmd == "/offset":
            if len(parts) < 2:
                spawn_temp_toast(client, state, f"Current offset: `{settings.offset_ms:+.1f} ms`")
                return
            try:
                val = float(parts[1])
            except ValueError:
                spawn_temp_toast(client, state, "❌ Usage: `/offset <ms>` (e.g. `/offset -25`)")
                return
            settings.offset_ms = val
            settings.save()
            await react_safe(client, control_entity, event.id, "👍")
            await update_dashboard(client, state, f"Offset set to `{val:+.1f} ms`.")
            return

        if cmd == "/lead":
            if len(parts) < 2:
                spawn_temp_toast(client, state, f"Current lead: `{settings.lead_sec:.1f} s`")
                return
            try:
                val = float(parts[1])
                if not (0.5 <= val <= 30.0):
                    raise ValueError
            except ValueError:
                spawn_temp_toast(client, state, "❌ Usage: `/lead <seconds>` (`0.5`–`30.0`)")
                return
            settings.lead_sec = val
            settings.save()
            await react_safe(client, control_entity, event.id, "👍")
            await update_dashboard(client, state, f"Lead time set to `{val:.1f} s`.")
            return

        if cmd == "/list":
            if not state.jobs:
                await event.reply("No pending jobs.")
                return
            lines = []
            for job in state.jobs.values():
                ts_str = job.target_dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                lines.append(
                    f"• `{job.job_id}` → `{job.target_label}` at `{ts_str}`"
                )
            await event.reply("**Pending jobs:**\n" + "\n".join(lines))
            return

        if cmd == "/cancel":
            if not state.jobs:
                spawn_temp_toast(client, state, "No pending jobs to cancel.")
                return
            job_id = parts[1].strip() if len(parts) >= 2 else next(reversed(state.jobs))
            job = state.jobs.pop(job_id, None)
            if not job or not job.task:
                spawn_temp_toast(client, state, f"Job `{job_id}` not found.")
                return
            job.task.cancel()
            await react_safe(client, control_entity, event.id, "👍")
            await update_dashboard(
                client,
                state,
                f"🛑 Cancelled `{job_id}` (`{job.target_label}`).",
            )
            return

        if cmd == "/clear":
            count_limit: int | None = None
            if len(parts) >= 2:
                try:
                    count_limit = int(parts[1])
                    if count_limit <= 0:
                        raise ValueError
                except ValueError:
                    spawn_temp_toast(client, state, "❌ Usage: `/clear` or `/clear <count>`")
                    return

            ids: list[int] = []
            fetch_limit = (count_limit + 1) if count_limit is not None else 500
            async for msg in client.iter_messages(control_entity, limit=fetch_limit):
                if msg.id == state.status_msg_id:
                    continue
                if msg.id == 1 and getattr(msg, "action", None) is not None:
                    continue
                ids.append(msg.id)

            deleted = 0
            for i in range(0, len(ids), 100):
                chunk = ids[i : i + 100]
                try:
                    await client.delete_messages(control_entity, chunk)
                    deleted += len(chunk)
                except RPCError as err:
                    logger.warning("Failed deleting some messages: %s", err)

            await update_dashboard(client, state, f"🧹 Cleared {deleted} message(s).")
            return

        if cmd == "/send":
            if len(parts) < 4:
                spawn_temp_toast(
                    client,
                    state,
                    "❌ Usage: `/send <@user_or_id> <HH:MM[:SS[.mmm]]> <message>`",
                )
                return

            target_raw, time_raw, msg_body = parts[1], parts[2], parts[3]

            try:
                target_dt = parse_target_time(time_raw, settings.tz)
            except ValueError as err:
                spawn_temp_toast(client, state, f"❌ {err}")
                return

            try:
                peer = await resolve_target_peer(client, target_raw)
            except (ValueError, RPCError, OSError) as err:
                spawn_temp_toast(
                    client,
                    state,
                    f"❌ Could not resolve `{target_raw}`: `{err}`",
                )
                return

            replaced_id: str | None = None
            prev_job_id = state.msg_to_job.get(event.id)
            if prev_job_id and prev_job_id in state.jobs:
                prev_job = state.jobs.pop(prev_job_id)
                if prev_job.task:
                    prev_job.task.cancel()
                    replaced_id = prev_job_id

            job_id = uuid.uuid4().hex[:6]
            job = ScheduledJob(
                job_id=job_id,
                target_label=target_raw,
                target_peer=peer,
                message=msg_body,
                target_dt=target_dt,
                source_msg_id=event.id,
            )
            state.jobs[job_id] = job
            job.task = asyncio.create_task(precision_send_job(client, job, state))

            if len(state.msg_to_job) >= 200:
                state.msg_to_job.pop(next(iter(state.msg_to_job)))
            state.msg_to_job[event.id] = job_id

            ts_str = target_dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
            action = f"♻️ Replaced `{replaced_id}` →" if replaced_id else "⏱️ Scheduled"
            await react_safe(client, control_entity, event.id, "👍")
            await update_dashboard(
                client,
                state,
                f"{action} `{job_id}` → `{target_raw}` at `{ts_str}`",
            )

    await start_http_server(cfg.port, client, state.jobs)
    await client.run_until_disconnected()


def run() -> None:
    asyncio.run(async_main())


if __name__ == "__main__":
    run()

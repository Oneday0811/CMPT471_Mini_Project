import asyncio
import sys
import threading
import time
from dataclasses import dataclass, field

import common
import interop_proxy as interop_proxy_module
import tel_switch as tel_switch_module
import voip_forwarder as voip_forwarder_module

from common import (
    TEL_SWITCH_HOST,
    TEL_SWITCH_PORT,
    VOIP_FORWARDER_HOST,
    VOIP_FORWARDER_PORT,
    make_id,
    read_json,
    send_json,
)
from interop_proxy import InteroperationProxy
from overlay_service import (
    OVERLAY_NAME,
    OVERLAY_SERVICE,
    TEL_TO_VOIP_ALIAS,
    TEL_USERS,
    VOIP_TO_TEL_ALIAS,
    VOIP_URI_TO_TEL_NUMBER,
    VOIP_USERS,
    overlay_route_lines,
    overlay_summary_lines,
)
from tel_switch import TelephoneSwitch
from voip_forwarder import VoIPForwarder

_CONSOLE_LOCK = threading.Lock()
_PROMPT_TEXT = ""
_PROMPT_ACTIVE = False


def _clear_current_line() -> None:
    sys.stdout.write("\r" + (" " * 200) + "\r")


def console_message(text: str) -> None:
    """Print logs without breaking the current command prompt."""
    global _PROMPT_TEXT, _PROMPT_ACTIVE
    with _CONSOLE_LOCK:
        if _PROMPT_ACTIVE:
            _clear_current_line()
        sys.stdout.write(text + "\n")
        if _PROMPT_ACTIVE:
            sys.stdout.write(_PROMPT_TEXT)
        sys.stdout.flush()


async def read_command(prompt: str) -> str:
    """Read one command while background logs can still show up."""
    global _PROMPT_TEXT, _PROMPT_ACTIVE
    with _CONSOLE_LOCK:
        _PROMPT_TEXT = prompt
        _PROMPT_ACTIVE = True
        sys.stdout.write(prompt)
        sys.stdout.flush()

    line = await asyncio.to_thread(input, "")

    with _CONSOLE_LOCK:
        _PROMPT_ACTIVE = False

    return line


def tagged(tag: str, text: str) -> None:
    console_message(f"[{tag}] {text}")


def patched_log(component: str, text: str) -> None:
    """Swap normal logging for a console-safe version in the demo UI."""
    now = time.strftime("%H:%M:%S")
    console_message(f"[{now}] [{component}] {text}")


common.log = patched_log
interop_proxy_module.log = patched_log
tel_switch_module.log = patched_log
voip_forwarder_module.log = patched_log


@dataclass
class ConsoleState:
    mode: str = "main"
    current_voip: str | None = None
    current_tel: str | None = None
    latest_voip_session: dict[str, str | None] = field(default_factory=dict)
    latest_tel_call: dict[str, str | None] = field(default_factory=dict)


class ManagedVoIPClient:
    """Console managed VoIP user used in the all-in-one demo app."""
    def __init__(self, label: str, uri: str, state: ConsoleState) -> None:
        self.label = label
        self.uri = uri
        self.state = state
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.active_sessions: set[str] = set()

    @property
    def tag(self) -> str:
        return f"VOIP {self.label}"

    def remember_session(self, sid: str | None) -> None:
        if sid and sid.startswith("voip-"):
            self.active_sessions.add(sid)
            self.state.latest_voip_session[self.label] = sid

    def forget_session(self, sid: str | None) -> None:
        if not sid:
            return
        self.active_sessions.discard(sid)
        if self.state.latest_voip_session.get(self.label) == sid:
            self.state.latest_voip_session[self.label] = None

    async def start(self) -> None:
        """Connect this demo user to the forwarder and register it."""
        self.reader, self.writer = await asyncio.open_connection(
            VOIP_FORWARDER_HOST,
            VOIP_FORWARDER_PORT,
        )
        await send_json(
            self.writer,
            {
                "msg_type": "REGISTER",
                "src_uri": self.uri,
                "dst_uri": "forwarder@voip.local",
                "session_id": f"register-{self.label}",
                "payload": "",
            },
        )
        asyncio.create_task(self.receiver_loop())
        tagged(self.tag, f"ready as {self.uri}")

    async def receiver_loop(self) -> None:
        """React to incoming signaling and keep the latest session easy to find."""
        assert self.reader is not None
        assert self.writer is not None
        while True:
            msg = await read_json(self.reader)
            if msg is None:
                tagged(self.tag, "disconnected")
                return

            msg_type = msg.get("msg_type")
            sid = msg.get("session_id")
            self.remember_session(sid)

            if msg_type == "INVITE":
                tagged(self.tag, f"Incoming INVITE from {msg['src_uri']} (session {sid})")
                await send_json(
                    self.writer,
                    {
                        "msg_type": "RINGING",
                        "src_uri": self.uri,
                        "dst_uri": msg["src_uri"],
                        "session_id": sid,
                        "payload": "",
                    },
                )
                tagged(self.tag, f"auto-sent RINGING for {sid}")
            else:
                tagged(self.tag, f"RECV {msg}")

            if msg_type in {"BYE", "ERROR"}:
                self.forget_session(sid)

    async def invite(self, dst_uri: str) -> None:
        assert self.writer is not None
        sid = make_id("voip")
        self.remember_session(sid)
        await send_json(
            self.writer,
            {
                "msg_type": "INVITE",
                "src_uri": self.uri,
                "dst_uri": dst_uri,
                "session_id": sid,
                "payload": "",
            },
        )
        tagged(self.tag, f"sent INVITE to {dst_uri} (session {sid})")

    async def text(self, session_id: str, message: str) -> None:
        assert self.writer is not None
        await send_json(
            self.writer,
            {
                "msg_type": "TEXT",
                "src_uri": self.uri,
                "dst_uri": "unknown",
                "session_id": session_id,
                "payload": message,
            },
        )
        tagged(self.tag, f"sent TEXT on {session_id}: {message}")

    async def accept(self, session_id: str) -> None:
        assert self.writer is not None
        await send_json(
            self.writer,
            {
                "msg_type": "ACCEPT",
                "src_uri": self.uri,
                "dst_uri": "unknown",
                "session_id": session_id,
                "payload": "",
            },
        )
        tagged(self.tag, f"sent ACCEPT for {session_id}")

    async def bye(self, session_id: str) -> None:
        assert self.writer is not None
        await send_json(
            self.writer,
            {
                "msg_type": "BYE",
                "src_uri": self.uri,
                "dst_uri": "unknown",
                "session_id": session_id,
                "payload": "",
            },
        )
        self.forget_session(session_id)
        tagged(self.tag, f"sent BYE for {session_id}")

    def show_sessions(self) -> None:
        tagged(self.tag, f"sessions = {sorted(self.active_sessions)}")
        tagged(self.tag, f"latest = {self.state.latest_voip_session.get(self.label)}")


class ManagedTelEndpoint:
    """Console managed telephone endpoint used in the demo app."""
    def __init__(self, number: str, state: ConsoleState) -> None:
        self.number = number
        self.state = state
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.active_calls: set[str] = set()

    @property
    def tag(self) -> str:
        return f"TEL {self.number}"

    def remember_call(self, call_id: str | None) -> None:
        if call_id and call_id.startswith("tel-"):
            self.active_calls.add(call_id)
            self.state.latest_tel_call[self.number] = call_id

    def forget_call(self, call_id: str | None) -> None:
        if not call_id:
            return
        self.active_calls.discard(call_id)
        if self.state.latest_tel_call.get(self.number) == call_id:
            self.state.latest_tel_call[self.number] = None

    async def start(self) -> None:
        """Connect this demo endpoint to the switch and attach it."""
        self.reader, self.writer = await asyncio.open_connection(
            TEL_SWITCH_HOST,
            TEL_SWITCH_PORT,
        )
        await send_json(
            self.writer,
            {
                "opcode": "ATTACH",
                "src_number": self.number,
                "dst_number": "switch",
                "call_id": f"attach-{self.number}",
                "payload": "",
            },
        )
        asyncio.create_task(self.receiver_loop())
        tagged(self.tag, f"ready as {self.number}")

    async def receiver_loop(self) -> None:
        """React to incoming signaling and keep the latest call easy to find."""
        assert self.reader is not None
        assert self.writer is not None
        while True:
            msg = await read_json(self.reader)
            if msg is None:
                tagged(self.tag, "disconnected")
                return

            opcode = msg.get("opcode")
            call_id = msg.get("call_id")
            self.remember_call(call_id)

            if opcode == "SETUP":
                tagged(self.tag, f"Incoming SETUP from {msg['src_number']} (call {call_id})")
                await send_json(
                    self.writer,
                    {
                        "opcode": "ALERT",
                        "src_number": self.number,
                        "dst_number": msg["src_number"],
                        "call_id": call_id,
                        "payload": "",
                    },
                )
                tagged(self.tag, f"auto-sent ALERT for {call_id}")
            else:
                tagged(self.tag, f"RECV {msg}")

            if opcode in {"RELEASE", "ERROR"}:
                self.forget_call(call_id)

    async def call(self, dst_number: str) -> None:
        assert self.writer is not None
        call_id = make_id("tel")
        self.remember_call(call_id)
        await send_json(
            self.writer,
            {
                "opcode": "SETUP",
                "src_number": self.number,
                "dst_number": dst_number,
                "call_id": call_id,
                "payload": "",
            },
        )
        tagged(self.tag, f"sent SETUP to {dst_number} (call {call_id})")

    async def text(self, call_id: str, message: str) -> None:
        assert self.writer is not None
        await send_json(
            self.writer,
            {
                "opcode": "TEXT",
                "src_number": self.number,
                "dst_number": "unknown",
                "call_id": call_id,
                "payload": message,
            },
        )
        tagged(self.tag, f"sent TEXT on {call_id}: {message}")

    async def answer(self, call_id: str) -> None:
        assert self.writer is not None
        await send_json(
            self.writer,
            {
                "opcode": "CONNECT",
                "src_number": self.number,
                "dst_number": "unknown",
                "call_id": call_id,
                "payload": "",
            },
        )
        tagged(self.tag, f"sent CONNECT for {call_id}")

    async def hangup(self, call_id: str) -> None:
        assert self.writer is not None
        await send_json(
            self.writer,
            {
                "opcode": "RELEASE",
                "src_number": self.number,
                "dst_number": "unknown",
                "call_id": call_id,
                "payload": "",
            },
        )
        self.forget_call(call_id)
        tagged(self.tag, f"sent RELEASE for {call_id}")

    def show_calls(self) -> None:
        tagged(self.tag, f"calls = {sorted(self.active_calls)}")
        tagged(self.tag, f"latest = {self.state.latest_tel_call.get(self.number)}")


def resolve_voip_label(token: str) -> str | None:
    if token in VOIP_USERS:
        return token
    for label, uri in VOIP_USERS.items():
        if token == uri:
            return label
    return None


def resolve_voip_session(token: str, label: str, state: ConsoleState) -> str | None:
    return state.latest_voip_session.get(label) if token == "latest" else token


def resolve_tel_call(token: str, number: str, state: ConsoleState) -> str | None:
    return state.latest_tel_call.get(number) if token == "latest" else token


def print_help() -> None:
    """Show the available commands in each console mode."""
    console_message("")
    console_message(f"Overlay: {OVERLAY_NAME}")
    console_message(f"Service: {OVERLAY_SERVICE}")
    console_message("")
    console_message("MAIN mode commands:")
    console_message("  users")
    console_message("  overlay")
    console_message("  state")
    console_message("  use voip <alice|bob|carol>")
    console_message("  use tel <1001|1002|1003>")
    console_message("  help")
    console_message("  quit")
    console_message("")
    console_message("VOIP mode examples:")
    console_message("  invite 1001@pstn.local")
    console_message("  sessions")
    console_message("  text latest hello")
    console_message("  bye latest")
    console_message("  back")
    console_message("")
    console_message("TEL mode examples:")
    console_message("  call 2001")
    console_message("  calls")
    console_message("  answer latest")
    console_message("  text latest hi")
    console_message("  hangup latest")
    console_message("  back")
    console_message("")


def print_users() -> None:
    """Show the overlay members and the current address mappings."""
    for line in overlay_summary_lines():
        console_message(line)
    for line in overlay_route_lines():
        console_message(line)
    console_message("VoIP users:")
    for label, uri in VOIP_USERS.items():
        console_message(f"  {label} -> {uri} -> TEL caller ID {VOIP_URI_TO_TEL_NUMBER[uri]}")
    console_message("Telephone endpoints:")
    for number in TEL_USERS:
        console_message(f"  {number} -> reachable from VoIP as {number}@pstn.local")
    console_message("Telephone-to-VoIP dial numbers:")
    for number, uri in sorted(TEL_TO_VOIP_ALIAS.items()):
        console_message(f"  {number} -> {uri}")


def print_voip_help(selected: str) -> None:
    console_message(f"VOIP mode ({selected}) commands:")
    console_message("  invite <dst_uri>")
    console_message("  text <session_id|latest> <message>")
    console_message("  accept <session_id|latest>")
    console_message("  bye <session_id|latest>")
    console_message("  sessions")
    console_message("  state")
    console_message("  back")


def print_tel_help(selected: str) -> None:
    console_message(f"TEL mode ({selected}) commands:")
    console_message("  call <dst_number>")
    console_message("  text <call_id|latest> <message>")
    console_message("  answer <call_id|latest>")
    console_message("  hangup <call_id|latest>")
    console_message("  calls")
    console_message("  state")
    console_message("  back")


def prompt_for_mode(state: ConsoleState) -> str:
    if state.mode == "voip" and state.current_voip:
        return f"voip({state.current_voip})> "
    if state.mode == "tel" and state.current_tel:
        return f"tel({state.current_tel})> "
    return "main> "


async def handle_main_command(raw: str, state: ConsoleState) -> bool:
    """Handle top-level demo commands like mode switching and help."""
    parts = raw.strip().split()
    if not parts:
        return True

    cmd = parts[0].lower()
    if cmd in {"quit", "exit"}:
        tagged("MAIN", "stopping")
        return False
    if cmd == "help":
        print_help()
        return True
    if cmd == "users":
        print_users()
        return True
    if cmd == "overlay":
        for line in overlay_summary_lines():
            console_message(line)
        for line in overlay_route_lines():
            console_message(line)
        return True
    if cmd == "state":
        tagged("MAIN", f"mode = {state.mode}")
        tagged("MAIN", f"selected voip = {state.current_voip}")
        tagged("MAIN", f"selected tel = {state.current_tel}")
        return True
    if cmd == "use" and len(parts) == 3:
        side = parts[1].lower()
        target = parts[2]
        if side == "voip":
            label = resolve_voip_label(target)
            if label is None:
                tagged("MAIN", f"unknown voip user: {target}")
            else:
                state.mode = "voip"
                state.current_voip = label
                tagged("MAIN", f"switched to VOIP mode for {label}")
            return True
        if side == "tel":
            if target not in TEL_USERS:
                tagged("MAIN", f"unknown tel endpoint: {target}")
            else:
                state.mode = "tel"
                state.current_tel = target
                tagged("MAIN", f"switched to TEL mode for {target}")
            return True
    tagged(
        "MAIN",
        "try: overlay / users / use voip <name> / use tel <number> / state / help / quit",
    )
    return True


async def handle_voip_command(raw: str, state: ConsoleState, clients: dict[str, ManagedVoIPClient]) -> bool:
    """Handle commands for the currently selected VoIP user."""
    if state.current_voip is None:
        state.mode = "main"
        tagged("MAIN", "no selected voip user")
        return True

    client = clients[state.current_voip]
    parts = raw.strip().split()
    if not parts:
        return True

    cmd = parts[0].lower()
    if cmd in {"back", "main"}:
        state.mode = "main"
        tagged("MAIN", "back to MAIN mode")
        return True
    if cmd in {"quit", "exit"}:
        tagged("MAIN", "stopping")
        return False
    if cmd == "help":
        print_voip_help(state.current_voip)
        return True
    if cmd == "sessions":
        client.show_sessions()
        return True
    if cmd == "state":
        tagged(client.tag, f"latest = {state.latest_voip_session.get(state.current_voip)}")
        return True

    try:
        if cmd == "invite" and len(parts) == 2:
            await client.invite(parts[1])
        elif cmd == "text" and len(parts) >= 3:
            sid = resolve_voip_session(parts[1], state.current_voip, state)
            if sid is None:
                tagged(client.tag, "no latest session")
            else:
                await client.text(sid, " ".join(parts[2:]))
        elif cmd == "accept" and len(parts) == 2:
            sid = resolve_voip_session(parts[1], state.current_voip, state)
            if sid is None:
                tagged(client.tag, "no latest session")
            else:
                await client.accept(sid)
        elif cmd == "bye" and len(parts) == 2:
            sid = resolve_voip_session(parts[1], state.current_voip, state)
            if sid is None:
                tagged(client.tag, "no latest session")
            else:
                await client.bye(sid)
        else:
            tagged(client.tag, "bad command")
            print_voip_help(state.current_voip)
    except Exception as exc:
        tagged(client.tag, f"command failed: {exc}")
    return True


async def handle_tel_command(raw: str, state: ConsoleState, endpoints: dict[str, ManagedTelEndpoint]) -> bool:
    """Handle commands for the currently selected telephone endpoint."""
    if state.current_tel is None:
        state.mode = "main"
        tagged("MAIN", "no selected tel endpoint")
        return True

    endpoint = endpoints[state.current_tel]
    parts = raw.strip().split()
    if not parts:
        return True

    cmd = parts[0].lower()
    if cmd in {"back", "main"}:
        state.mode = "main"
        tagged("MAIN", "back to MAIN mode")
        return True
    if cmd in {"quit", "exit"}:
        tagged("MAIN", "stopping")
        return False
    if cmd == "help":
        print_tel_help(state.current_tel)
        return True
    if cmd == "calls":
        endpoint.show_calls()
        return True
    if cmd == "state":
        tagged(endpoint.tag, f"latest = {state.latest_tel_call.get(state.current_tel)}")
        return True

    try:
        if cmd == "call" and len(parts) == 2:
            await endpoint.call(parts[1])
        elif cmd == "text" and len(parts) >= 3:
            cid = resolve_tel_call(parts[1], state.current_tel, state)
            if cid is None:
                tagged(endpoint.tag, "no latest call")
            else:
                await endpoint.text(cid, " ".join(parts[2:]))
        elif cmd == "answer" and len(parts) == 2:
            cid = resolve_tel_call(parts[1], state.current_tel, state)
            if cid is None:
                tagged(endpoint.tag, "no latest call")
            else:
                await endpoint.answer(cid)
        elif cmd == "hangup" and len(parts) == 2:
            cid = resolve_tel_call(parts[1], state.current_tel, state)
            if cid is None:
                tagged(endpoint.tag, "no latest call")
            else:
                await endpoint.hangup(cid)
        else:
            tagged(endpoint.tag, "bad command")
            print_tel_help(state.current_tel)
    except Exception as exc:
        tagged(endpoint.tag, f"command failed: {exc}")
    return True


async def console_loop(
    state: ConsoleState,
    clients: dict[str, ManagedVoIPClient],
    endpoints: dict[str, ManagedTelEndpoint],
) -> None:
    """Run the interactive shell that drives the whole demo."""
    print_help()
    print_users()

    while True:
        raw = await read_command(prompt_for_mode(state))
        if state.mode == "main":
            running = await handle_main_command(raw, state)
        elif state.mode == "voip":
            running = await handle_voip_command(raw, state, clients)
        else:
            running = await handle_tel_command(raw, state, endpoints)

        if not running:
            return


async def main() -> None:
    """Start both networks, the proxy, and the demo endpoints."""
    state = ConsoleState(
        latest_voip_session={label: None for label in VOIP_USERS},
        latest_tel_call={number: None for number in TEL_USERS},
    )

    voip_forwarder = VoIPForwarder()
    tel_switch = TelephoneSwitch()
    proxy = InteroperationProxy(
        voip_to_tel_alias=VOIP_TO_TEL_ALIAS,
        tel_to_voip_alias=TEL_TO_VOIP_ALIAS,
        voip_uri_to_tel_number=VOIP_URI_TO_TEL_NUMBER,
    )

    tasks: list[asyncio.Task] = []
    tasks.append(asyncio.create_task(voip_forwarder.start()))
    tasks.append(asyncio.create_task(tel_switch.start()))
    await asyncio.sleep(0.5)
    tasks.append(asyncio.create_task(proxy.start()))
    await asyncio.sleep(1.0)

    clients = {
        label: ManagedVoIPClient(label=label, uri=uri, state=state)
        for label, uri in VOIP_USERS.items()
    }
    endpoints = {
        number: ManagedTelEndpoint(number=number, state=state)
        for number in TEL_USERS
    }

    for client in clients.values():
        await client.start()
    for endpoint in endpoints.values():
        await endpoint.start()

    await asyncio.sleep(0.8)

    try:
        await console_loop(state, clients, endpoints)
    finally:
        for writer in [
            *(client.writer for client in clients.values()),
            *(endpoint.writer for endpoint in endpoints.values()),
            proxy.voip_writer,
            proxy.tel_writer,
        ]:
            if writer is not None:
                writer.close()

        current = asyncio.current_task()
        remaining = [t for t in asyncio.all_tasks() if t is not current]
        for task in remaining:
            task.cancel()
        await asyncio.gather(*remaining, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(main())


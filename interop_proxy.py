import asyncio
import time
from dataclasses import dataclass, field

from common import (
    PROXY_TEL_GATEWAY,
    PROXY_VOIP_URI,
    SESSION_TIMEOUT,
    TEL_SWITCH_HOST,
    TEL_SWITCH_PORT,
    VOIP_FORWARDER_HOST,
    VOIP_FORWARDER_PORT,
    make_id,
    log,
    read_json,
    send_json,
)
from overlay_service import (
    TEL_TO_VOIP_ALIAS,
    VOIP_TO_TEL_ALIAS,
    VOIP_URI_TO_TEL_NUMBER,
)


@dataclass
class CompoundSession:
    compound_id: str
    voip_leg_id: str
    tel_leg_id: str
    voip_src: str
    voip_dst: str
    tel_src: str
    tel_dst: str
    origin: str
    created_at: float = field(default_factory=time.time)
    last_activity: float = field(default_factory=time.time)
    setup_start: float = field(default_factory=time.time)
    answered_at: float | None = None
    state: str = "INIT"
    releasing: bool = False


class InteroperationProxy:
    """Bridge the two networks and keep compound sessions in sync."""
    def __init__(
        self,
        voip_to_tel_alias: dict[str, str] | None = None,
        tel_to_voip_alias: dict[str, str] | None = None,
        voip_uri_to_tel_number: dict[str, str] | None = None,
    ) -> None:
        self.voip_reader: asyncio.StreamReader | None = None
        self.voip_writer: asyncio.StreamWriter | None = None
        self.tel_reader: asyncio.StreamReader | None = None
        self.tel_writer: asyncio.StreamWriter | None = None
        self.background_tasks: list[asyncio.Task] = []

        self.compound_sessions: dict[str, CompoundSession] = {}
        self.by_voip_leg: dict[str, str] = {}
        self.by_tel_leg: dict[str, str] = {}

        self.voip_to_tel_alias = voip_to_tel_alias or VOIP_TO_TEL_ALIAS
        self.tel_to_voip_alias = tel_to_voip_alias or TEL_TO_VOIP_ALIAS
        self.voip_uri_to_tel_number = voip_uri_to_tel_number or VOIP_URI_TO_TEL_NUMBER

    async def start(self) -> None:
        """Start both proxy legs and keep the translator running."""
        await self.connect_to_voip_network()
        await self.connect_to_tel_network()

        self.background_tasks = [
            asyncio.create_task(self.consume_voip()),
            asyncio.create_task(self.consume_tel()),
            asyncio.create_task(self.timeout_reaper()),
        ]

        log("PROXY", "Proxy is running")
        try:
            await asyncio.Future()
        finally:
            await self.close()

    async def connect_to_voip_network(self) -> None:
        """Join the VoIP network as the proxy-side VoIP member."""
        self.voip_reader, self.voip_writer = await asyncio.open_connection(
            VOIP_FORWARDER_HOST,
            VOIP_FORWARDER_PORT,
        )
        await send_json(
            self.voip_writer,
            {
                "msg_type": "REGISTER",
                "src_uri": PROXY_VOIP_URI,
                "dst_uri": "forwarder@voip.local",
                "session_id": "register-proxy",
                "payload": "",
            },
        )
        log("PROXY", "Registered VoIP half")

    async def connect_to_tel_network(self) -> None:
        """Join the telephone network as the proxy-side gateway."""
        self.tel_reader, self.tel_writer = await asyncio.open_connection(
            TEL_SWITCH_HOST,
            TEL_SWITCH_PORT,
        )
        await send_json(
            self.tel_writer,
            {
                "opcode": "ATTACH",
                "src_number": PROXY_TEL_GATEWAY,
                "dst_number": "switch",
                "call_id": "attach-proxy",
                "payload": "",
            },
        )
        log("PROXY", "Attached telephone half")

    async def consume_voip(self) -> None:
        assert self.voip_reader is not None
        while True:
            msg = await read_json(self.voip_reader)
            if msg is None:
                raise RuntimeError("VoIP side disconnected")
            if msg.get("msg_type") == "REGISTERED":
                continue
            await self.handle_voip_message(msg)

    async def consume_tel(self) -> None:
        assert self.tel_reader is not None
        while True:
            msg = await read_json(self.tel_reader)
            if msg is None:
                raise RuntimeError("Telephone side disconnected")
            if msg.get("opcode") == "ATTACHED":
                continue
            await self.handle_tel_message(msg)

    async def handle_voip_message(self, msg: dict) -> None:
        """Dispatch one incoming VoIP message to the right handler."""
        msg_type = msg.get("msg_type")
        log("PROXY", f"VOIP IN {msg_type}: {msg}")

        if msg_type == "INVITE":
            await self.handle_voip_invite(msg)
        elif msg_type == "TEXT":
            await self.handle_voip_text(msg)
        elif msg_type in {"BYE", "ACCEPT", "RINGING"}:
            await self.handle_voip_session_signal(msg)
        elif msg_type == "ERROR":
            await self.handle_voip_error(msg)

    async def handle_tel_message(self, msg: dict) -> None:
        """Dispatch one incoming telephone message to the right handler."""
        opcode = msg.get("opcode")
        log("PROXY", f"TEL IN {opcode}: {msg}")

        if opcode == "SETUP":
            await self.handle_tel_setup(msg)
        elif opcode == "TEXT":
            await self.handle_tel_text(msg)
        elif opcode in {"ALERT", "CONNECT", "RELEASE"}:
            await self.handle_tel_session_signal(msg)
        elif opcode == "ERROR":
            await self.handle_tel_error(msg)

    def create_session(
        self,
        voip_leg_id: str,
        tel_leg_id: str,
        voip_src: str,
        voip_dst: str,
        tel_src: str,
        tel_dst: str,
        origin: str,
    ) -> CompoundSession:
        """Create the compound session that ties both network legs together."""
        compound_id = make_id("cmp")
        session = CompoundSession(
            compound_id=compound_id,
            voip_leg_id=voip_leg_id,
            tel_leg_id=tel_leg_id,
            voip_src=voip_src,
            voip_dst=voip_dst,
            tel_src=tel_src,
            tel_dst=tel_dst,
            origin=origin,
        )
        self.compound_sessions[compound_id] = session
        self.by_voip_leg[voip_leg_id] = compound_id
        self.by_tel_leg[tel_leg_id] = compound_id
        return session

    def touch_session(self, session: CompoundSession) -> None:
        session.last_activity = time.time()

    def begin_release(self, session: CompoundSession) -> bool:
        if session.releasing:
            return False
        session.releasing = True
        session.state = "RELEASING"
        self.touch_session(session)
        return True

    def tel_route_from_voip_side(self, session: CompoundSession) -> tuple[str, str]:
        if session.origin == "voip":
            return session.tel_src, session.tel_dst
        return session.tel_dst, session.tel_src

    def voip_route_from_tel_side(self, session: CompoundSession) -> tuple[str, str]:
        if session.origin == "voip":
            return session.voip_dst, session.voip_src
        return session.voip_src, session.voip_dst

    async def handle_voip_invite(self, msg: dict) -> None:
        """Translate a VoIP INVITE into a telephone SETUP."""
        dst_uri = msg["dst_uri"]
        src_uri = msg["src_uri"]
        original_voip_leg = msg["session_id"]

        if dst_uri not in self.voip_to_tel_alias:
            await self.send_voip_error(
                dst_uri=src_uri,
                session_id=original_voip_leg,
                payload=f"Proxy cannot translate destination {dst_uri}",
            )
            return

        tel_dst = self.voip_to_tel_alias[dst_uri]
        tel_src = self.voip_uri_to_tel_number.get(src_uri, "2999")
        tel_leg_id = make_id("tel")
        session = self.create_session(
            voip_leg_id=original_voip_leg,
            tel_leg_id=tel_leg_id,
            voip_src=src_uri,
            voip_dst=dst_uri,
            tel_src=tel_src,
            tel_dst=tel_dst,
            origin="voip",
        )
        session.state = "OUTGOING_FROM_VOIP"

        assert self.tel_writer is not None
        await send_json(
            self.tel_writer,
            {
                "opcode": "SETUP",
                "src_number": tel_src,
                "dst_number": tel_dst,
                "call_id": tel_leg_id,
                "payload": f"compound_id={session.compound_id}",
            },
        )
        log(
            "PROXY",
            f"Created compound session {session.compound_id} "
            f"VOIP({src_uri}->{dst_uri}) TEL({tel_src}->{tel_dst})",
        )

    async def handle_tel_setup(self, msg: dict) -> None:
        """Translate a telephone SETUP into a VoIP INVITE."""
        dst_number = msg["dst_number"]
        src_number = msg["src_number"]
        tel_leg_id = msg["call_id"]

        if dst_number not in self.tel_to_voip_alias:
            await self.send_tel_error(
                dst_number=src_number,
                call_id=tel_leg_id,
                payload=f"Proxy cannot translate destination {dst_number}",
            )
            return

        voip_dst = self.tel_to_voip_alias[dst_number]
        voip_src = f"{src_number}@pstn.local"
        voip_leg_id = make_id("voip")
        session = self.create_session(
            voip_leg_id=voip_leg_id,
            tel_leg_id=tel_leg_id,
            voip_src=voip_src,
            voip_dst=voip_dst,
            tel_src=src_number,
            tel_dst=dst_number,
            origin="tel",
        )
        session.state = "INCOMING_FROM_TEL"

        assert self.voip_writer is not None
        await send_json(
            self.voip_writer,
            {
                "msg_type": "INVITE",
                "src_uri": voip_src,
                "dst_uri": voip_dst,
                "session_id": voip_leg_id,
                "payload": f"compound_id={session.compound_id}",
            },
        )
        log(
            "PROXY",
            f"Created compound session {session.compound_id} "
            f"TEL({src_number}->{dst_number}) VOIP({voip_src}->{voip_dst})",
        )

    async def handle_voip_text(self, msg: dict) -> None:
        """Forward in-session text from VoIP to telephone."""
        compound_id = self.by_voip_leg.get(msg["session_id"])
        if compound_id is None:
            return

        session = self.compound_sessions[compound_id]
        self.touch_session(session)
        src_number, dst_number = self.tel_route_from_voip_side(session)

        assert self.tel_writer is not None
        await send_json(
            self.tel_writer,
            {
                "opcode": "TEXT",
                "src_number": src_number,
                "dst_number": dst_number,
                "call_id": session.tel_leg_id,
                "payload": msg.get("payload", ""),
            },
        )

    async def handle_tel_text(self, msg: dict) -> None:
        """Forward in-session text from telephone to VoIP."""
        compound_id = self.by_tel_leg.get(msg["call_id"])
        if compound_id is None:
            return

        session = self.compound_sessions[compound_id]
        self.touch_session(session)
        src_uri, dst_uri = self.voip_route_from_tel_side(session)

        assert self.voip_writer is not None
        await send_json(
            self.voip_writer,
            {
                "msg_type": "TEXT",
                "src_uri": src_uri,
                "dst_uri": dst_uri,
                "session_id": session.voip_leg_id,
                "payload": msg.get("payload", ""),
            },
        )

    async def handle_voip_session_signal(self, msg: dict) -> None:
        """Translate VoIP session signals like RINGING, ACCEPT, and BYE."""
        compound_id = self.by_voip_leg.get(msg["session_id"])
        if compound_id is None:
            return

        session = self.compound_sessions[compound_id]
        self.touch_session(session)
        msg_type = msg["msg_type"]
        src_number, dst_number = self.tel_route_from_voip_side(session)

        assert self.tel_writer is not None

        if msg_type == "ACCEPT":
            session.state = "CONNECTED"
            session.answered_at = time.time()
            setup_latency = session.answered_at - session.setup_start
            log("PROXY", f"{compound_id} connected, setup latency = {setup_latency:.3f}s")
            await send_json(
                self.tel_writer,
                {
                    "opcode": "CONNECT",
                    "src_number": src_number,
                    "dst_number": dst_number,
                    "call_id": session.tel_leg_id,
                    "payload": "",
                },
            )
        elif msg_type == "RINGING":
            await send_json(
                self.tel_writer,
                {
                    "opcode": "ALERT",
                    "src_number": src_number,
                    "dst_number": dst_number,
                    "call_id": session.tel_leg_id,
                    "payload": "",
                },
            )
        elif msg_type == "BYE":
            if not self.begin_release(session):
                return
            await send_json(
                self.tel_writer,
                {
                    "opcode": "RELEASE",
                    "src_number": src_number,
                    "dst_number": dst_number,
                    "call_id": session.tel_leg_id,
                    "payload": "released by voip side",
                },
            )
            self.delete_session(compound_id)

    async def handle_tel_session_signal(self, msg: dict) -> None:
        """Translate telephone session signals like ALERT, CONNECT, and RELEASE."""
        compound_id = self.by_tel_leg.get(msg["call_id"])
        if compound_id is None:
            return

        session = self.compound_sessions[compound_id]
        self.touch_session(session)
        opcode = msg["opcode"]
        src_uri, dst_uri = self.voip_route_from_tel_side(session)

        assert self.voip_writer is not None

        if opcode == "ALERT":
            await send_json(
                self.voip_writer,
                {
                    "msg_type": "RINGING",
                    "src_uri": src_uri,
                    "dst_uri": dst_uri,
                    "session_id": session.voip_leg_id,
                    "payload": "",
                },
            )
        elif opcode == "CONNECT":
            session.state = "CONNECTED"
            session.answered_at = time.time()
            setup_latency = session.answered_at - session.setup_start
            log("PROXY", f"{compound_id} connected, setup latency = {setup_latency:.3f}s")
            await send_json(
                self.voip_writer,
                {
                    "msg_type": "ACCEPT",
                    "src_uri": src_uri,
                    "dst_uri": dst_uri,
                    "session_id": session.voip_leg_id,
                    "payload": "",
                },
            )
        elif opcode == "RELEASE":
            if not self.begin_release(session):
                return
            await send_json(
                self.voip_writer,
                {
                    "msg_type": "BYE",
                    "src_uri": src_uri,
                    "dst_uri": dst_uri,
                    "session_id": session.voip_leg_id,
                    "payload": msg.get("payload", "released by tel side"),
                },
            )
            self.delete_session(compound_id)

    async def handle_voip_error(self, msg: dict) -> None:
        """Pass a VoIP-side error back to the telephone origin when needed."""
        session_id = msg.get("session_id", "")
        payload = msg.get("payload", "voip-side error")
        compound_id = self.by_voip_leg.get(session_id)
        if compound_id is None:
            log("PROXY", f"VoIP error received without session mapping: {payload}")
            return

        session = self.compound_sessions.get(compound_id)
        if session is None:
            return

        log("PROXY", f"VoIP setup failed for {compound_id}: {payload}")
        if session.origin == "tel":
            await self.send_tel_error(
                dst_number=session.tel_src,
                call_id=session.tel_leg_id,
                payload=payload,
            )
        self.delete_session(compound_id)

    async def handle_tel_error(self, msg: dict) -> None:
        """Pass a telephone-side error back to the VoIP origin when needed."""
        call_id = msg.get("call_id", "")
        payload = msg.get("payload", "telephone-side error")
        compound_id = self.by_tel_leg.get(call_id)
        if compound_id is None:
            log("PROXY", f"Telephone error received without session mapping: {payload}")
            return

        session = self.compound_sessions.get(compound_id)
        if session is None:
            return

        log("PROXY", f"Telephone setup failed for {compound_id}: {payload}")
        if session.origin == "voip":
            await self.send_voip_error(
                dst_uri=session.voip_src,
                session_id=session.voip_leg_id,
                payload=payload,
            )
        self.delete_session(compound_id)

    async def timeout_reaper(self) -> None:
        """Clean up unfinished sessions that get stuck for too long."""
        while True:
            await asyncio.sleep(3)
            now = time.time()
            expired = [
                compound_id
                for compound_id, session in self.compound_sessions.items()
                if session.state != "CONNECTED"
                and now - session.last_activity > SESSION_TIMEOUT
            ]

            for compound_id in expired:
                session = self.compound_sessions[compound_id]
                log("PROXY", f"{compound_id} timed out, cleaning both legs")
                tel_src, tel_dst = self.tel_route_from_voip_side(session)
                voip_src, voip_dst = self.voip_route_from_tel_side(session)

                if self.tel_writer is not None:
                    await send_json(
                        self.tel_writer,
                        {
                            "opcode": "RELEASE",
                            "src_number": tel_src,
                            "dst_number": tel_dst,
                            "call_id": session.tel_leg_id,
                            "payload": "timeout cleanup by proxy",
                        },
                    )
                if self.voip_writer is not None:
                    await send_json(
                        self.voip_writer,
                        {
                            "msg_type": "BYE",
                            "src_uri": voip_src,
                            "dst_uri": voip_dst,
                            "session_id": session.voip_leg_id,
                            "payload": "timeout cleanup by proxy",
                        },
                    )
                self.delete_session(compound_id)

    async def send_voip_error(self, dst_uri: str, session_id: str, payload: str) -> None:
        assert self.voip_writer is not None
        await send_json(
            self.voip_writer,
            {
                "msg_type": "ERROR",
                "src_uri": PROXY_VOIP_URI,
                "dst_uri": dst_uri,
                "session_id": session_id,
                "payload": payload,
            },
        )

    async def send_tel_error(self, dst_number: str, call_id: str, payload: str) -> None:
        assert self.tel_writer is not None
        await send_json(
            self.tel_writer,
            {
                "opcode": "ERROR",
                "src_number": PROXY_TEL_GATEWAY,
                "dst_number": dst_number,
                "call_id": call_id,
                "payload": payload,
            },
        )

    def delete_session(self, compound_id: str) -> None:
        """Remove a compound session and all of its lookup entries."""
        session = self.compound_sessions.pop(compound_id, None)
        if session is None:
            return
        self.by_voip_leg.pop(session.voip_leg_id, None)
        self.by_tel_leg.pop(session.tel_leg_id, None)
        log("PROXY", f"Deleted compound session {compound_id}")

    async def close(self) -> None:
        """Stop proxy tasks, close sockets, and clear session state."""
        tasks = [task for task in self.background_tasks if not task.done()]
        self.background_tasks = []
        for task in tasks:
            task.cancel()
        if tasks:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*tasks, return_exceptions=True),
                    timeout=0.5,
                )
            except Exception:
                pass

        for writer in [self.voip_writer, self.tel_writer]:
            if writer is not None:
                writer.close()
        for writer in [self.voip_writer, self.tel_writer]:
            if writer is not None:
                try:
                    await asyncio.wait_for(writer.wait_closed(), timeout=0.5)
                except Exception:
                    pass

        self.voip_reader = None
        self.voip_writer = None
        self.tel_reader = None
        self.tel_writer = None
        self.compound_sessions.clear()
        self.by_voip_leg.clear()
        self.by_tel_leg.clear()


if __name__ == "__main__":
    asyncio.run(InteroperationProxy().start())

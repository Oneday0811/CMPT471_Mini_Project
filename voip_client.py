import asyncio

from common import (
    VOIP_FORWARDER_HOST,
    VOIP_FORWARDER_PORT,
    ainput,
    log,
    make_id,
    read_json,
    send_json,
)


class VoIPClient:
    """Simple demo client that talks to the VoIP forwarder."""
    def __init__(self, my_uri: str) -> None:
        self.my_uri = my_uri
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.active_sessions: set[str] = set()

    def remember_session(self, sid: str | None) -> None:
        if sid and sid.startswith("voip-"):
            self.active_sessions.add(sid)

    def forget_session(self, sid: str | None) -> None:
        if sid:
            self.active_sessions.discard(sid)

    async def start(self) -> None:
        """Connect this client, register it, and start the local UI loops."""
        self.reader, self.writer = await asyncio.open_connection(
            VOIP_FORWARDER_HOST,
            VOIP_FORWARDER_PORT,
        )
        await send_json(
            self.writer,
            {
                "msg_type": "REGISTER",
                "src_uri": self.my_uri,
                "dst_uri": "forwarder@voip.local",
                "session_id": "register-client",
                "payload": "",
            },
        )
        asyncio.create_task(self.receiver_loop())
        await self.command_loop()

    async def receiver_loop(self) -> None:
        """Handle incoming VoIP messages and keep session state updated."""
        assert self.reader is not None
        assert self.writer is not None
        while True:
            msg = await read_json(self.reader)
            if msg is None:
                log("VOIP-CLI", "Disconnected from forwarder")
                return

            msg_type = msg.get("msg_type")
            sid = msg.get("session_id")

            if msg_type == "INVITE":
                self.remember_session(sid)
                log(
                    "VOIP-CLI",
                    f"Incoming INVITE from {msg['src_uri']} "
                    f"(session {sid})",
                )
                await send_json(
                    self.writer,
                    {
                        "msg_type": "RINGING",
                        "src_uri": self.my_uri,
                        "dst_uri": msg["src_uri"],
                        "session_id": sid,
                        "payload": "",
                    },
                )
                log("VOIP-CLI", f"Auto-sent RINGING for {sid}")
                log("VOIP-CLI", "Type: accept <session_id>  OR  bye <session_id>")
            elif msg_type in {"RINGING", "ACCEPT", "TEXT", "BYE", "ERROR", "REGISTERED"}:
                log("VOIP-CLI", f"RECV {msg}")
                if msg_type in {"RINGING", "ACCEPT", "TEXT"}:
                    self.remember_session(sid)
                elif msg_type in {"BYE", "ERROR"}:
                    self.forget_session(sid)

    async def command_loop(self) -> None:
        """Read user commands for invite, text, accept, and bye."""
        assert self.writer is not None
        print(f"VoIP client ready as {self.my_uri}")
        print("Commands:")
        print("  invite <dst_uri>")
        print("  text <session_id> <message>")
        print("  accept <session_id>")
        print("  bye <session_id>")
        print("  sessions")
        while True:
            raw = (await ainput("> ")).strip()
            if not raw:
                continue

            parts = raw.split()
            cmd = parts[0].lower()

            try:
                if cmd == "invite" and len(parts) == 2:
                    dst_uri = parts[1]
                    sid = make_id("voip")
                    self.remember_session(sid)
                    await send_json(
                        self.writer,
                        {
                            "msg_type": "INVITE",
                            "src_uri": self.my_uri,
                            "dst_uri": dst_uri,
                            "session_id": sid,
                            "payload": "",
                        },
                    )
                elif cmd == "text" and len(parts) >= 3:
                    sid = parts[1]
                    message = " ".join(parts[2:])
                    await send_json(
                        self.writer,
                        {
                            "msg_type": "TEXT",
                            "src_uri": self.my_uri,
                            "dst_uri": "unknown",
                            "session_id": sid,
                            "payload": message,
                        },
                    )
                elif cmd == "accept" and len(parts) == 2:
                    sid = parts[1]
                    await send_json(
                        self.writer,
                        {
                            "msg_type": "ACCEPT",
                            "src_uri": self.my_uri,
                            "dst_uri": "unknown",
                            "session_id": sid,
                            "payload": "",
                        },
                    )
                elif cmd == "bye" and len(parts) == 2:
                    sid = parts[1]
                    await send_json(
                        self.writer,
                        {
                            "msg_type": "BYE",
                            "src_uri": self.my_uri,
                            "dst_uri": "unknown",
                            "session_id": sid,
                            "payload": "",
                        },
                    )
                    self.forget_session(sid)
                elif cmd == "sessions":
                    print("Active sessions:", sorted(self.active_sessions))
                else:
                    print("Bad command")
            except Exception as exc:
                log("VOIP-CLI", f"Command failed: {exc}")


if __name__ == "__main__":
    uri = input("Enter URI (example alice@voip.local): ").strip()
    asyncio.run(VoIPClient(uri).start())

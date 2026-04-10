import asyncio

from common import (
    TEL_SWITCH_HOST,
    TEL_SWITCH_PORT,
    ainput,
    log,
    make_id,
    read_json,
    send_json,
)


class TelephoneEndpoint:
    """Simple demo endpoint that talks to the telephone switch."""
    def __init__(self, my_number: str) -> None:
        self.my_number = my_number
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.active_calls: set[str] = set()

    def remember_call(self, call_id: str | None) -> None:
        if call_id and call_id.startswith("tel-"):
            self.active_calls.add(call_id)

    def forget_call(self, call_id: str | None) -> None:
        if call_id:
            self.active_calls.discard(call_id)

    async def start(self) -> None:
        """Connect this endpoint, attach it, and start the local UI loops."""
        self.reader, self.writer = await asyncio.open_connection(
            TEL_SWITCH_HOST,
            TEL_SWITCH_PORT,
        )
        await send_json(
            self.writer,
            {
                "opcode": "ATTACH",
                "src_number": self.my_number,
                "dst_number": "switch",
                "call_id": "attach-endpoint",
                "payload": "",
            },
        )
        asyncio.create_task(self.receiver_loop())
        await self.command_loop()

    async def receiver_loop(self) -> None:
        """Handle incoming telephone messages and keep call state updated."""
        assert self.reader is not None
        assert self.writer is not None
        while True:
            msg = await read_json(self.reader)
            if msg is None:
                log("TEL-END", "Disconnected from switch")
                return

            opcode = msg.get("opcode")
            call_id = msg.get("call_id")

            if opcode == "SETUP":
                self.remember_call(call_id)
                log(
                    "TEL-END",
                    f"Incoming SETUP from {msg['src_number']} "
                    f"(call {call_id})",
                )
                await send_json(
                    self.writer,
                    {
                        "opcode": "ALERT",
                        "src_number": self.my_number,
                        "dst_number": msg["src_number"],
                        "call_id": call_id,
                        "payload": "",
                    },
                )
                log("TEL-END", f"Auto-sent ALERT for {call_id}")
                log("TEL-END", "Type: answer <call_id>  OR  hangup <call_id>")
            elif opcode in {"ALERT", "CONNECT", "TEXT", "RELEASE", "ERROR", "ATTACHED"}:
                log("TEL-END", f"RECV {msg}")
                if opcode in {"ALERT", "CONNECT", "TEXT"}:
                    self.remember_call(call_id)
                elif opcode in {"RELEASE", "ERROR"}:
                    self.forget_call(call_id)

    async def command_loop(self) -> None:
        """Read user commands for call, text, answer, and hangup."""
        assert self.writer is not None
        print(f"Telephone endpoint ready as {self.my_number}")
        print("Commands:")
        print("  call <dst_number>")
        print("  text <call_id> <message>")
        print("  answer <call_id>")
        print("  hangup <call_id>")
        print("  calls")
        while True:
            raw = (await ainput("> ")).strip()
            if not raw:
                continue

            parts = raw.split()
            cmd = parts[0].lower()

            try:
                if cmd == "call" and len(parts) == 2:
                    dst_number = parts[1]
                    call_id = make_id("tel")
                    self.remember_call(call_id)
                    await send_json(
                        self.writer,
                        {
                            "opcode": "SETUP",
                            "src_number": self.my_number,
                            "dst_number": dst_number,
                            "call_id": call_id,
                            "payload": "",
                        },
                    )
                elif cmd == "text" and len(parts) >= 3:
                    call_id = parts[1]
                    message = " ".join(parts[2:])
                    await send_json(
                        self.writer,
                        {
                            "opcode": "TEXT",
                            "src_number": self.my_number,
                            "dst_number": "unknown",
                            "call_id": call_id,
                            "payload": message,
                        },
                    )
                elif cmd == "answer" and len(parts) == 2:
                    call_id = parts[1]
                    await send_json(
                        self.writer,
                        {
                            "opcode": "CONNECT",
                            "src_number": self.my_number,
                            "dst_number": "unknown",
                            "call_id": call_id,
                            "payload": "",
                        },
                    )
                elif cmd == "hangup" and len(parts) == 2:
                    call_id = parts[1]
                    await send_json(
                        self.writer,
                        {
                            "opcode": "RELEASE",
                            "src_number": self.my_number,
                            "dst_number": "unknown",
                            "call_id": call_id,
                            "payload": "",
                        },
                    )
                    self.forget_call(call_id)
                elif cmd == "calls":
                    print("Active calls:", sorted(self.active_calls))
                else:
                    print("Bad command")
            except Exception as exc:
                log("TEL-END", f"Command failed: {exc}")


if __name__ == "__main__":
    number = input("Enter phone number (example 1001): ").strip()
    asyncio.run(TelephoneEndpoint(number).start())

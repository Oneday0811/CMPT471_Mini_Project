import asyncio
from common import (
    PROXY_TEL_GATEWAY,
    TEL_SWITCH_HOST,
    TEL_SWITCH_PORT,
    log,
    read_json,
    send_json,
)


class TelephoneSwitch:
    """Small switching node for the telephone side of the project."""
    def __init__(self) -> None:
        self.registry: dict[str, asyncio.StreamWriter] = {}
        self.writer_to_number: dict[asyncio.StreamWriter, str] = {}
        self.call_peers: dict[str, set[str]] = {}
        self.server: asyncio.base_events.Server | None = None

    async def start(self) -> None:
        """Start the switch and keep serving until shutdown."""
        self.server = await asyncio.start_server(
            self.handle_client,
            TEL_SWITCH_HOST,
            TEL_SWITCH_PORT,
        )
        addr = self.server.sockets[0].getsockname()
        log("TEL-SW", f"Listening on {addr}")
        try:
            async with self.server:
                await self.server.serve_forever()
        finally:
            await self.close()

    async def handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        """Handle one telephone-side connection from attach to disconnect."""
        peer = writer.get_extra_info("peername")
        log("TEL-SW", f"Connection from {peer}")
        try:
            while True:
                msg = await read_json(reader)
                if msg is None:
                    break

                if msg.get("opcode") == "ATTACH":
                    await self.handle_attach(msg, writer)
                else:
                    await self.route_message(msg, writer)
        except Exception as exc:
            log("TEL-SW", f"Client error: {exc}")
        finally:
            number = self.writer_to_number.pop(writer, None)
            if number and self.registry.get(number) is writer:
                del self.registry[number]
                log("TEL-SW", f"Detached {number}")
            writer.close()
            await writer.wait_closed()

    async def handle_attach(self, msg: dict, writer: asyncio.StreamWriter) -> None:
        """Save the number-to-socket mapping for call routing."""
        number = msg["src_number"]
        self.registry[number] = writer
        self.writer_to_number[writer] = number
        log("TEL-SW", f"Attached {number}")

        await send_json(
            writer,
            {
                "opcode": "ATTACHED",
                "src_number": "switch",
                "dst_number": number,
                "call_id": msg.get("call_id", "none"),
                "payload": f"attached {number}",
            },
        )

    def infer_destination(self, msg: dict) -> str | None:
        call_id = msg.get("call_id")
        src_number = msg.get("src_number")
        peers = self.call_peers.get(call_id, set())
        for peer in peers:
            if peer != src_number:
                return peer
        return None

    def remember_call_peers(self, src_number: str, dst_number: str, call_id: str) -> None:
        if call_id not in self.call_peers:
            self.call_peers[call_id] = set()
        self.call_peers[call_id].add(src_number)
        self.call_peers[call_id].add(dst_number)

    async def route_message(
        self,
        msg: dict,
        sender_writer: asyncio.StreamWriter,
    ) -> None:
        """Route a telephone message either to an endpoint or to the proxy."""
        dst_number = msg.get("dst_number", "")
        src_number = msg.get("src_number", "")
        call_id = msg.get("call_id", "")

        if not dst_number or dst_number == "unknown":
            inferred = self.infer_destination(msg)
            if inferred:
                dst_number = inferred
                msg["dst_number"] = dst_number

        if src_number and dst_number and call_id:
            self.remember_call_peers(src_number, dst_number, call_id)

        target_writer = None
        if dst_number in self.registry:
            target_writer = self.registry[dst_number]
        elif dst_number.startswith("2") and PROXY_TEL_GATEWAY in self.registry:
            target_writer = self.registry[PROXY_TEL_GATEWAY]

        if target_writer is None:
            await send_json(
                sender_writer,
                {
                    "opcode": "ERROR",
                    "src_number": "switch",
                    "dst_number": src_number or "unknown",
                    "call_id": call_id or "unknown",
                    "payload": f"unknown number: {dst_number}",
                },
            )
            log("TEL-SW", f"Route failed for {dst_number}")
            return

        await send_json(target_writer, msg)
        log(
            "TEL-SW",
            f"Routed {msg.get('opcode')} "
            f"{src_number} -> {dst_number} "
            f"(call {call_id})",
        )

    async def close(self) -> None:
        """Close sockets and clear switch state."""
        for writer in list({*self.registry.values(), *self.writer_to_number.keys()}):
            writer.close()
        for writer in list({*self.registry.values(), *self.writer_to_number.keys()}):
            try:
                await asyncio.wait_for(writer.wait_closed(), timeout=0.5)
            except Exception:
                pass

        self.registry.clear()
        self.writer_to_number.clear()
        self.call_peers.clear()

        if self.server is not None:
            self.server.close()
            try:
                await asyncio.wait_for(self.server.wait_closed(), timeout=0.5)
            except Exception:
                pass
            self.server = None


if __name__ == "__main__":
    asyncio.run(TelephoneSwitch().start())

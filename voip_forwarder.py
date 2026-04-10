import asyncio
from common import (
    PROXY_VOIP_URI,
    VOIP_FORWARDER_HOST,
    VOIP_FORWARDER_PORT,
    log,
    read_json,
    send_json,
)


class VoIPForwarder:
    """Small forwarding node for the VoIP side of the project."""
    def __init__(self) -> None:
        self.registry: dict[str, asyncio.StreamWriter] = {}
        self.writer_to_uri: dict[asyncio.StreamWriter, str] = {}
        self.session_peers: dict[str, set[str]] = {}
        self.server: asyncio.base_events.Server | None = None

    async def start(self) -> None:
        """Start the forwarder and keep serving until shutdown."""
        self.server = await asyncio.start_server(
            self.handle_client,
            VOIP_FORWARDER_HOST,
            VOIP_FORWARDER_PORT,
        )
        addr = self.server.sockets[0].getsockname()
        log("VOIP-FWD", f"Listening on {addr}")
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
        """Handle one VoIP connection from register to disconnect."""
        peer = writer.get_extra_info("peername")
        log("VOIP-FWD", f"Connection from {peer}")
        try:
            while True:
                msg = await read_json(reader)
                if msg is None:
                    break

                if msg.get("msg_type") == "REGISTER":
                    await self.handle_register(msg, writer)
                else:
                    await self.route_message(msg, writer)
        except Exception as exc:
            log("VOIP-FWD", f"Client error: {exc}")
        finally:
            uri = self.writer_to_uri.pop(writer, None)
            if uri and self.registry.get(uri) is writer:
                del self.registry[uri]
                log("VOIP-FWD", f"Unregistered {uri}")
            writer.close()
            await writer.wait_closed()

    async def handle_register(
        self,
        msg: dict,
        writer: asyncio.StreamWriter,
    ) -> None:
        """Save the URI-to-socket mapping for later routing."""
        uri = msg["src_uri"]
        self.registry[uri] = writer
        self.writer_to_uri[writer] = uri
        log("VOIP-FWD", f"Registered {uri}")

        await send_json(
            writer,
            {
                "msg_type": "REGISTERED",
                "src_uri": "forwarder@voip.local",
                "dst_uri": uri,
                "session_id": msg.get("session_id", "none"),
                "payload": f"registered {uri}",
            },
        )

    def infer_destination(self, msg: dict) -> str | None:
        session_id = msg.get("session_id")
        src_uri = msg.get("src_uri")
        peers = self.session_peers.get(session_id, set())
        for peer in peers:
            if peer != src_uri:
                return peer
        return None

    def remember_session_peers(self, src_uri: str, dst_uri: str, session_id: str) -> None:
        if session_id not in self.session_peers:
            self.session_peers[session_id] = set()
        self.session_peers[session_id].add(src_uri)
        self.session_peers[session_id].add(dst_uri)

    async def route_message(
        self,
        msg: dict,
        sender_writer: asyncio.StreamWriter,
    ) -> None:
        """Route a VoIP message either to a user or to the proxy."""
        dst_uri = msg.get("dst_uri", "")
        src_uri = msg.get("src_uri", "")
        session_id = msg.get("session_id", "")

        if not dst_uri or dst_uri == "unknown":
            inferred = self.infer_destination(msg)
            if inferred:
                dst_uri = inferred
                msg["dst_uri"] = dst_uri

        if src_uri and dst_uri and session_id:
            self.remember_session_peers(src_uri, dst_uri, session_id)

        target_writer = None
        if dst_uri in self.registry:
            target_writer = self.registry[dst_uri]
        elif dst_uri.endswith("@pstn.local") and PROXY_VOIP_URI in self.registry:
            target_writer = self.registry[PROXY_VOIP_URI]

        if target_writer is None:
            await send_json(
                sender_writer,
                {
                    "msg_type": "ERROR",
                    "src_uri": "forwarder@voip.local",
                    "dst_uri": src_uri or "unknown",
                    "session_id": session_id or "unknown",
                    "payload": f"unknown destination: {dst_uri}",
                },
            )
            log("VOIP-FWD", f"Route failed for {dst_uri}")
            return

        await send_json(target_writer, msg)
        log(
            "VOIP-FWD",
            f"Routed {msg.get('msg_type')} "
            f"{src_uri} -> {dst_uri} "
            f"(session {session_id})",
        )

    async def close(self) -> None:
        """Close sockets and clear forwarding state."""
        for writer in list({*self.registry.values(), *self.writer_to_uri.keys()}):
            writer.close()
        for writer in list({*self.registry.values(), *self.writer_to_uri.keys()}):
            try:
                await asyncio.wait_for(writer.wait_closed(), timeout=0.5)
            except Exception:
                pass

        self.registry.clear()
        self.writer_to_uri.clear()
        self.session_peers.clear()

        if self.server is not None:
            self.server.close()
            try:
                await asyncio.wait_for(self.server.wait_closed(), timeout=0.5)
            except Exception:
                pass
            self.server = None


if __name__ == "__main__":
    asyncio.run(VoIPForwarder().start())

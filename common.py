import asyncio
import json
import time
import uuid
from typing import Any, Dict, Optional

VOIP_FORWARDER_HOST = "127.0.0.1"
VOIP_FORWARDER_PORT = 9001

TEL_SWITCH_HOST = "127.0.0.1"
TEL_SWITCH_PORT = 9002

PROXY_VOIP_URI = "proxy@voip.local"
PROXY_TEL_GATEWAY = "7000"

SESSION_TIMEOUT = 6

def make_id(prefix: str) -> str:
    """Make a short ID that is easy to track in the logs."""
    return f"{prefix}-{uuid.uuid4().hex[:8]}"

async def send_json(writer: asyncio.StreamWriter, message: Dict[str, Any]) -> None:
    """Send one JSON message over an asyncio stream."""
    data = json.dumps(message, ensure_ascii=False) + "\n"
    writer.write(data.encode("utf-8"))
    await writer.drain()

async def read_json(reader: asyncio.StreamReader) -> Optional[Dict[str, Any]]:
    """Read one JSON message from an asyncio stream."""
    line = await reader.readline()
    if not line:
        return None
    return json.loads(line.decode("utf-8").strip())

def log(component: str, text: str) -> None:
    """Print a simple timestamped log line for the demo."""
    now = time.strftime("%H:%M:%S")
    print(f"[{now}] [{component}] {text}")

async def ainput(prompt: str = "") -> str:
    """Read input without blocking the rest of the event loop."""
    return await asyncio.to_thread(input, prompt)
import asyncio
import time
from dataclasses import dataclass

from common import (
    PROXY_TEL_GATEWAY,
    PROXY_VOIP_URI,
    SESSION_TIMEOUT,
    TEL_SWITCH_HOST,
    TEL_SWITCH_PORT,
    VOIP_FORWARDER_HOST,
    VOIP_FORWARDER_PORT,
    read_json,
    send_json,
)
from interop_proxy import InteroperationProxy
from overlay_service import (
    TEL_TO_VOIP_ALIAS,
    VOIP_TO_TEL_ALIAS,
    VOIP_URI_TO_TEL_NUMBER,
)
from tel_switch import TelephoneSwitch
from voip_forwarder import VoIPForwarder


class SuiteFailure(RuntimeError):
    pass


PERFORMANCE_ROUNDS = 3


async def wait_until(predicate, timeout: float = 5.0, interval: float = 0.05) -> None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if predicate():
            return
        await asyncio.sleep(interval)
    raise SuiteFailure("Timed out while waiting for condition")


async def wait_for_server_start(task: asyncio.Task | None, predicate, name: str, timeout: float = 5.0) -> None:
    if task is None:
        raise SuiteFailure(f"{name} task was not created")

    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if predicate():
            return
        if task.done():
            exc = task.exception()
            if exc is None:
                raise SuiteFailure(f"{name} task stopped before becoming ready")
            raise SuiteFailure(f"{name} failed to start: {exc}")
        await asyncio.sleep(0.05)

    raise SuiteFailure(f"Timed out while starting {name}")


class TestVoIPClient:
    def __init__(self, uri: str) -> None:
        self.uri = uri
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.receiver_task: asyncio.Task | None = None
        self.inbox: asyncio.Queue[dict] = asyncio.Queue()
        self.backlog: list[dict] = []

    async def start(self) -> None:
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
                "session_id": f"register-{self.uri}",
                "payload": "",
            },
        )
        self.receiver_task = asyncio.create_task(self.receiver_loop())
        await self.wait_for(lambda msg: msg.get("msg_type") == "REGISTERED")

    async def receiver_loop(self) -> None:
        assert self.reader is not None
        assert self.writer is not None

        while True:
            msg = await read_json(self.reader)
            if msg is None:
                return

            if msg.get("msg_type") == "INVITE":
                await send_json(
                    self.writer,
                    {
                        "msg_type": "RINGING",
                        "src_uri": self.uri,
                        "dst_uri": msg["src_uri"],
                        "session_id": msg["session_id"],
                        "payload": "",
                    },
                )

            await self.inbox.put(msg)

    async def wait_for(self, predicate, timeout: float = 5.0) -> dict:
        deadline = time.perf_counter() + timeout
        while True:
            for idx, msg in enumerate(self.backlog):
                if predicate(msg):
                    return self.backlog.pop(idx)

            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                raise SuiteFailure(f"Timed out waiting for VoIP message on {self.uri}")

            msg = await asyncio.wait_for(self.inbox.get(), remaining)
            if predicate(msg):
                return msg
            self.backlog.append(msg)

    async def invite(self, dst_uri: str) -> str:
        assert self.writer is not None
        session_id = f"voip-test-{int(time.time() * 1000)}"
        await send_json(
            self.writer,
            {
                "msg_type": "INVITE",
                "src_uri": self.uri,
                "dst_uri": dst_uri,
                "session_id": session_id,
                "payload": "",
            },
        )
        return session_id

    async def text(self, session_id: str, payload: str) -> None:
        assert self.writer is not None
        await send_json(
            self.writer,
            {
                "msg_type": "TEXT",
                "src_uri": self.uri,
                "dst_uri": "unknown",
                "session_id": session_id,
                "payload": payload,
            },
        )

    async def accept(self, session_id: str, dst_uri: str = "unknown") -> None:
        assert self.writer is not None
        await send_json(
            self.writer,
            {
                "msg_type": "ACCEPT",
                "src_uri": self.uri,
                "dst_uri": dst_uri,
                "session_id": session_id,
                "payload": "",
            },
        )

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

    async def close(self) -> None:
        if self.receiver_task is not None:
            self.receiver_task.cancel()
            try:
                await asyncio.wait_for(
                    asyncio.gather(self.receiver_task, return_exceptions=True),
                    timeout=0.5,
                )
            except Exception:
                pass
        if self.writer is not None:
            self.writer.close()
            try:
                await asyncio.wait_for(self.writer.wait_closed(), timeout=0.5)
            except Exception:
                pass


class TestTelEndpoint:
    def __init__(self, number: str) -> None:
        self.number = number
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.receiver_task: asyncio.Task | None = None
        self.inbox: asyncio.Queue[dict] = asyncio.Queue()
        self.backlog: list[dict] = []

    async def start(self) -> None:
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
        self.receiver_task = asyncio.create_task(self.receiver_loop())
        await self.wait_for(lambda msg: msg.get("opcode") == "ATTACHED")

    async def receiver_loop(self) -> None:
        assert self.reader is not None
        assert self.writer is not None

        while True:
            msg = await read_json(self.reader)
            if msg is None:
                return

            if msg.get("opcode") == "SETUP":
                await send_json(
                    self.writer,
                    {
                        "opcode": "ALERT",
                        "src_number": self.number,
                        "dst_number": msg["src_number"],
                        "call_id": msg["call_id"],
                        "payload": "",
                    },
                )

            await self.inbox.put(msg)

    async def wait_for(self, predicate, timeout: float = 5.0) -> dict:
        deadline = time.perf_counter() + timeout
        while True:
            for idx, msg in enumerate(self.backlog):
                if predicate(msg):
                    return self.backlog.pop(idx)

            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                raise SuiteFailure(f"Timed out waiting for telephone message on {self.number}")

            msg = await asyncio.wait_for(self.inbox.get(), remaining)
            if predicate(msg):
                return msg
            self.backlog.append(msg)

    async def call(self, dst_number: str) -> str:
        assert self.writer is not None
        call_id = f"tel-test-{int(time.time() * 1000)}"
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
        return call_id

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

    async def text(self, call_id: str, payload: str) -> None:
        assert self.writer is not None
        await send_json(
            self.writer,
            {
                "opcode": "TEXT",
                "src_number": self.number,
                "dst_number": "unknown",
                "call_id": call_id,
                "payload": payload,
            },
        )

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

    async def close(self) -> None:
        if self.receiver_task is not None:
            self.receiver_task.cancel()
            try:
                await asyncio.wait_for(
                    asyncio.gather(self.receiver_task, return_exceptions=True),
                    timeout=0.5,
                )
            except Exception:
                pass
        if self.writer is not None:
            self.writer.close()
            try:
                await asyncio.wait_for(self.writer.wait_closed(), timeout=0.5)
            except Exception:
                pass


@dataclass
class FlowMetrics:
    setup_latency_ms: float
    text_voip_to_tel_ms: float
    text_tel_to_voip_ms: float


@dataclass
class PerformanceSummary:
    attempts: int
    successes: int
    avg_setup_ms: float
    min_setup_ms: float
    max_setup_ms: float
    avg_voip_to_tel_text_ms: float
    min_voip_to_tel_text_ms: float
    max_voip_to_tel_text_ms: float
    avg_tel_to_voip_text_ms: float
    min_tel_to_voip_text_ms: float
    max_tel_to_voip_text_ms: float

    @property
    def success_rate(self) -> float:
        if self.attempts == 0:
            return 0.0
        return self.successes / self.attempts


class NetworkRuntime:
    def __init__(self) -> None:
        self.forwarder = VoIPForwarder()
        self.switch = TelephoneSwitch()
        self.proxy: InteroperationProxy | None = None
        self.forwarder_task: asyncio.Task | None = None
        self.switch_task: asyncio.Task | None = None
        self.proxy_task: asyncio.Task | None = None

    async def start(self) -> None:
        await self.start_forwarder()
        await self.start_switch()
        await asyncio.sleep(0.3)
        await self.start_proxy()

    async def start_forwarder(self) -> None:
        if self.forwarder_task is not None:
            return
        self.forwarder = VoIPForwarder()
        self.forwarder_task = asyncio.create_task(self.forwarder.start())
        await wait_for_server_start(
            self.forwarder_task,
            lambda: self.forwarder.server is not None,
            "VoIP forwarder",
        )

    async def stop_forwarder(self) -> None:
        if self.forwarder_task is None:
            return
        self.forwarder_task.cancel()
        try:
            await asyncio.wait_for(
                asyncio.gather(self.forwarder_task, return_exceptions=True),
                timeout=1.0,
            )
        except Exception:
            pass
        self.forwarder_task = None

    async def start_switch(self) -> None:
        if self.switch_task is not None:
            return
        self.switch = TelephoneSwitch()
        self.switch_task = asyncio.create_task(self.switch.start())
        await wait_for_server_start(
            self.switch_task,
            lambda: self.switch.server is not None,
            "Telephone switch",
        )

    async def stop_switch(self) -> None:
        if self.switch_task is None:
            return
        self.switch_task.cancel()
        try:
            await asyncio.wait_for(
                asyncio.gather(self.switch_task, return_exceptions=True),
                timeout=1.0,
            )
        except Exception:
            pass
        self.switch_task = None

    async def start_proxy(self) -> None:
        self.proxy = InteroperationProxy(
            voip_to_tel_alias=VOIP_TO_TEL_ALIAS,
            tel_to_voip_alias=TEL_TO_VOIP_ALIAS,
            voip_uri_to_tel_number=VOIP_URI_TO_TEL_NUMBER,
        )
        self.proxy_task = asyncio.create_task(self.proxy.start())
        deadline = time.perf_counter() + 5.0
        while time.perf_counter() < deadline:
            if PROXY_VOIP_URI in self.forwarder.registry and PROXY_TEL_GATEWAY in self.switch.registry:
                return
            if self.proxy_task.done():
                exc = self.proxy_task.exception()
                if exc is None:
                    raise SuiteFailure("Proxy task stopped before registering both halves")
                raise SuiteFailure(f"Proxy failed to start: {exc}")
            await asyncio.sleep(0.05)
        raise SuiteFailure("Timed out while waiting for proxy registration on both networks")

    async def stop_proxy(self) -> None:
        if self.proxy_task is None:
            return

        self.proxy_task.cancel()
        try:
            await asyncio.wait_for(
                asyncio.gather(self.proxy_task, return_exceptions=True),
                timeout=1.0,
            )
        except Exception:
            pass
        self.proxy_task = None
        self.proxy = None
        await wait_until(
            lambda: PROXY_VOIP_URI not in self.forwarder.registry
            and PROXY_TEL_GATEWAY not in self.switch.registry,
            timeout=5.0,
        )

    async def close(self) -> None:
        await self.stop_proxy()
        await self.stop_forwarder()
        await self.stop_switch()


async def run_voip_to_tel_flow(
    runtime: NetworkRuntime,
    voip_client: TestVoIPClient,
    tel_endpoint: TestTelEndpoint,
    dst_uri: str,
) -> FlowMetrics:
    session_start = time.perf_counter()
    session_id = await voip_client.invite(dst_uri)

    setup_msg = await tel_endpoint.wait_for(
        lambda msg: msg.get("opcode") == "SETUP" and msg.get("call_id", "").startswith("tel-"),
        timeout=5.0,
    )
    await voip_client.wait_for(
        lambda msg: msg.get("msg_type") == "RINGING" and msg.get("session_id") == session_id,
        timeout=5.0,
    )

    await wait_until(lambda: runtime.proxy is not None and len(runtime.proxy.compound_sessions) == 1)
    compound_id, compound_session = next(iter(runtime.proxy.compound_sessions.items()))
    if compound_session.state != "OUTGOING_FROM_VOIP":
        raise SuiteFailure(f"Unexpected pre-answer state: {compound_session.state}")

    call_id = setup_msg["call_id"]
    await tel_endpoint.answer(call_id)
    await voip_client.wait_for(
        lambda msg: msg.get("msg_type") == "ACCEPT" and msg.get("session_id") == session_id,
        timeout=5.0,
    )
    setup_latency_ms = (time.perf_counter() - session_start) * 1000

    connected_session = runtime.proxy.compound_sessions.get(compound_id)
    if connected_session is None or connected_session.state != "CONNECTED":
        raise SuiteFailure("Compound session did not reach CONNECTED state")

    text_start = time.perf_counter()
    await voip_client.text(session_id, "reachability-voip-to-tel")
    await tel_endpoint.wait_for(
        lambda msg: msg.get("opcode") == "TEXT" and msg.get("payload") == "reachability-voip-to-tel",
        timeout=5.0,
    )
    text_voip_to_tel_ms = (time.perf_counter() - text_start) * 1000

    text_start = time.perf_counter()
    await tel_endpoint.text(call_id, "reachability-tel-to-voip")
    await voip_client.wait_for(
        lambda msg: msg.get("msg_type") == "TEXT" and msg.get("payload") == "reachability-tel-to-voip",
        timeout=5.0,
    )
    text_tel_to_voip_ms = (time.perf_counter() - text_start) * 1000

    await voip_client.bye(session_id)
    await tel_endpoint.wait_for(
        lambda msg: msg.get("opcode") == "RELEASE" and msg.get("call_id") == call_id,
        timeout=5.0,
    )
    await wait_until(lambda: runtime.proxy is not None and len(runtime.proxy.compound_sessions) == 0)

    return FlowMetrics(
        setup_latency_ms=setup_latency_ms,
        text_voip_to_tel_ms=text_voip_to_tel_ms,
        text_tel_to_voip_ms=text_tel_to_voip_ms,
    )


async def run_tel_to_voip_flow(
    runtime: NetworkRuntime,
    tel_endpoint: TestTelEndpoint,
    voip_client: TestVoIPClient,
    dst_number: str,
) -> FlowMetrics:
    session_start = time.perf_counter()
    call_id = await tel_endpoint.call(dst_number)

    invite_msg = await voip_client.wait_for(
        lambda msg: msg.get("msg_type") == "INVITE" and msg.get("session_id", "").startswith("voip-"),
        timeout=5.0,
    )
    session_id = invite_msg["session_id"]
    await tel_endpoint.wait_for(
        lambda msg: msg.get("opcode") == "ALERT" and msg.get("call_id") == call_id,
        timeout=5.0,
    )

    await wait_until(lambda: runtime.proxy is not None and len(runtime.proxy.compound_sessions) == 1)
    compound_id, compound_session = next(iter(runtime.proxy.compound_sessions.items()))
    if compound_session.state != "INCOMING_FROM_TEL":
        raise SuiteFailure(f"Unexpected pre-answer state: {compound_session.state}")

    await voip_client.accept(session_id, invite_msg["src_uri"])
    await tel_endpoint.wait_for(
        lambda msg: msg.get("opcode") == "CONNECT" and msg.get("call_id") == call_id,
        timeout=5.0,
    )
    setup_latency_ms = (time.perf_counter() - session_start) * 1000

    connected_session = runtime.proxy.compound_sessions.get(compound_id)
    if connected_session is None or connected_session.state != "CONNECTED":
        raise SuiteFailure("Compound session did not reach CONNECTED state")

    text_start = time.perf_counter()
    await voip_client.text(session_id, "reachability-bob-to-tel")
    await tel_endpoint.wait_for(
        lambda msg: msg.get("opcode") == "TEXT" and msg.get("payload") == "reachability-bob-to-tel",
        timeout=5.0,
    )
    text_voip_to_tel_ms = (time.perf_counter() - text_start) * 1000

    text_start = time.perf_counter()
    await tel_endpoint.text(call_id, "reachability-tel-to-bob")
    await voip_client.wait_for(
        lambda msg: msg.get("msg_type") == "TEXT" and msg.get("payload") == "reachability-tel-to-bob",
        timeout=5.0,
    )
    text_tel_to_voip_ms = (time.perf_counter() - text_start) * 1000

    await tel_endpoint.hangup(call_id)
    await voip_client.wait_for(
        lambda msg: msg.get("msg_type") == "BYE" and msg.get("session_id") == session_id,
        timeout=5.0,
    )
    await wait_until(lambda: runtime.proxy is not None and len(runtime.proxy.compound_sessions) == 0)

    return FlowMetrics(
        setup_latency_ms=setup_latency_ms,
        text_voip_to_tel_ms=text_voip_to_tel_ms,
        text_tel_to_voip_ms=text_tel_to_voip_ms,
    )


async def run_proxy_recovery_flow(
    runtime: NetworkRuntime,
    voip_client: TestVoIPClient,
    tel_endpoint: TestTelEndpoint,
) -> None:
    session_id = await voip_client.invite("1001@pstn.local")
    setup_msg = await tel_endpoint.wait_for(
        lambda msg: msg.get("opcode") == "SETUP" and msg.get("call_id", "").startswith("tel-"),
        timeout=5.0,
    )
    await voip_client.wait_for(
        lambda msg: msg.get("msg_type") == "RINGING" and msg.get("session_id") == session_id,
        timeout=5.0,
    )
    await tel_endpoint.answer(setup_msg["call_id"])
    await voip_client.wait_for(
        lambda msg: msg.get("msg_type") == "ACCEPT" and msg.get("session_id") == session_id,
        timeout=5.0,
    )

    await runtime.stop_proxy()

    await voip_client.text(session_id, "message-during-proxy-failure")
    await voip_client.wait_for(
        lambda msg: msg.get("msg_type") == "ERROR"
        and msg.get("session_id") == session_id
        and "unknown destination" in msg.get("payload", ""),
        timeout=5.0,
    )

    await runtime.start_proxy()
    recovery_metrics = await run_voip_to_tel_flow(runtime, voip_client, tel_endpoint, "1001@pstn.local")
    if recovery_metrics.setup_latency_ms <= 0:
        raise SuiteFailure("Recovery flow did not produce a valid setup latency")


async def restart_tel_endpoint(endpoint: TestTelEndpoint) -> TestTelEndpoint:
    number = endpoint.number
    await endpoint.close()
    replacement = TestTelEndpoint(number)
    await replacement.start()
    return replacement


async def run_link_failure_recovery_flow(
    runtime: NetworkRuntime,
    voip_client: TestVoIPClient,
    tel_endpoint: TestTelEndpoint,
) -> TestTelEndpoint:
    session_id = await voip_client.invite("1001@pstn.local")
    await tel_endpoint.wait_for(
        lambda msg: msg.get("opcode") == "SETUP" and msg.get("call_id", "").startswith("tel-"),
        timeout=5.0,
    )
    await voip_client.wait_for(
        lambda msg: msg.get("msg_type") == "RINGING" and msg.get("session_id") == session_id,
        timeout=5.0,
    )

    tel_endpoint = await restart_tel_endpoint(tel_endpoint)

    await voip_client.wait_for(
        lambda msg: msg.get("msg_type") == "BYE"
        and msg.get("session_id") == session_id
        and "timeout cleanup" in msg.get("payload", ""),
        timeout=SESSION_TIMEOUT + 4,
    )
    await wait_until(lambda: runtime.proxy is not None and len(runtime.proxy.compound_sessions) == 0)

    recovery_metrics = await run_voip_to_tel_flow(runtime, voip_client, tel_endpoint, "1001@pstn.local")
    if recovery_metrics.setup_latency_ms <= 0:
        raise SuiteFailure("Link failure recovery flow did not produce a valid setup latency")
    return tel_endpoint


def mean(values: list[float]) -> float:
    return sum(values) / len(values) if values else 0.0


def summarize_performance(samples: list[FlowMetrics], attempts: int, successes: int) -> PerformanceSummary:
    if not samples:
        raise SuiteFailure("No performance samples were collected")

    setup_values = [sample.setup_latency_ms for sample in samples]
    voip_to_tel_values = [sample.text_voip_to_tel_ms for sample in samples]
    tel_to_voip_values = [sample.text_tel_to_voip_ms for sample in samples]

    return PerformanceSummary(
        attempts=attempts,
        successes=successes,
        avg_setup_ms=mean(setup_values),
        min_setup_ms=min(setup_values),
        max_setup_ms=max(setup_values),
        avg_voip_to_tel_text_ms=mean(voip_to_tel_values),
        min_voip_to_tel_text_ms=min(voip_to_tel_values),
        max_voip_to_tel_text_ms=max(voip_to_tel_values),
        avg_tel_to_voip_text_ms=mean(tel_to_voip_values),
        min_tel_to_voip_text_ms=min(tel_to_voip_values),
        max_tel_to_voip_text_ms=max(tel_to_voip_values),
    )


async def main() -> int:
    runtime = NetworkRuntime()
    alice = TestVoIPClient("alice@voip.local")
    bob = TestVoIPClient("bob@voip.local")
    tel1001 = TestTelEndpoint("1001")
    tel1002 = TestTelEndpoint("1002")

    reachability_ok = False
    session_management_ok = False
    performance_ok = False
    recovery_ok = False
    performance_samples: list[FlowMetrics] = []
    attempted_flows = 0
    successful_flows = 0
    performance_summary: PerformanceSummary | None = None

    try:
        await runtime.start()
        await alice.start()
        await bob.start()
        await tel1001.start()
        await tel1002.start()

        for _ in range(PERFORMANCE_ROUNDS):
            attempted_flows += 1
            flow_one = await run_voip_to_tel_flow(runtime, alice, tel1001, "1001@pstn.local")
            successful_flows += 1
            performance_samples.append(flow_one)

            attempted_flows += 1
            flow_two = await run_tel_to_voip_flow(runtime, tel1002, bob, "2002")
            successful_flows += 1
            performance_samples.append(flow_two)

        reachability_ok = successful_flows >= 2
        session_management_ok = successful_flows == attempted_flows

        performance_summary = summarize_performance(
            performance_samples,
            attempts=attempted_flows,
            successes=successful_flows,
        )
        performance_ok = (
            performance_summary.success_rate == 1.0
            and performance_summary.avg_setup_ms > 0
            and performance_summary.avg_voip_to_tel_text_ms > 0
            and performance_summary.avg_tel_to_voip_text_ms > 0
        )

        await run_proxy_recovery_flow(runtime, alice, tel1001)
        tel1001 = await run_link_failure_recovery_flow(runtime, alice, tel1001)
        recovery_ok = True

        print("Reachability: PASS")
        print("Session management: PASS")
        print("Performance: PASS")
        print(
            f"  Successful flows: {performance_summary.successes}/{performance_summary.attempts} "
            f"({performance_summary.success_rate * 100:.1f}%)"
        )
        print(
            f"  Setup latency (avg/min/max): {performance_summary.avg_setup_ms:.2f} / "
            f"{performance_summary.min_setup_ms:.2f} / {performance_summary.max_setup_ms:.2f} ms"
        )
        print(
            f"  VoIP -> telephone text latency (avg/min/max): "
            f"{performance_summary.avg_voip_to_tel_text_ms:.2f} / "
            f"{performance_summary.min_voip_to_tel_text_ms:.2f} / "
            f"{performance_summary.max_voip_to_tel_text_ms:.2f} ms"
        )
        print(
            f"  Telephone -> VoIP text latency (avg/min/max): "
            f"{performance_summary.avg_tel_to_voip_text_ms:.2f} / "
            f"{performance_summary.min_tel_to_voip_text_ms:.2f} / "
            f"{performance_summary.max_tel_to_voip_text_ms:.2f} ms"
        )
        print("Recovery after proxy/link failure: PASS")
        print("  Verified proxy outage handling and recovery after a telephone-side link/member failure.")
        return 0
    except Exception as exc:
        print(f"Reachability: {'PASS' if reachability_ok else 'FAIL'}")
        print(f"Session management: {'PASS' if session_management_ok else 'FAIL'}")
        print(f"Performance: {'PASS' if performance_ok else 'FAIL'}")
        print(f"Recovery after proxy/link failure: {'PASS' if recovery_ok else 'FAIL'}")
        print(f"Suite failure: {exc}")
        return 1
    finally:
        await alice.close()
        await bob.close()
        await tel1001.close()
        await tel1002.close()
        await runtime.close()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))

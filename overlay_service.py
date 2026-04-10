from dataclasses import dataclass


OVERLAY_NAME = "Cross-Network Calling and Messaging Overlay"
OVERLAY_SERVICE = (
    "Cross-network call setup, in-session text messaging, and synchronized teardown"
)


@dataclass(frozen=True)
class OverlayMember:
    overlay_id: str
    network: str
    address: str
    role: str
    reachable_from_overlay: str


VOIP_USERS = {
    "alice": "alice@voip.local",
    "bob": "bob@voip.local",
    "carol": "carol@voip.local",
}

TEL_USERS = ["1001", "1002", "1003"]

VOIP_TO_TEL_ALIAS = {f"{number}@pstn.local": number for number in TEL_USERS}
VOIP_URI_TO_TEL_NUMBER = {
    "alice@voip.local": "2001",
    "bob@voip.local": "2002",
    "carol@voip.local": "2003",
}
TEL_TO_VOIP_ALIAS = {number: uri for uri, number in VOIP_URI_TO_TEL_NUMBER.items()}

OVERLAY_MEMBERS = (
    OverlayMember(
        overlay_id="alice",
        network="VoIP signaling network",
        address=VOIP_USERS["alice"],
        role="Overlay caller and callee",
        reachable_from_overlay="Dial 2001 from the telephone side",
    ),
    OverlayMember(
        overlay_id="bob",
        network="VoIP signaling network",
        address=VOIP_USERS["bob"],
        role="Overlay caller and callee",
        reachable_from_overlay="Dial 2002 from the telephone side",
    ),
    OverlayMember(
        overlay_id="carol",
        network="VoIP signaling network",
        address=VOIP_USERS["carol"],
        role="Overlay caller and callee",
        reachable_from_overlay="Dial 2003 from the telephone side",
    ),
    OverlayMember(
        overlay_id="desk-1001",
        network="Telephone switching network",
        address="1001",
        role="Overlay caller and callee",
        reachable_from_overlay="Invite 1001@pstn.local from the VoIP side",
    ),
    OverlayMember(
        overlay_id="desk-1002",
        network="Telephone switching network",
        address="1002",
        role="Overlay caller and callee",
        reachable_from_overlay="Invite 1002@pstn.local from the VoIP side",
    ),
    OverlayMember(
        overlay_id="desk-1003",
        network="Telephone switching network",
        address="1003",
        role="Overlay caller and callee",
        reachable_from_overlay="Invite 1003@pstn.local from the VoIP side",
    ),
)


def overlay_summary_lines() -> list[str]:
    """Build the short overlay summary shown in the console."""
    lines = [
        f"Overlay: {OVERLAY_NAME}",
        f"Service: {OVERLAY_SERVICE}",
        "The overlay spans a VoIP signaling network and a telephone switching network.",
        "The interoperation proxy joins one VoIP leg and one telephone leg into a compound session.",
        "Members:",
    ]
    for member in OVERLAY_MEMBERS:
        lines.append(
            f"  {member.overlay_id}: {member.network} / {member.address} / {member.role}"
        )
    return lines


def overlay_route_lines() -> list[str]:
    """Show the cross network routes supported by this overlay."""
    return [
        "Overlay access routes:",
        "  VoIP to telephone: invite <1001@pstn.local|1002@pstn.local|1003@pstn.local>",
        "  Telephone to VoIP: call <2001|2002|2003>",
        "  In-session service: text, accept/answer, bye/hangup",
        "  Compound session anchor: the interoperation proxy",
    ]

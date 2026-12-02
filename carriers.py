"""Carrier registry, ISO 6346 container validation, and SSL auto-detection."""

import re
from typing import Dict, List, Optional, Tuple

# Supported Steamship Lines (SSLs) with BIC owner prefixes, SCAC codes, and B/L prefixes.
CARRIERS: List[Dict] = [
    {
        "code": "MAEU",
        "name": "Maersk",
        "short": "Maersk",
        "color": "#42B0D5",
        "prefixes": ["MAEU", "MSKU", "MRKU", "MRSU", "SUDU", "PONU", "MSWU", "MCBU", "SEAU", "HASU", "MCPU", "MWCU", "MGLU"],
        "bl_prefixes": ["MAEU", "MAEI"],
        "website": "https://www.maersk.com/tracking",
    },
    {
        "code": "MSCU",
        "name": "MSC (Mediterranean Shipping Company)",
        "short": "MSC",
        "color": "#C89D28",
        "prefixes": ["MSCU", "MEDU", "MSDU", "MSMU", "MSRU"],
        "bl_prefixes": ["MEDU", "MSCU"],
        "website": "https://www.msc.com/en/track-a-shipment",
    },
    {
        "code": "CMDU",
        "name": "CMA CGM",
        "short": "CMA CGM",
        "color": "#002B5C",
        "prefixes": ["CMAU", "CGMU", "ECMU", "APHU", "CNCU", "ANLU", "APLU", "APZU", "NOLU", "CMCU", "OPDU"],
        "bl_prefixes": ["CMA", "CMDU", "GEN", "NAM", "SHZ", "APLU"],
        "website": "https://www.cma-cgm.com/ebusiness/tracking",
    },
    {
        "code": "OOLU",
        "name": "OOCL (Orient Overseas Container Line)",
        "short": "OOCL",
        "color": "#E31937",
        "prefixes": ["OOLU", "OOCU"],
        "bl_prefixes": ["OOLU"],
        "website": "https://www.oocl.com/eng/ourservices/eservices/cargotracking",
    },
    {
        "code": "COSU",
        "name": "COSCO Shipping",
        "short": "COSCO",
        "color": "#004B93",
        "prefixes": ["COSU", "CSLU", "CBHU", "CCLU", "CSNU", "CSQU"],
        "bl_prefixes": ["COSU", "CSLU"],
        "website": "https://elines.coscoshipping.com/ebusiness/cargoTracking",
    },
    {
        "code": "ONEY",
        "name": "ONE (Ocean Network Express)",
        "short": "ONE Line",
        "color": "#E6007E",
        "prefixes": ["ONEU", "KKFU", "MOLU", "NYKU", "KLTU", "MOAU", "NYAU"],
        "bl_prefixes": ["ONEY"],
        "website": "https://ecomm.one-line.com/one-ecom/manage-shipment/cargo-tracking",
    },
    {
        "code": "WHLC",
        "name": "Wan Hai Lines",
        "short": "Wan Hai",
        "color": "#0055A5",
        "prefixes": ["WHLU", "WHSU"],
        "bl_prefixes": ["WHLC"],
        "website": "https://www.wanhai.com/views/cargo_track_v2/CargoTrack.xhtml",
    },
    {
        "code": "ACLU",
        "name": "ACL (Atlantic Container Line / Grimaldi)",
        "short": "ACL",
        "color": "#003366",
        "prefixes": ["ACLU", "GCNU", "GRIU"],
        "bl_prefixes": ["ACLU", "GCNU"],
        "website": "https://www.aclcargo.com/trackCargo.php",
    },
    {
        "code": "EGLV",
        "name": "Evergreen Line",
        "short": "Evergreen",
        "color": "#007A33",
        "prefixes": ["EGLV", "EISU", "EMCU", "EITU", "EGHU", "EGSU", "EVRU"],
        "bl_prefixes": ["EGLV"],
        "website": "https://ct.shipmentlink.com/servlet/TDB1_CargoTracking.do",
    },
    {
        "code": "HLCU",
        "name": "Hapag-Lloyd",
        "short": "Hapag-Lloyd",
        "color": "#FF6600",
        "prefixes": ["HLXU", "HLCU", "HLBU", "UACU", "HAMU", "CSVU", "HLTU", "FANU"],
        "bl_prefixes": ["HLCU"],
        "website": "https://www.hapag-lloyd.com/en/online-business/track/track-by-booking-solution.html",
    },
    {
        "code": "ZIMU",
        "name": "ZIM Integrated Shipping",
        "short": "ZIM",
        "color": "#0B3B70",
        "prefixes": ["ZIMU", "ZCSU"],
        "bl_prefixes": ["ZIMU"],
        "website": "https://www.zim.com/tools/track-a-shipment",
    },
    {
        "code": "HDMU",
        "name": "HMM (Hyundai Merchant Marine)",
        "short": "HMM",
        "color": "#002C5F",
        "prefixes": ["HMMU", "HDMU"],
        "bl_prefixes": ["HDMU", "HMMU"],
        "website": "https://www.hmm21.com/cms/business/ebiz/trackTrace/trackTrace/index.jsp",
    },
    {
        "code": "SELU",
        "name": "SeaLead / Seth Shipping",
        "short": "SeaLead / Seth",
        "color": "#0E7490",
        "prefixes": ["SELU", "SLSU", "SETH"],
        "bl_prefixes": ["SELU", "SETH"],
        "website": "https://www.sea-lead.com/track-trace",
    },
    {
        "code": "YMLU",
        "name": "Yang Ming Marine Transport",
        "short": "Yang Ming",
        "color": "#D32F2F",
        "prefixes": ["YMLU", "YMMU", "YMJA"],
        "bl_prefixes": ["YMLU", "YMJA"],
        "website": "https://www.yangming.com/e-service/Track_Trace/track_trace_cargo_tracking.aspx",
    },
    {
        "code": "PCIU",
        "name": "PIL (Pacific International Lines)",
        "short": "PIL",
        "color": "#B91C1C",
        "prefixes": ["PCIU", "PILU"],
        "bl_prefixes": ["PCIU"],
        "website": "https://www.pilship.com/en--/120.html",
    },
    {
        "code": "SITC",
        "name": "SITC Container Lines",
        "short": "SITC",
        "color": "#1D4ED8",
        "prefixes": ["SITU", "SITC"],
        "bl_prefixes": ["SITC"],
        "website": "https://www.sitcline.com/",
    },
    {
        "code": "MATS",
        "name": "Matson Navigation",
        "short": "Matson",
        "color": "#0F4C81",
        "prefixes": ["MATU"],
        "bl_prefixes": ["MATS"],
        "website": "https://www.matson.com/shipment-tracking.html",
    },
]

# Common container leasing company BIC prefixes (shared across multiple SSLs; live API resolves active SSL).
LEASED_PREFIXES = {
    "TCNU": "Triton (Leased)",
    "TRIU": "Triton (Leased)",
    "TRLU": "Triton (Leased)",
    "TCLU": "Triton (Leased)",
    "TLLU": "Triton / TAL (Leased)",
    "TTNU": "Triton (Leased)",
    "CAIU": "CAI International (Leased)",
    "CXDU": "CAI International (Leased)",
    "GESU": "SeaCo (Leased)",
    "SEGU": "SeaCo (Leased)",
    "TEXU": "Textainer (Leased)",
    "TEMU": "Textainer (Leased)",
    "TGHU": "Textainer (Leased)",
    "MAGU": "Textainer / Magellan (Leased)",
    "BMOU": "Beacon Intermodal (Leased)",
    "BEAU": "Beacon Intermodal (Leased)",
    "FSCU": "Florens (Leased)",
    "FCIU": "Florens (Leased)",
    "FFAU": "Florens (Leased)",
    "DFSU": "Dong Fang (Leased)",
    "DRYU": "Dong Fang (Leased)",
    "CRSU": "Cronos (Leased)",
    "CRXU": "Cronos (Leased)",
    "GATU": "GATX / Touax (Leased)",
    "GLDU": "Gold Container (Leased)",
    "UETU": "United Container (Leased)",
    "RFCU": "Reefer Container (Leased)",
    "XINU": "Xines / Leased",
}

PREFIX_TO_CARRIER: Dict[str, Dict] = {}
BL_PREFIX_TO_CARRIER: Dict[str, Dict] = {}
CODE_TO_CARRIER: Dict[str, Dict] = {}

for _carrier in CARRIERS:
    CODE_TO_CARRIER[_carrier["code"]] = _carrier
    for _pref in _carrier["prefixes"]:
        PREFIX_TO_CARRIER[_pref] = _carrier
    for _bl in _carrier["bl_prefixes"]:
        BL_PREFIX_TO_CARRIER[_bl] = _carrier

CONTAINER_RE = re.compile(r"^[A-Z]{4}\d{7}$")
ISO_CHAR_VALUES = {
    "A": 10, "B": 12, "C": 13, "D": 14, "E": 15, "F": 16, "G": 17, "H": 18,
    "I": 19, "J": 20, "K": 21, "L": 23, "M": 24, "N": 25, "O": 26, "P": 27,
    "Q": 28, "R": 29, "S": 30, "T": 31, "U": 32, "V": 34, "W": 35, "X": 36,
    "Y": 37, "Z": 38,
}


def validate_iso6346(container_no: str) -> bool:
    """Validate ISO 6346 check digit for a standard 11-char container number."""
    code = container_no.strip().upper()
    if not CONTAINER_RE.match(code):
        return False
    total = 0
    for idx, ch in enumerate(code[:10]):
        val = ISO_CHAR_VALUES[ch] if ch.isalpha() else int(ch)
        total += val * (2 ** idx)
    expected = (total % 11) % 10
    return expected == int(code[10])


def detect_tracking_item(raw_value: str, carrier_override: Optional[str] = None) -> Dict:
    """Classify input (Container # vs B/L #) and auto-detect the shipping line."""
    cleaned = re.sub(r"[^A-Za-z0-9]", "", raw_value or "").upper()
    if not cleaned:
        return {
            "raw": raw_value,
            "normalized": "",
            "type": "unknown",
            "valid_iso": False,
            "carrier_code": None,
            "carrier_name": "Unknown",
            "carrier_short": "Unknown",
            "carrier_color": "#64748B",
            "is_leased": False,
            "note": "Empty tracking number",
        }

    is_container = bool(CONTAINER_RE.match(cleaned))
    valid_iso = validate_iso6346(cleaned) if is_container else False
    tracking_type = "container" if is_container else "bill_of_lading"

    carrier: Optional[Dict] = None
    is_leased = False
    note = ""

    if carrier_override and carrier_override.upper() in CODE_TO_CARRIER:
        carrier = CODE_TO_CARRIER[carrier_override.upper()]
        note = "Carrier selected manually"
    elif is_container:
        prefix = cleaned[:4]
        if prefix in PREFIX_TO_CARRIER:
            carrier = PREFIX_TO_CARRIER[prefix]
            note = f"Auto-detected from BIC prefix {prefix}"
        elif prefix in LEASED_PREFIXES:
            is_leased = True
            note = f"{LEASED_PREFIXES[prefix]} — live API resolves active SSL"
    else:
        for bl_prefix, matched_carrier in BL_PREFIX_TO_CARRIER.items():
            if cleaned.startswith(bl_prefix):
                carrier = matched_carrier
                note = f"Auto-detected from B/L prefix {bl_prefix}"
                break
        if not carrier:
            note = "Bill of Lading / Booking number — resolved via live tracking API"

    return {
        "raw": raw_value,
        "normalized": cleaned,
        "type": tracking_type,
        "valid_iso": valid_iso,
        "carrier_code": carrier["code"] if carrier else None,
        "carrier_name": carrier["name"] if carrier else (f"Leased ({cleaned[:4]}) — Live API Needed" if is_leased else "Live API Resolves SSL"),
        "carrier_short": carrier["short"] if carrier else (f"Leased ({cleaned[:4]})" if is_leased else "Auto via API"),
        "carrier_color": carrier["color"] if carrier else "#64748B",
        "is_leased": is_leased,
        "note": note,
    }


def parse_batch_inputs(raw_text: str, max_items: int = 10) -> Tuple[List[str], bool]:
    """Split user input by newlines, commas, semicolons, or whitespace up to max_items."""
    tokens = [t.strip() for t in re.split(r"[\s,;]+", raw_text or "") if t.strip()]
    seen = set()
    unique: List[str] = []
    for tok in tokens:
        norm = re.sub(r"[^A-Za-z0-9]", "", tok).upper()
        if norm and norm not in seen:
            seen.add(norm)
            unique.append(norm)
    truncated = len(unique) > max_items
    return unique[:max_items], truncated

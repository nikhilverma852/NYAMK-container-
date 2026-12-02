"""Tracking providers (Terminal49, JSONCargo, SeaRates, and Sandbox Demo), TTL cache, and parallel batch engine."""

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
import urllib.error
import urllib.parse
import urllib.request

from carriers import CARRIERS, CODE_TO_CARRIER, detect_tracking_item

BASE_DIR = Path(__file__).resolve().parent
PLACEHOLDER_KEYS = {
    "",
    "your_terminal49_api_key_here",
    "your_api_key",
    "your_real_api_key_here",
    "t49_live_xxxxxxxxxxxxxxxxx",
}


def load_env_file(env_path: Optional[str] = None, override: bool = False) -> None:
    """Load KEY=VALUE pairs from .env if present."""
    target = Path(env_path) if env_path else (BASE_DIR / ".env")
    if not target.exists():
        return
    try:
        with open(target, "r", encoding="utf-8") as fh:
            for raw_line in fh:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                key = key.strip()
                value = value.strip().strip('"').strip("'")
                if key and (override or key not in os.environ):
                    os.environ[key] = value
    except OSError:
        pass


def _sanitize_text(text: str, secret: Optional[str] = None) -> str:
    """Ensure API keys or Authorization tokens are never exposed in logs or client errors."""
    cleaned = str(text or "")
    if secret:
        cleaned = cleaned.replace(secret, "[REDACTED]")
    env_key = os.environ.get("TERMINAL49_API_KEY", "").strip()
    if env_key:
        cleaned = cleaned.replace(env_key, "[REDACTED]")
    return cleaned


class TTLCache:
    """Thread-safe in-memory cache with time-to-live for fast repeated tracking lookups."""

    def __init__(self, ttl_seconds: int = 300, max_entries: int = 1000) -> None:
        self.ttl_seconds = ttl_seconds
        self.max_entries = max_entries
        self._store: Dict[str, tuple] = {}
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0

    def get(self, key: str) -> Optional[Dict[str, Any]]:
        now = time.time()
        with self._lock:
            entry = self._store.get(key)
            if not entry:
                self.misses += 1
                return None
            expires_at, value = entry
            if now > expires_at:
                del self._store[key]
                self.misses += 1
                return None
            self.hits += 1
            cached = dict(value)
            cached["cached"] = True
            return cached

    def set(self, key: str, value: Dict[str, Any]) -> None:
        now = time.time()
        with self._lock:
            if len(self._store) >= self.max_entries:
                # Evict oldest entry
                oldest_key = min(self._store, key=lambda k: self._store[k][0])
                del self._store[oldest_key]
            self._store[key] = (now + self.ttl_seconds, value)

    def stats(self) -> Dict[str, int]:
        with self._lock:
            return {
                "entries": len(self._store),
                "hits": self.hits,
                "misses": self.misses,
                "ttl_seconds": self.ttl_seconds,
            }


def _http_json(url: str, method: str = "GET", headers: Optional[Dict[str, str]] = None, payload: Optional[Dict] = None, timeout: int = 12) -> Dict[str, Any]:
    """Perform an HTTP JSON request using Python stdlib."""
    req_headers = {"Accept": "application/json", "User-Agent": "NYAMK-Tracker/1.0"}
    if headers:
        req_headers.update(headers)
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        req_headers.setdefault("Content-Type", "application/json")

    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = resp.read().decode("utf-8")
        return json.loads(body) if body else {}


def _format_size_label(length: Any, height: Any = None, raw_type: str = "") -> Optional[str]:
    """Normalize container length/height/type into readable labels like 40'H (High Cube) or 20'GP."""
    cleaned_type = str(raw_type or "").strip()
    upper = cleaned_type.upper()

    # Check if raw_type already encodes an ISO size/type like 40HC, 45G1, 22G1, 40'HC
    if any(code in upper for code in ("40", "20", "45", "45G", "42G", "22G", "25G")):
        if ("40" in upper or "45G" in upper) and ("HC" in upper or "HQ" in upper or "HIGH" in upper or "45G" in upper):
            return "40'H (High Cube)"
        if "40" in upper or "42G" in upper:
            return "40'GP (Standard)"
        if ("20" in upper or "25G" in upper) and ("HC" in upper or "HIGH" in upper or "25G" in upper):
            return "20'H (High Cube)"
        if "20" in upper or "22G" in upper:
            return "20'GP (20' Standard)"
        if "45" in upper:
            return "45'HC (High Cube)"

    if not length and not cleaned_type:
        return None

    len_str = str(length) if length else ""
    h_str = str(height or "").lower()
    is_hc = any(k in h_str for k in ("high", "hc", "hq", "9'6", "96"))
    kind_suffix = f" ({cleaned_type.replace('_', ' ').title()})" if cleaned_type else ""

    if len_str:
        if is_hc:
            return f"{len_str}'H (High Cube){kind_suffix}"
        return f"{len_str}'GP{kind_suffix}"

    return cleaned_type.replace("_", " ").title()


def _kg_to_lbs(kg: Optional[float]) -> Optional[int]:
    if kg is None:
        return None
    return round(kg * 2.20462)


def _lbs_to_kg(lbs: Optional[float]) -> Optional[int]:
    if lbs is None:
        return None
    return round(lbs / 2.20462)


class Terminal49Error(Exception):
    """Structured error from Terminal49 API v2 without leaking credentials."""

    def __init__(self, code: str, message: str, status_code: Optional[int] = None, raw_errors: Optional[List[Dict[str, Any]]] = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.raw_errors = raw_errors or []


T49_EVENT_LABELS = {
    "container.transport.empty_out": "Empty Gate Out (Export)",
    "container.transport.full_in": "Gate In (Full Export)",
    "container.transport.vessel_loaded": "Loaded on Vessel",
    "container.transport.vessel_departed": "Vessel Departed",
    "container.transport.vessel_arrived": "Vessel Arrived at Port",
    "container.transport.vessel_discharged": "Discharged from Vessel",
    "container.transport.full_out": "Gate Out (Full Import)",
    "container.transport.empty_in": "Empty Return at Depot",
    "container.transport.rail_loaded": "Loaded on Rail",
    "container.transport.rail_unloaded": "Unloaded from Rail",
    "container.transport.available": "Available for Pickup",
}


class Terminal49Provider:
    """Live provider using Terminal49 API v2 (containers, shipments, holds, LFD, and transport events)."""

    name = "terminal49"
    label = "Terminal49 Live API"

    def __init__(self, api_key: str) -> None:
        self.api_key = api_key.strip()
        self.base_url = "https://api.terminal49.com/v2"

    def _headers(self, content_type: str = "application/vnd.api+json") -> Dict[str, str]:
        return {
            "Authorization": f"Token {self.api_key}",
            "Content-Type": content_type,
            "Accept": "application/vnd.api+json",
            "User-Agent": "NYAMK-Tracker/1.0",
        }

    def _request(
        self,
        path_or_url: str,
        method: str = "GET",
        payload: Optional[Dict[str, Any]] = None,
        content_type: str = "application/vnd.api+json",
        timeout: int = 15,
    ) -> Dict[str, Any]:
        url = path_or_url if path_or_url.startswith("http") else f"{self.base_url}{path_or_url}"
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(
            url,
            data=data,
            headers=self._headers(content_type=content_type),
            method=method,
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = resp.read().decode("utf-8")
                return json.loads(body) if body else {}
        except urllib.error.HTTPError as exc:
            raw_body = exc.read().decode("utf-8", errors="ignore")
            parsed_errors: List[Dict[str, Any]] = []
            detail = ""
            try:
                err_json = json.loads(raw_body) if raw_body else {}
                parsed_errors = err_json.get("errors") or []
                if parsed_errors:
                    first = parsed_errors[0]
                    detail = first.get("detail") or first.get("title") or ""
                elif err_json.get("message"):
                    detail = str(err_json["message"])
            except Exception:
                detail = raw_body[:250]

            detail = _sanitize_text(detail, self.api_key)
            if exc.code == 401:
                raise Terminal49Error("invalid_api_key", "Invalid Terminal49 API key (HTTP 401).", 401, parsed_errors)
            if exc.code == 403:
                raise Terminal49Error("unauthorized", "Unauthorized Terminal49 API access (HTTP 403).", 403, parsed_errors)
            if exc.code == 404:
                raise Terminal49Error("not_found", detail or "Container or shipment not found in Terminal49 (HTTP 404).", 404, parsed_errors)
            if exc.code == 429:
                raise Terminal49Error("rate_limited", "Terminal49 API rate limit exceeded. Please wait and retry (HTTP 429).", 429, parsed_errors)
            if exc.code == 422:
                err_codes = {str(e.get("code", "")).lower() for e in parsed_errors}
                combined = f"{detail} {' '.join(err_codes)}".lower()
                if "duplicate" in combined or "already exists" in combined:
                    raise Terminal49Error("duplicate", detail or "Duplicate tracking request", 422, parsed_errors)
                if "scac" in combined:
                    raise Terminal49Error("missing_scac", detail or "Missing or unsupported carrier SCAC.", 422, parsed_errors)
                raise Terminal49Error("unprocessable", detail or "Invalid tracking request parameters (HTTP 422).", 422, parsed_errors)
            raise Terminal49Error("api_error", f"Terminal49 API error HTTP {exc.code}: {detail or exc.reason}", exc.code, parsed_errors)
        except urllib.error.URLError as exc:
            reason = _sanitize_text(str(exc.reason), self.api_key)
            raise Terminal49Error("network_error", f"Network error connecting to Terminal49: {reason}")
        except TimeoutError:
            raise Terminal49Error("network_error", "Connection to Terminal49 timed out.")
        except Exception as exc:
            raise Terminal49Error("api_error", _sanitize_text(f"Unexpected Terminal49 error: {exc}", self.api_key))

    def test_connection(self) -> Dict[str, Any]:
        """Safe read-only connection check that creates zero tracking requests."""
        self._request("/tracking_requests?page[size]=1", method="GET")
        return {
            "ok": True,
            "api_state": "Live API Connected",
            "provider": self.name,
            "provider_label": self.label,
            "message": "Terminal49 API key authenticated successfully.",
        }

    def infer_scac(self, tracking_number: str) -> Optional[str]:
        """Best-effort carrier SCAC auto-detection via Terminal49 infer_number endpoint."""
        try:
            resp = self._request(
                "/tracking_requests/infer_number",
                method="POST",
                payload={"number": tracking_number},
                content_type="application/json",
            )
            data = resp.get("data") or resp
            attrs = data.get("attributes") if isinstance(data, dict) else {}
            if isinstance(attrs, dict) and attrs.get("scac"):
                return str(attrs["scac"]).upper()
            if isinstance(data, dict) and data.get("scac"):
                return str(data["scac"]).upper()
            if isinstance(data, dict) and data.get("carrier_scac"):
                return str(data["carrier_scac"]).upper()
        except Terminal49Error as exc:
            if exc.code in ("invalid_api_key", "unauthorized", "rate_limited", "network_error"):
                raise
        return None

    def _index_included(self, included: List[Dict[str, Any]]) -> Dict[Tuple[str, str], Dict[str, Any]]:
        index: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for res in included or []:
            rtype = res.get("type")
            rid = res.get("id")
            if rtype and rid:
                index[(rtype, rid)] = res
        return index

    def _fetch_transport_events(self, container_id: str) -> List[Dict[str, Any]]:
        if not container_id:
            return []
        try:
            resp = self._request(f"/containers/{urllib.parse.quote(container_id)}/transport_events?include=location,terminal")
        except Terminal49Error as exc:
            if exc.code in ("invalid_api_key", "unauthorized", "rate_limited"):
                raise
            return []

        inc = self._index_included(resp.get("included") or [])
        events: List[Dict[str, Any]] = []
        for ev in resp.get("data") or []:
            attrs = ev.get("attributes") or {}
            rels = ev.get("relationships") or {}
            loc_ref = (rels.get("location") or {}).get("data") or {}
            term_ref = (rels.get("terminal") or {}).get("data") or {}
            loc_attrs = (inc.get((loc_ref.get("type"), loc_ref.get("id"))) or {}).get("attributes") or {}
            term_attrs = (inc.get((term_ref.get("type"), term_ref.get("id"))) or {}).get("attributes") or {}

            event_code = str(attrs.get("event") or "")
            loc_parts = [p for p in [loc_attrs.get("name"), term_attrs.get("name") or term_attrs.get("nickname")] if p]
            events.append({
                "code": event_code,
                "event": T49_EVENT_LABELS.get(event_code, event_code.replace("container.transport.", "").replace("_", " ").title() or "Milestone"),
                "location": " — ".join(loc_parts) if loc_parts else (attrs.get("location_locode") or ""),
                "timestamp": attrs.get("timestamp") or attrs.get("created_at"),
                "status": "estimated" if attrs.get("estimated") else "completed",
            })
        events.sort(key=lambda e: e.get("timestamp") or "")
        return events

    def _build_from_container(
        self,
        container_obj: Dict[str, Any],
        included_index: Dict[Tuple[str, str], Dict[str, Any]],
        detection: Dict[str, Any],
    ) -> Dict[str, Any]:
        attrs = container_obj.get("attributes") or {}
        rels = container_obj.get("relationships") or {}
        ship_ref = (rels.get("shipment") or {}).get("data") or {}
        term_ref = (rels.get("pod_terminal") or {}).get("data") or {}

        shipment = included_index.get((ship_ref.get("type") or "shipment", ship_ref.get("id"))) or {}
        ship_attrs = shipment.get("attributes") or {}
        pod_term = included_index.get((term_ref.get("type") or "terminal", term_ref.get("id"))) or {}
        term_attrs = pod_term.get("attributes") or {}

        container_id = container_obj.get("id") or ""
        milestones = self._fetch_transport_events(container_id)

        holds_raw = attrs.get("holds_at_pod_terminal") or []
        holds = [
            {
                "type": h.get("name") or h.get("type") or "Terminal Hold",
                "status": h.get("status") or "active",
                "description": h.get("description") or "",
                "placed_at": h.get("created_at"),
                "released_at": h.get("released_at"),
            }
            for h in holds_raw
        ]
        active_holds = [
            h
            for h in holds
            if not h.get("released_at")
            and str(h.get("status", "")).lower() not in ("released", "cleared", "resolved", "none")
        ]
        released_dates = sorted([h["released_at"] for h in holds if h.get("released_at")])

        raw_lbs = attrs.get("weight_in_lbs")
        raw_kg = attrs.get("weight_in_kg")
        weight_lbs = round(raw_lbs) if (isinstance(raw_lbs, (int, float)) and raw_lbs > 0) else (_kg_to_lbs(raw_kg) if (isinstance(raw_kg, (int, float)) and raw_kg > 0) else None)
        weight_kg = round(raw_kg) if (isinstance(raw_kg, (int, float)) and raw_kg > 0) else (_lbs_to_kg(weight_lbs) if weight_lbs else None)

        scac = ship_attrs.get("shipping_line_scac") or attrs.get("shipping_line_scac") or detection.get("carrier_code") or "AUTO"
        known_carrier = CODE_TO_CARRIER.get(str(scac).upper())
        carrier_name = ship_attrs.get("shipping_line_name") or (known_carrier["name"] if known_carrier else detection["carrier_name"])
        carrier_short = ship_attrs.get("shipping_line_short_name") or (known_carrier["short"] if known_carrier else detection["carrier_short"])
        carrier_color = known_carrier["color"] if known_carrier else detection["carrier_color"]

        pol_name = ship_attrs.get("port_of_lading_name") or attrs.get("port_of_lading_name") or "Origin Port"
        pol_locode = ship_attrs.get("port_of_lading_locode") or attrs.get("port_of_lading_locode") or ""
        pod_name = (
            ship_attrs.get("port_of_discharge_name")
            or ship_attrs.get("destination_name")
            or attrs.get("port_of_discharge_name")
            or "Destination Port"
        )
        pod_locode = (
            ship_attrs.get("port_of_discharge_locode")
            or ship_attrs.get("destination_locode")
            or attrs.get("port_of_discharge_locode")
            or ""
        )
        pod_terminal_name = term_attrs.get("name") or term_attrs.get("nickname") or attrs.get("pod_terminal_name") or ""

        gate_in_ev = next((m for m in milestones if m["code"] == "container.transport.full_in"), None)
        gate_out_ev = next((m for m in milestones if m["code"] == "container.transport.full_out"), None)
        empty_ev = next((m for m in milestones if m["code"] == "container.transport.empty_in"), None)

        gate_in_ts = (gate_in_ev and gate_in_ev["timestamp"]) or attrs.get("pol_full_in_at")
        gate_out_ts = attrs.get("pod_full_out_at") or (gate_out_ev and gate_out_ev["timestamp"])
        empty_ts = attrs.get("empty_terminated_at") or (empty_ev and empty_ev["timestamp"])

        available_for_pickup = bool(attrs.get("available_for_pickup"))
        if empty_ts:
            status = "Empty Container Returned"
            status_badge = "returned"
        elif gate_out_ts:
            status = "Gated Out Full"
            status_badge = "completed"
        elif active_holds:
            status = "Hold at Arrival Terminal"
            status_badge = "hold"
        elif available_for_pickup:
            status = "Available for Pickup"
            status_badge = "available"
        elif attrs.get("pod_discharged_at"):
            status = "Discharged at Port"
            status_badge = "transit"
        else:
            status = "In Transit"
            status_badge = "transit"

        return {
            "query": detection["normalized"],
            "container_number": attrs.get("number") or detection["normalized"],
            "bill_of_lading": ship_attrs.get("bill_of_lading_number") or attrs.get("bill_of_lading_number"),
            "tracking_type": detection["type"],
            "valid_iso": detection["valid_iso"],
            "carrier_code": scac,
            "carrier_name": carrier_name,
            "carrier_short": carrier_short,
            "carrier_color": carrier_color,
            "status": status,
            "status_badge": status_badge,
            "api_state": "Tracking Successful",
            "is_live": True,
            "data_source": self.label,
            "hold_status": f"{len(active_holds)} Active Hold(s)" if active_holds else ("Cleared / No Hold" if (available_for_pickup or holds) else "No Active Holds Reported"),
            "has_hold": bool(active_holds),
            "holds": holds,
            "release_at": released_dates[-1] if released_dates else (attrs.get("available_for_pickup_at") or attrs.get("pod_released_at")),
            "lfd": attrs.get("pickup_lfd") or attrs.get("pod_lfd"),
            "eta": ship_attrs.get("pod_ata_at") or ship_attrs.get("pod_eta_at") or attrs.get("pod_ata_at") or attrs.get("pod_eta_at"),
            "gate_in": {
                "timestamp": gate_in_ts,
                "location": (gate_in_ev and gate_in_ev["location"]) or pol_name,
                "status": "Completed" if gate_in_ts else "Pending",
            },
            "gate_out": {
                "timestamp": gate_out_ts,
                "location": (gate_out_ev and gate_out_ev["location"]) or pod_terminal_name or pod_name,
                "status": "Completed" if gate_out_ts else ("Blocked (On Hold)" if active_holds else ("Ready for Pickup" if available_for_pickup else "Pending")),
            },
            "empty_return": {
                "timestamp": empty_ts,
                "location": (empty_ev and empty_ev["location"]) or pod_terminal_name or pod_name,
                "status": "Completed" if empty_ts else "Pending",
            },
            "weight_kg": weight_kg,
            "weight_lbs": weight_lbs,
            "container_size": _format_size_label(attrs.get("equipment_length"), attrs.get("equipment_height"), str(attrs.get("equipment_type") or "")),
            "origin_port": {
                "name": pol_name,
                "locode": pol_locode,
                "country": "",
                "terminal": ship_attrs.get("pol_terminal_name") or "",
            },
            "arrival_port": {
                "name": pod_name,
                "locode": pod_locode,
                "country": "",
                "terminal": pod_terminal_name,
            },
            "vessel_name": ship_attrs.get("pod_vessel_name") or attrs.get("pod_vessel_name"),
            "voyage_number": ship_attrs.get("pod_voyage_number") or attrs.get("pod_voyage_number"),
            "milestones": milestones,
            "last_updated": attrs.get("updated_at") or ship_attrs.get("updated_at") or datetime.now(timezone.utc).isoformat(),
        }

    def _find_existing(self, query_val: str, req_type: str, detection: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if req_type == "bill_of_lading":
            resp = self._request(f"/shipments?filter[bill_of_lading_number]={urllib.parse.quote(query_val)}&include=containers,pod_terminal")
            shipments = resp.get("data") or []
            if not shipments:
                return None
            shipment = shipments[0]
            inc = self._index_included(resp.get("included") or [])
            inc[("shipment", shipment.get("id"))] = shipment
            cont_refs = ((shipment.get("relationships") or {}).get("containers") or {}).get("data") or []
            if cont_refs:
                first_ref = cont_refs[0]
                cont_obj = inc.get((first_ref.get("type") or "container", first_ref.get("id")))
                if cont_obj:
                    return self._build_from_container(cont_obj, inc, detection)

            ship_attrs = shipment.get("attributes") or {}
            scac = ship_attrs.get("shipping_line_scac") or detection.get("carrier_code") or "AUTO"
            known_carrier = CODE_TO_CARRIER.get(str(scac).upper())
            return {
                "query": query_val,
                "container_number": None,
                "bill_of_lading": ship_attrs.get("bill_of_lading_number") or query_val,
                "tracking_type": detection["type"],
                "valid_iso": detection["valid_iso"],
                "carrier_code": scac,
                "carrier_name": ship_attrs.get("shipping_line_name") or (known_carrier["name"] if known_carrier else detection["carrier_name"]),
                "carrier_short": ship_attrs.get("shipping_line_short_name") or (known_carrier["short"] if known_carrier else detection["carrier_short"]),
                "carrier_color": known_carrier["color"] if known_carrier else detection["carrier_color"],
                "status": "Shipment Created — Awaiting Container Details",
                "status_badge": "pending",
                "api_state": "Tracking Request Pending",
                "is_live": True,
                "data_source": self.label,
                "note": "Shipment found in Terminal49; container equipment details are still syncing.",
                "hold_status": "Data Not Yet Available",
                "has_hold": False,
                "holds": [],
                "release_at": None,
                "lfd": None,
                "eta": ship_attrs.get("pod_eta_at") or ship_attrs.get("pod_ata_at"),
                "gate_in": {"timestamp": None, "location": ship_attrs.get("port_of_lading_name"), "status": "Pending"},
                "gate_out": {"timestamp": None, "location": ship_attrs.get("port_of_discharge_name"), "status": "Pending"},
                "empty_return": {"timestamp": None, "location": ship_attrs.get("port_of_discharge_name"), "status": "Pending"},
                "weight_kg": None,
                "weight_lbs": None,
                "container_size": None,
                "origin_port": {"name": ship_attrs.get("port_of_lading_name") or "Origin Port", "locode": ship_attrs.get("port_of_lading_locode") or "", "country": "", "terminal": ""},
                "arrival_port": {"name": ship_attrs.get("port_of_discharge_name") or "Destination Port", "locode": ship_attrs.get("port_of_discharge_locode") or "", "country": "", "terminal": ""},
                "vessel_name": ship_attrs.get("pod_vessel_name"),
                "voyage_number": ship_attrs.get("pod_voyage_number"),
                "milestones": [],
                "last_updated": ship_attrs.get("updated_at") or datetime.now(timezone.utc).isoformat(),
            }

        resp = self._request(f"/containers?filter[number]={urllib.parse.quote(query_val)}&include=shipment,pod_terminal")
        containers = resp.get("data") or []
        if not containers:
            return None
        inc = self._index_included(resp.get("included") or [])
        return self._build_from_container(containers[0], inc, detection)

    def _pending_response(self, detection: Dict[str, Any], tr_id: Optional[str], note: str, scac: Optional[str] = None) -> Dict[str, Any]:
        known_carrier = CODE_TO_CARRIER.get(str(scac or "").upper()) if scac else None
        return {
            "query": detection["normalized"],
            "container_number": detection["normalized"] if detection["type"] == "container" else None,
            "bill_of_lading": detection["normalized"] if detection["type"] == "bill_of_lading" else None,
            "tracking_type": detection["type"],
            "valid_iso": detection["valid_iso"],
            "carrier_code": scac or detection.get("carrier_code") or "AUTO",
            "carrier_name": known_carrier["name"] if known_carrier else detection["carrier_name"],
            "carrier_short": known_carrier["short"] if known_carrier else detection["carrier_short"],
            "carrier_color": known_carrier["color"] if known_carrier else detection["carrier_color"],
            "status": "Tracking Request Pending",
            "status_badge": "pending",
            "api_state": "Tracking Request Pending",
            "is_live": True,
            "data_source": self.label,
            "note": note,
            "tracking_request_id": tr_id,
            "hold_status": "Data Not Yet Available",
            "has_hold": False,
            "holds": [],
            "release_at": None,
            "lfd": None,
            "eta": None,
            "gate_in": {"timestamp": None, "location": "", "status": "Pending"},
            "gate_out": {"timestamp": None, "location": "", "status": "Pending"},
            "empty_return": {"timestamp": None, "location": "", "status": "Pending"},
            "weight_kg": None,
            "weight_lbs": None,
            "container_size": None,
            "origin_port": None,
            "arrival_port": None,
            "vessel_name": None,
            "voyage_number": None,
            "milestones": [],
            "last_updated": datetime.now(timezone.utc).isoformat(),
        }

    def _check_existing_tracking_request(self, query_val: str, detection: Dict[str, Any], expected_scac: Optional[str] = None) -> Optional[Dict[str, Any]]:
        try:
            resp = self._request(f"/tracking_requests?filter[request_number]={urllib.parse.quote(query_val)}")
        except Terminal49Error as exc:
            if exc.code in ("invalid_api_key", "unauthorized", "rate_limited"):
                raise
            return None

        requests = resp.get("data") or []
        if not requests:
            return None
        tr = requests[0]
        attrs = tr.get("attributes") or {}
        tr_status = str(attrs.get("status") or "pending").lower()
        scac = attrs.get("scac")
        if tr_status == "failed":
            # Allow retry if a previous attempt lacked SCAC and we now have one
            if expected_scac and str(scac or "").upper() != expected_scac.upper():
                return None
            reason = attrs.get("failed_reason") or "Carrier could not locate this shipment or container."
            raise Terminal49Error("tracking_failed", f"Tracking request failed: {reason}")
        return self._pending_response(
            detection,
            tr.get("id"),
            f"Terminal49 tracking request already exists (status: {tr_status}). Carrier/terminal data is syncing; search again shortly.",
            scac=scac,
        )

    def track(self, detection: Dict[str, Any]) -> Dict[str, Any]:
        query_val = detection["normalized"]
        req_type = "bill_of_lading" if detection["type"] == "bill_of_lading" else "container"
        scac = detection.get("carrier_code")

        # 1. Check already-tracked containers/shipments first to avoid duplicate tracking requests
        existing = self._find_existing(query_val, req_type, detection)
        if existing:
            return existing

        # 2. Check if an in-flight/failed tracking request already exists
        existing_tr = self._check_existing_tracking_request(query_val, detection, expected_scac=scac)
        if existing_tr:
            return existing_tr

        # 3. Resolve SCAC if unknown using Terminal49's infer_number endpoint, or use auto_detect_vocc_scac
        if not scac:
            scac = self.infer_scac(query_val)

        attributes: Dict[str, Any] = {
            "request_type": req_type,
            "request_number": query_val,
        }
        if scac:
            attributes["scac"] = scac
        else:
            attributes["auto_detect_vocc_scac"] = True

        payload = {
            "data": {
                "type": "tracking_request",
                "attributes": attributes,
            }
        }

        try:
            created = self._request("/tracking_requests", method="POST", payload=payload)
        except Terminal49Error as exc:
            if exc.code == "duplicate":
                # Duplicate tracking request: fetch existing shipment/container or tracking request status
                existing_after_dup = self._find_existing(query_val, req_type, detection)
                if existing_after_dup:
                    return existing_after_dup
                existing_tr_after_dup = self._check_existing_tracking_request(query_val, detection)
                if existing_tr_after_dup:
                    return existing_tr_after_dup
                return self._pending_response(
                    detection,
                    None,
                    "Tracking request already exists in Terminal49 and is still syncing.",
                    scac=scac,
                )
            raise

        tr_data = created.get("data") or {}
        tr_id = tr_data.get("id")
        tr_attrs = tr_data.get("attributes") or {}
        tr_status = str(tr_attrs.get("status") or "pending").lower()

        if tr_status in ("created", "succeeded"):
            fetched = self._find_existing(query_val, req_type, detection)
            if fetched:
                return fetched

        if tr_status == "failed":
            reason = tr_attrs.get("failed_reason") or "Carrier could not find this tracking number."
            raise Terminal49Error("tracking_failed", f"Tracking request failed: {reason}")

        return self._pending_response(
            detection,
            tr_id,
            "Tracking request submitted to Terminal49 (status: pending). Refresh in a few seconds for live carrier and terminal updates.",
            scac=tr_attrs.get("scac") or scac,
        )


class JSONCargoProvider:
    """Live provider using JSONCargo Container Tracking API."""

    name = "jsoncargo"
    label = "JSONCargo Live API"

    def __init__(self, api_key: str) -> None:
        self.api_key = api_key
        self.base_url = "https://api.jsoncargo.com/api/v1/containers"

    def track(self, detection: Dict[str, Any]) -> Dict[str, Any]:
        query_val = detection["normalized"]
        params = {}
        if detection.get("carrier_name") and detection.get("carrier_code"):
            params["shipping_line"] = detection["carrier_short"].upper()
        qs = f"?{urllib.parse.urlencode(params)}" if params else ""
        url = f"{self.base_url}/{urllib.parse.quote(query_val)}{qs}"
        resp = _http_json(url, headers={"x-api-key": self.api_key})
        d = resp.get("data") or resp

        return {
            "query": query_val,
            "container_number": d.get("container_id") or query_val,
            "bill_of_lading": d.get("bl_number"),
            "tracking_type": detection["type"],
            "valid_iso": detection["valid_iso"],
            "carrier_code": detection.get("carrier_code") or "AUTO",
            "carrier_name": d.get("shipping_line") or detection["carrier_name"],
            "carrier_short": d.get("shipping_line") or detection["carrier_short"],
            "carrier_color": detection["carrier_color"],
            "status": d.get("container_status") or "In Transit",
            "status_badge": "transit",
            "is_live": True,
            "data_source": self.label,
            "hold_status": "Check Terminal / Carrier Portal",
            "has_hold": False,
            "holds": [],
            "release_at": None,
            "lfd": d.get("last_free_day"),
            "eta": d.get("eta_final_destination") or d.get("eta_next_destination"),
            "gate_in": {"timestamp": d.get("timestamp_of_last_location"), "location": d.get("loading_port"), "status": "Reported" if d.get("loading_port") else "Pending"},
            "gate_out": {"timestamp": None, "location": d.get("discharging_port"), "status": "Pending"},
            "empty_return": {"timestamp": None, "location": d.get("discharging_port"), "status": "Pending"},
            "weight_kg": d.get("weight_kg"),
            "weight_lbs": _kg_to_lbs(d.get("weight_kg")) if d.get("weight_kg") else None,
            "container_size": _format_size_label(None, None, str(d.get("container_type") or "40'HC")),
            "origin_port": {"name": d.get("loading_port") or "Origin Port", "locode": "", "country": "", "terminal": ""},
            "arrival_port": {"name": d.get("discharging_port") or "Destination Port", "locode": "", "country": "", "terminal": ""},
            "vessel_name": d.get("last_vessel"),
            "voyage_number": d.get("last_voyage"),
            "milestones": d.get("events") or [],
            "last_updated": d.get("last_updated") or datetime.now(timezone.utc).isoformat(),
        }


class SeaRatesProvider:
    """Live provider using SeaRates Container Tracking API."""

    name = "searates"
    label = "SeaRates Live API"

    def __init__(self, api_key: str) -> None:
        self.api_key = api_key
        self.base_url = "https://tracking.searates.com/tracking"

    def track(self, detection: Dict[str, Any]) -> Dict[str, Any]:
        query_val = detection["normalized"]
        params = {
            "api_key": self.api_key,
            "number": query_val,
            "type": "BL" if detection["type"] == "bill_of_lading" else "CT",
            "route": "true",
        }
        if detection.get("carrier_code"):
            params["sealine"] = detection["carrier_code"]
        url = f"{self.base_url}?{urllib.parse.urlencode(params)}"
        resp = _http_json(url)
        d = resp.get("data") or {}
        containers = d.get("containers") or [{}]
        c0 = containers[0] if containers else {}
        route = d.get("route") or {}
        pod = route.get("pod") or {}
        pol = route.get("pol") or {}
        locations = {loc.get("id"): loc for loc in (d.get("locations") or [])}
        pod_loc = locations.get(pod.get("location"), {})
        pol_loc = locations.get(pol.get("location"), {})

        events = c0.get("events") or []
        gate_in_ev = next((e for e in events if "GATE IN" in str(e.get("description", "")).upper()), None)
        gate_out_ev = next((e for e in events if "GATE OUT" in str(e.get("description", "")).upper()), None)
        empty_ev = next((e for e in events if "EMPTY" in str(e.get("description", "")).upper()), None)

        return {
            "query": query_val,
            "container_number": c0.get("number") or query_val,
            "bill_of_lading": d.get("metadata", {}).get("number") if detection["type"] == "bill_of_lading" else None,
            "tracking_type": detection["type"],
            "valid_iso": detection["valid_iso"],
            "carrier_code": d.get("metadata", {}).get("sealine") or detection.get("carrier_code") or "AUTO",
            "carrier_name": d.get("metadata", {}).get("sealine_name") or detection["carrier_name"],
            "carrier_short": d.get("metadata", {}).get("sealine_name") or detection["carrier_short"],
            "carrier_color": detection["carrier_color"],
            "status": d.get("metadata", {}).get("status") or "In Transit",
            "status_badge": "transit",
            "is_live": True,
            "data_source": self.label,
            "hold_status": "Carrier Events Only (Add Port API for Holds)",
            "has_hold": False,
            "holds": [],
            "release_at": None,
            "lfd": None,
            "eta": pod.get("date"),
            "gate_in": {"timestamp": gate_in_ev.get("date") if gate_in_ev else None, "location": pol_loc.get("name"), "status": "Completed" if gate_in_ev else "Pending"},
            "gate_out": {"timestamp": gate_out_ev.get("date") if gate_out_ev else None, "location": pod_loc.get("name"), "status": "Completed" if gate_out_ev else "Pending"},
            "empty_return": {"timestamp": empty_ev.get("date") if empty_ev else None, "location": pod_loc.get("name"), "status": "Completed" if empty_ev else "Pending"},
            "weight_kg": None,
            "weight_lbs": None,
            "container_size": _format_size_label(None, None, str(c0.get("size_type") or "40'HC")),
            "origin_port": {"name": pol_loc.get("name") or "Origin Port", "locode": pol_loc.get("locode") or "", "country": pol_loc.get("country") or "", "terminal": ""},
            "arrival_port": {"name": pod_loc.get("name") or "Destination Port", "locode": pod_loc.get("locode") or "", "country": pod_loc.get("country") or "", "terminal": ""},
            "vessel_name": events[-1].get("vessel") if events else None,
            "voyage_number": events[-1].get("voyage") if events else None,
            "milestones": [
                {
                    "event": e.get("description") or e.get("event_code"),
                    "location": locations.get(e.get("location"), {}).get("name") or "",
                    "timestamp": e.get("date"),
                    "status": "completed" if e.get("actual") else "estimated",
                }
                for e in events
            ],
            "last_updated": d.get("metadata", {}).get("updated_at") or datetime.now(timezone.utc).isoformat(),
        }


# Global international port pairs for realistic multi-country demo simulation
GLOBAL_PORT_PAIRS = [
    (
        {"name": "Shanghai", "locode": "CNSHA", "country": "China", "terminal": "Yangshan Deep Water Phase 4"},
        {"name": "Los Angeles", "locode": "USLAX", "country": "United States", "terminal": "APM Terminals Pier 400"},
    ),
    (
        {"name": "Nhava Sheva (JNPT)", "locode": "INNSA", "country": "India", "terminal": "BMCT / PSA Mumbai"},
        {"name": "Rotterdam", "locode": "NLRTM", "country": "Netherlands", "terminal": "Hutchison Ports ECT Delta"},
    ),
    (
        {"name": "Busan", "locode": "KRPUS", "country": "South Korea", "terminal": "PNIT New Port Terminal"},
        {"name": "New York / Newark", "locode": "USNYC", "country": "United States", "terminal": "Port Newark Container Terminal"},
    ),
    (
        {"name": "Ningbo", "locode": "CNNGB", "country": "China", "terminal": "Beilun Container Terminal"},
        {"name": "Jebel Ali", "locode": "AEJEA", "country": "UAE", "terminal": "DP World Terminal 3"},
    ),
    (
        {"name": "Singapore", "locode": "SGSIN", "country": "Singapore", "terminal": "PSA Tuas Mega Port"},
        {"name": "Felixstowe", "locode": "GBFXT", "country": "United Kingdom", "terminal": "Trinity Terminal"},
    ),
    (
        {"name": "Kaohsiung", "locode": "TWKHH", "country": "Taiwan", "terminal": "Evergreen Terminal 7"},
        {"name": "Hamburg", "locode": "DEHAM", "country": "Germany", "terminal": "HHLA Container Terminal Burchardkai"},
    ),
    (
        {"name": "Mundra", "locode": "INMUN", "country": "India", "terminal": "Adani CT4 Terminal"},
        {"name": "Savannah", "locode": "USSAV", "country": "United States", "terminal": "Garden City Terminal"},
    ),
    (
        {"name": "Yantian", "locode": "CNYTN", "country": "China", "terminal": "YICT Phase III"},
        {"name": "Vancouver", "locode": "CAVAN", "country": "Canada", "terminal": "GCT Deltaport"},
    ),
]

CARRIER_VESSELS = {
    "MAEU": ("MAERSK MC-KINNEY MOLLER", "449W"),
    "MSCU": ("MSC GULSUN", "448E"),
    "CMDU": ("CMA CGM JACQUES SAADE", "0FLG4W"),
    "OOLU": ("OOCL SPAIN", "019E"),
    "COSU": ("COSCO SHIPPING UNIVERSE", "032W"),
    "ONEY": ("ONE INNOVATION", "008E"),
    "WHLC": ("WAN HAI A15", "E012"),
    "ACLU": ("ATLANTIC STAR", "412W"),
    "EGLV": ("EVER ACE", "114W"),
    "HLCU": ("BERLIN EXPRESS", "445E"),
    "ZIMU": ("ZIM SAMMY OFER", "022W"),
    "HDMU": ("HMM ALGECIRAS", "015E"),
    "SELU": ("SEALEAD PACIFIC", "018E"),
    "YMLU": ("YM WONDERLAND", "041E"),
    "PCIU": ("KOTA PEKAKA", "027W"),
    "SITC": ("SITC ZHEJIANG", "2411S"),
    "MATS": ("MATSON KAIMANA HILA", "054E"),
}

VESSELS = [
    ("MSC GULSUN", "448E"),
    ("MAERSK MC-KINNEY MOLLER", "449W"),
    ("CMA CGM JACQUES SAADE", "0FLG4W"),
    ("OOCL SPAIN", "019E"),
    ("COSCO SHIPPING UNIVERSE", "032W"),
    ("ONE INNOVATION", "008E"),
    ("EVER ACE", "114W"),
    ("HMM ALGECIRAS", "015E"),
    ("ZIM SAMMY OFER", "022W"),
    ("BERLIN EXPRESS", "445E"),
    ("YM WONDERLAND", "041E"),
    ("WAN HAI A15", "E012"),
]

SIZES = ["40'H (High Cube)", "20'H (High Cube)", "40'GP (Standard)", "20'GP (20' Standard)"]


class DemoProvider:
    """Deterministic Sandbox Demo provider used when no live API key is configured."""

    name = "demo"
    label = "Sandbox Demo Mode"

    def track(self, detection: Dict[str, Any]) -> Dict[str, Any]:
        query_val = detection["normalized"]
        digest = int(hashlib.sha256(query_val.encode("utf-8")).hexdigest(), 16)

        # Keep exact detected carrier; never guess a wrong random SSL for leased/unknown inputs.
        detected_code = detection.get("carrier_code")
        if detected_code and detected_code in CODE_TO_CARRIER:
            carrier = CODE_TO_CARRIER[detected_code]
        else:
            carrier = {
                "code": "AUTO",
                "name": detection["carrier_name"],
                "short": detection["carrier_short"],
                "color": detection["carrier_color"],
                "prefixes": [query_val[:4] if len(query_val) >= 4 else "CNTR"],
            }

        origin, dest = GLOBAL_PORT_PAIRS[digest % len(GLOBAL_PORT_PAIRS)]
        vessel_name, voyage = CARRIER_VESSELS.get(carrier["code"], VESSELS[digest % len(VESSELS)])
        size_label = SIZES[digest % len(SIZES)]
        is_20 = size_label.startswith("20")
        weight_kg = 14200 + (digest % 8500) if is_20 else 21800 + (digest % 8900)
        weight_lbs = _kg_to_lbs(weight_kg)

        now = datetime.now(timezone.utc).replace(minute=15, second=0, microsecond=0)
        scenario = digest % 4  # 0: Hold Active, 1: Released / Available for Pickup, 2: Gate Out Completed, 3: Empty Returned

        gate_in_dt = now - timedelta(days=18, hours=4)
        loaded_dt = now - timedelta(days=16, hours=9)
        eta_dt = now - timedelta(days=2, hours=3) if scenario != 0 else now + timedelta(days=2, hours=6)

        holds: List[Dict[str, Any]] = []
        release_dt: Optional[datetime] = None
        lfd_dt: Optional[datetime] = None
        gate_out_obj: Dict[str, Any]
        empty_return_obj: Dict[str, Any]

        if scenario == 0:
            # Active Customs Hold + Freight Hold cleared
            status = "Hold at Arrival Terminal"
            status_badge = "hold"
            has_hold = True
            holds = [
                {
                    "type": "Customs Hold (CBP / Port Customs)",
                    "status": "Active",
                    "description": "Awaiting customs inspection clearance at destination terminal",
                    "placed_at": (now - timedelta(hours=14)).isoformat(),
                    "released_at": None,
                },
                {
                    "type": "Carrier Freight Hold",
                    "status": "Released",
                    "description": "Original B/L & ocean freight confirmed",
                    "placed_at": (now - timedelta(days=4)).isoformat(),
                    "released_at": (now - timedelta(days=1, hours=5)).isoformat(),
                },
            ]
            release_dt = now - timedelta(days=1, hours=5)
            lfd_dt = (now + timedelta(days=3)).replace(hour=17, minute=0)
            hold_status = "1 Active Hold (Customs)"
            gate_out_obj = {"timestamp": None, "location": dest["terminal"], "status": "Blocked (On Hold)"}
            empty_return_obj = {"timestamp": None, "location": dest["name"], "status": "Pending"}
        elif scenario == 1:
            # Cleared / Released and Ready for Gate Out
            status = "Released — Ready for Gate Out"
            status_badge = "available"
            has_hold = False
            release_dt = now - timedelta(hours=18)
            holds = [
                {
                    "type": "Customs Release",
                    "status": "Released",
                    "description": "Customs cleared electronically",
                    "placed_at": (now - timedelta(days=3)).isoformat(),
                    "released_at": release_dt.isoformat(),
                },
                {
                    "type": "Steamship Line (SSL) Release",
                    "status": "Released",
                    "description": "Freight & delivery order released",
                    "placed_at": (now - timedelta(days=3)).isoformat(),
                    "released_at": (release_dt + timedelta(hours=2)).isoformat(),
                },
            ]
            lfd_dt = (now + timedelta(days=2)).replace(hour=17, minute=0)
            hold_status = "No Holds — All Released"
            gate_out_obj = {"timestamp": None, "location": dest["terminal"], "status": "Ready for Pickup"}
            empty_return_obj = {"timestamp": None, "location": dest["name"], "status": "Pending"}
        elif scenario == 2:
            # Gate Out Completed
            status = "Gated Out Full"
            status_badge = "completed"
            has_hold = False
            release_dt = now - timedelta(days=2, hours=10)
            holds = [
                {
                    "type": "All Terminal & Customs Holds",
                    "status": "Released",
                    "description": "Cleared prior to gate out",
                    "placed_at": (now - timedelta(days=4)).isoformat(),
                    "released_at": release_dt.isoformat(),
                }
            ]
            lfd_dt = (now + timedelta(days=1)).replace(hour=17, minute=0)
            hold_status = "Cleared / No Hold"
            gate_out_dt = now - timedelta(hours=9)
            gate_out_obj = {"timestamp": gate_out_dt.isoformat(), "location": dest["terminal"], "status": "Completed"}
            empty_return_obj = {"timestamp": None, "location": f"{dest['name']} Empty Depot", "status": "Awaiting Empty Return"}
        else:
            # Empty Returned
            status = "Empty Container Returned"
            status_badge = "returned"
            has_hold = False
            release_dt = now - timedelta(days=5, hours=6)
            holds = [
                {
                    "type": "Customs & Freight",
                    "status": "Released",
                    "description": "Shipment lifecycle completed",
                    "placed_at": (now - timedelta(days=7)).isoformat(),
                    "released_at": release_dt.isoformat(),
                }
            ]
            lfd_dt = (now - timedelta(days=2)).replace(hour=17, minute=0)
            hold_status = "Cleared / No Hold"
            gate_out_dt = now - timedelta(days=3, hours=8)
            empty_dt = now - timedelta(hours=11)
            gate_out_obj = {"timestamp": gate_out_dt.isoformat(), "location": dest["terminal"], "status": "Completed"}
            empty_return_obj = {"timestamp": empty_dt.isoformat(), "location": f"{dest['name']} Empty Depot", "status": "Completed"}

        bl_number = query_val if detection["type"] == "bill_of_lading" else f"{carrier['code']}{str(digest % 90000000 + 10000000)}"
        container_no = query_val if detection["type"] == "container" else f"{carrier['prefixes'][0]}{str(digest % 9000000 + 1000000)}"

        milestones = [
            {
                "event": "Gate In (Full Export)",
                "location": f"{origin['name']} ({origin['locode']}) — {origin['terminal']}",
                "timestamp": gate_in_dt.isoformat(),
                "status": "completed",
            },
            {
                "event": f"Loaded on Vessel ({vessel_name} / {voyage})",
                "location": f"{origin['name']} ({origin['locode']})",
                "timestamp": loaded_dt.isoformat(),
                "status": "completed",
            },
            {
                "event": "Estimated / Actual Arrival at Destination Port" if scenario == 0 else "Discharged at Destination Port",
                "location": f"{dest['name']} ({dest['locode']}) — {dest['terminal']}",
                "timestamp": eta_dt.isoformat(),
                "status": "estimated" if scenario == 0 else "completed",
            },
        ]
        if release_dt:
            milestones.append({
                "event": "Carrier / Customs Release Updated",
                "location": f"{dest['name']} ({dest['locode']})",
                "timestamp": release_dt.isoformat(),
                "status": "completed",
            })
        if gate_out_obj["timestamp"]:
            milestones.append({
                "event": "Gate Out (Full Import)",
                "location": f"{dest['name']} ({dest['locode']}) — {dest['terminal']}",
                "timestamp": gate_out_obj["timestamp"],
                "status": "completed",
            })
        if empty_return_obj["timestamp"]:
            milestones.append({
                "event": "Empty Return at Depot",
                "location": empty_return_obj["location"],
                "timestamp": empty_return_obj["timestamp"],
                "status": "completed",
            })

        return {
            "query": query_val,
            "container_number": container_no,
            "bill_of_lading": bl_number,
            "tracking_type": detection["type"],
            "valid_iso": detection["valid_iso"],
            "carrier_code": carrier["code"],
            "carrier_name": carrier["name"],
            "carrier_short": carrier["short"],
            "carrier_color": carrier["color"],
            "status": status,
            "status_badge": status_badge,
            "api_state": "Sandbox Demo Mode",
            "is_live": False,
            "data_source": "Sandbox Demo Mode (Add TERMINAL49_API_KEY in .env for live carrier/port data)",
            "hold_status": hold_status,
            "has_hold": has_hold,
            "holds": holds,
            "release_at": release_dt.isoformat() if release_dt else None,
            "lfd": lfd_dt.isoformat() if lfd_dt else None,
            "eta": eta_dt.isoformat(),
            "gate_in": {
                "timestamp": gate_in_dt.isoformat(),
                "location": f"{origin['name']} — {origin['terminal']}",
                "status": "Completed",
            },
            "gate_out": gate_out_obj,
            "empty_return": empty_return_obj,
            "weight_kg": weight_kg,
            "weight_lbs": weight_lbs,
            "container_size": size_label,
            "origin_port": origin,
            "arrival_port": dest,
            "vessel_name": vessel_name,
            "voyage_number": voyage,
            "milestones": milestones,
            "last_updated": now.isoformat(),
        }


def _is_usable_key(val: Optional[str]) -> str:
    cleaned = (val or "").strip()
    return "" if cleaned.lower() in PLACEHOLDER_KEYS else cleaned


class TrackingService:
    """Coordinates provider selection, parallel batch execution (max 10), and caching."""

    def __init__(self) -> None:
        self._env_path = BASE_DIR / ".env"
        self._env_lock = threading.Lock()
        load_env_file()
        self._env_mtime = self._get_env_mtime()
        self.cache = TTLCache(ttl_seconds=300)
        self.demo_provider = DemoProvider()
        self.active_provider = self._resolve_provider()

    def _get_env_mtime(self) -> Optional[float]:
        try:
            return self._env_path.stat().st_mtime if self._env_path.exists() else None
        except OSError:
            return None

    def _maybe_reload_env(self) -> None:
        """Automatically detect when the user edits .env and switch providers without a server restart."""
        with self._env_lock:
            current_mtime = self._get_env_mtime()
            if current_mtime != self._env_mtime:
                self._env_mtime = current_mtime
                load_env_file(override=True)
                self.active_provider = self._resolve_provider()

    def _resolve_provider(self):
        preferred = os.environ.get("TRACKING_PROVIDER", "").strip().lower()
        t49_key = _is_usable_key(os.environ.get("TERMINAL49_API_KEY"))
        jc_key = _is_usable_key(os.environ.get("JSONCARGO_API_KEY"))
        sr_key = _is_usable_key(os.environ.get("SEARATES_API_KEY"))

        if preferred == "terminal49" and t49_key:
            return Terminal49Provider(t49_key)
        if preferred == "jsoncargo" and jc_key:
            return JSONCargoProvider(jc_key)
        if preferred == "searates" and sr_key:
            return SeaRatesProvider(sr_key)

        if t49_key:
            return Terminal49Provider(t49_key)
        if jc_key:
            return JSONCargoProvider(jc_key)
        if sr_key:
            return SeaRatesProvider(sr_key)
        return self.demo_provider

    def provider_info(self) -> Dict[str, Any]:
        self._maybe_reload_env()
        is_live = self.active_provider.name != "demo"
        return {
            "mode": "live" if is_live else "demo",
            "api_state": "Live API Connected" if is_live else "Sandbox Demo Mode",
            "provider": self.active_provider.name,
            "provider_label": self.active_provider.label,
            "configured_keys": {
                "terminal49": bool(_is_usable_key(os.environ.get("TERMINAL49_API_KEY"))),
                "jsoncargo": bool(_is_usable_key(os.environ.get("JSONCARGO_API_KEY"))),
                "searates": bool(_is_usable_key(os.environ.get("SEARATES_API_KEY"))),
            },
            "cache": self.cache.stats(),
        }

    def test_live_connection(self) -> Dict[str, Any]:
        """Run a safe, read-only connectivity test against the configured live provider."""
        self._maybe_reload_env()
        if self.active_provider.name == "demo":
            return {
                "ok": False,
                "api_state": "Sandbox Demo Mode",
                "provider": "demo",
                "message": "TERMINAL49_API_KEY is not configured in .env; running in Sandbox Demo Mode.",
            }
        if hasattr(self.active_provider, "test_connection"):
            try:
                return self.active_provider.test_connection()
            except Terminal49Error as exc:
                return {
                    "ok": False,
                    "api_state": "Tracking Failed",
                    "error_code": exc.code,
                    "provider": self.active_provider.name,
                    "message": _sanitize_text(exc.message),
                }
        return {
            "ok": True,
            "api_state": "Live API Connected",
            "provider": self.active_provider.name,
            "message": f"{self.active_provider.label} key configured.",
        }

    def track_one(self, item: str, carrier_override: Optional[str] = None, force_demo: bool = False) -> Dict[str, Any]:
        self._maybe_reload_env()
        detection = detect_tracking_item(item, carrier_override=carrier_override)
        if not detection["normalized"]:
            return {"query": item, "api_state": "Tracking Failed", "error": "Invalid or empty tracking number"}

        provider = self.demo_provider if force_demo else self.active_provider
        cache_key = f"{provider.name}:{detection['normalized']}:{carrier_override or ''}"
        cached = self.cache.get(cache_key)
        if cached:
            return cached

        try:
            result = provider.track(detection)
            result["cached"] = False
            # Never cache pending states so refreshes pull real-time updates
            if result.get("api_state") != "Tracking Request Pending":
                self.cache.set(cache_key, result)
            return result
        except Terminal49Error as exc:
            return {
                "query": detection["normalized"],
                "carrier_code": detection.get("carrier_code"),
                "carrier_name": detection.get("carrier_name"),
                "carrier_short": detection.get("carrier_short"),
                "api_state": "Tracking Failed",
                "error_code": exc.code,
                "error": _sanitize_text(exc.message),
                "is_live": True,
                "data_source": provider.label,
            }
        except urllib.error.HTTPError as exc:
            err_body = _sanitize_text(exc.read().decode("utf-8", errors="ignore")[:300])
            return {
                "query": detection["normalized"],
                "carrier_code": detection.get("carrier_code"),
                "carrier_name": detection.get("carrier_name"),
                "carrier_short": detection.get("carrier_short"),
                "api_state": "Tracking Failed",
                "error": f"{provider.label} HTTP {exc.code}: {err_body or exc.reason}",
                "is_live": provider.name != "demo",
                "data_source": provider.label,
            }
        except Exception as exc:
            return {
                "query": detection["normalized"],
                "carrier_code": detection.get("carrier_code"),
                "carrier_name": detection.get("carrier_name"),
                "carrier_short": detection.get("carrier_short"),
                "api_state": "Tracking Failed",
                "error": _sanitize_text(f"{provider.label} error: {exc}"),
                "is_live": provider.name != "demo",
                "data_source": provider.label,
            }

    def track_batch(self, items: List[Dict[str, Optional[str]]], force_demo: bool = False) -> Dict[str, Any]:
        started = time.perf_counter()
        capped = items[:10]
        results: List[Optional[Dict[str, Any]]] = [None] * len(capped)

        with ThreadPoolExecutor(max_workers=min(10, max(1, len(capped)))) as pool:
            future_map = {
                pool.submit(
                    self.track_one,
                    entry.get("value", ""),
                    entry.get("carrier"),
                    force_demo,
                ): idx
                for idx, entry in enumerate(capped)
            }
            for future in as_completed(future_map):
                idx = future_map[future]
                results[idx] = future.result()

        elapsed_ms = round((time.perf_counter() - started) * 1000, 1)
        is_live = not force_demo and self.active_provider.name != "demo"
        return {
            "count": len(results),
            "max_batch": 10,
            "elapsed_ms": elapsed_ms,
            "mode": "live" if is_live else "demo",
            "api_state": "Live API Connected" if is_live else "Sandbox Demo Mode",
            "provider_label": self.demo_provider.label if force_demo else self.active_provider.label,
            "results": results,
        }

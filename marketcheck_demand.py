#!/usr/bin/env python3
"""Collect current MarketCheck metrics and OEM incentives.

The script intentionally uses only the Python standard library.  It keeps raw
responses in a cache, emits compact analysis CSVs, and records request metadata
in a manifest/log rather than leaking implementation fields into the outputs.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any, Callable, Iterable
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


ACTIVE_PATH = "/v2/search/car/active"
MDS_PATH = "/v2/mds/car"
INCENTIVE_PATH = "/v2/search/car/incentive/oem"
SANDBOX_BASE_URL = "https://api.sandbox.marketcheck.com"
PRODUCTION_BASE_URL = "https://api.marketcheck.com"

NAMEPLATE_COLUMNS = [
    "brand",
    "nameplate",
    "active_sample_count",
    "price_sample_count",
    "msrp_sample_count",
    "active_inventory",
    "active_search_inventory",
    "mds_inventory",
    "sold_last_45_days",
    "mds_days",
    "raw_mds_days",
    "implied_daily_sales",
    "implied_monthly_sales",
    "average_msrp",
    "average_listing_price",
    "implied_discount_pct",
]

POWERTRAIN_COLUMNS = ["brand", "nameplate", "powertrain_family"] + [
    column for column in NAMEPLATE_COLUMNS if column not in {"brand", "nameplate"}
]

INCENTIVE_COLUMNS = [
    "brand",
    "nameplate",
    "model_identifier",
    "incentive_id",
    "offer_type",
    "program_name",
    "model_year",
    "trim",
    "cashback_amount",
    "apr",
    "monthly_payment",
    "term_months",
    "due_at_signing",
    "eligibility_group",
    "valid_from",
    "valid_through",
    "msa_count",
    "states",
]


def _number(value: Any) -> float | int | None:
    if value is None or value == "":
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return int(result) if result.is_integer() else result


def _nested(mapping: dict[str, Any], *keys: str) -> Any:
    value: Any = mapping
    for key in keys:
        if not isinstance(value, dict):
            return None
        value = value.get(key)
    return value


def _json_value(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _canonical_params(params: dict[str, Any]) -> dict[str, Any]:
    return {key: params[key] for key in sorted(params) if key != "api_key"}


def request_hash(
    path: str,
    params: dict[str, Any],
    environment: str | None = None,
    base_url: str | None = None,
) -> str:
    """Hash a request without the secret key or environment-ambiguous cache state."""
    payload = _json_value(
        {
            "environment": environment or "",
            "base_url": (base_url or "").rstrip("/"),
            "path": path,
            "params": _canonical_params(params),
        }
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def legacy_request_hash(path: str, params: dict[str, Any]) -> str:
    """Hash used by the pre-environment-aware extractor."""
    payload = _json_value({"path": path, "params": _canonical_params(params)})
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class QuotaExceeded(RuntimeError):
    pass


def resolve_environment(environment: str, base_url: str | None = None) -> tuple[str, str]:
    value = environment.strip().lower()
    if value in {"sandbox", "test"}:
        selected = (base_url or SANDBOX_BASE_URL).rstrip("/")
        if selected != SANDBOX_BASE_URL:
            raise ValueError("sandbox must use https://api.sandbox.marketcheck.com")
        return "sandbox", selected
    if value in {"production", "prod", "live"}:
        selected = (base_url or PRODUCTION_BASE_URL).rstrip("/")
        if selected != PRODUCTION_BASE_URL:
            raise ValueError("production must use https://api.marketcheck.com")
        return "production", selected
    raise ValueError("MARKETCHECK_ENV must be sandbox or production")


def validate_environment_key(api_key: str, environment: str) -> None:
    if environment == "sandbox" and not api_key.startswith("mc_test_"):
        raise ValueError("sandbox requires a MarketCheck key beginning with mc_test_")
    if environment == "production" and not api_key.startswith("mc_live_"):
        raise ValueError("production requires a MarketCheck key beginning with mc_live_")


class MarketCheckClient:
    """Small HTTP client with caching, rate limiting, quota guards and logs."""

    def __init__(
        self,
        api_key: str,
        cache_dir: Path,
        log_path: Path,
        base_url: str = SANDBOX_BASE_URL,
        environment: str = "sandbox",
        max_calls: int = 400,
        reserve_calls: int = 100,
        requests_per_second: float = 4.0,
        timeout: int = 120,
        opener: Callable[..., Any] = urlopen,
        sleeper: Callable[[float], None] = time.sleep,
        reuse_legacy_cache: bool = False,
    ) -> None:
        self.api_key = api_key
        self.cache_dir = cache_dir
        self.log_path = log_path
        self.environment, self.base_url = resolve_environment(environment, base_url)
        validate_environment_key(api_key, self.environment)
        self.max_calls = max_calls
        self.reserve_calls = reserve_calls
        self.requests_per_second = requests_per_second
        self.timeout = timeout
        self.opener = opener
        self.sleeper = sleeper
        self.reuse_legacy_cache = reuse_legacy_cache
        self.network_calls = 0
        self.cache_hits = 0
        self.legacy_cache_hits = 0
        self.new_requests = 0
        self.quota_remaining: int | None = None
        self._last_request_at = 0.0
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self.quota_remaining = self._last_logged_quota()

    def _last_logged_quota(self) -> int | None:
        if not self.log_path.exists():
            return None
        try:
            for raw_line in reversed(self.log_path.read_text(encoding="utf-8").splitlines()):
                event = json.loads(raw_line)
                quota = event.get("quota_remaining")
                if quota is not None:
                    return int(quota)
        except (OSError, ValueError, json.JSONDecodeError):
            return None
        return None

    def _log(self, event: dict[str, Any]) -> None:
        with self.log_path.open("a", encoding="utf-8") as handle:
            handle.write(_json_value({"logged_at": time.time(), **event}) + "\n")

    def _legacy_cache_is_verified(self, path: str, params: dict[str, Any], digest: str) -> bool:
        """Allow only production cache entries with a matching logged request.

        The original cache predates environment-aware hashes.  Its request log
        is the provenance record: every reusable response must have a matching
        production request with the exact endpoint and parameters.
        """
        if not self.reuse_legacy_cache or self.environment != "production":
            return False
        if "production" not in self.cache_dir.name.lower():
            return False
        if not self.log_path.exists():
            return False
        safe_params = _canonical_params(params)
        try:
            for raw_line in self.log_path.read_text(encoding="utf-8").splitlines():
                event = json.loads(raw_line)
                if (
                    event.get("event") == "request"
                    and event.get("path") == path
                    and event.get("request_hash") == digest
                    and event.get("params") == safe_params
                ):
                    return True
        except (OSError, json.JSONDecodeError):
            return False
        return False

    def request(
        self,
        path: str,
        params: dict[str, Any],
        *,
        bypass_cache: bool = False,
    ) -> tuple[dict[str, Any], str]:
        digest = request_hash(path, params, self.environment, self.base_url)
        cache_path = self.cache_dir / f"{digest}.json"
        # A bypass skips only ambiguous legacy entries.  A cache file written
        # with the environment-aware key during this run is authoritative.
        if cache_path.exists():
            with cache_path.open(encoding="utf-8") as handle:
                payload = json.load(handle)
            self.cache_hits += 1
            self._log({"event": "cache_hit", "path": path, "request_hash": digest})
            return payload, digest

        legacy_digest = legacy_request_hash(path, params)
        legacy_path = self.cache_dir / f"{legacy_digest}.json"
        if (
            not bypass_cache
            and not cache_path.exists()
            and legacy_path.exists()
            and self._legacy_cache_is_verified(path, params, legacy_digest)
        ):
            with legacy_path.open(encoding="utf-8") as handle:
                payload = json.load(handle)
            self.cache_hits += 1
            self.legacy_cache_hits += 1
            self._log(
                {
                    "event": "legacy_cache_hit",
                    "path": path,
                    "request_hash": digest,
                    "legacy_request_hash": legacy_digest,
                }
            )
            return payload, digest

        if self.network_calls >= self.max_calls:
            raise QuotaExceeded(f"client budget of {self.max_calls} calls reached")
        if self.quota_remaining is not None and self.quota_remaining <= self.reserve_calls:
            raise QuotaExceeded(
                f"MarketCheck quota reserve reached: {self.quota_remaining} calls remain"
            )

        query = dict(params)
        query["api_key"] = self.api_key
        url = f"{self.base_url}{path}?{urlencode(query, doseq=True)}"
        safe_params = _canonical_params(params)
        last_error: str | None = None

        for attempt in range(3):
            elapsed = time.monotonic() - self._last_request_at
            minimum_interval = 1.0 / self.requests_per_second
            if elapsed < minimum_interval:
                self.sleeper(minimum_interval - elapsed)

            started = time.monotonic()
            try:
                response = self.opener(
                    Request(url, headers={"Accept": "application/json"}),
                    timeout=self.timeout,
                )
                self._last_request_at = time.monotonic()
                self.network_calls += 1
                self.new_requests += 1
                raw = response.read().decode("utf-8")
                payload = json.loads(raw)
                headers = getattr(response, "headers", {})
                quota = headers.get("Quota-Remaining")
                if quota is not None:
                    self.quota_remaining = int(quota)
                cache_path.write_text(_json_value(payload), encoding="utf-8")
                self._log(
                    {
                        "event": "request",
                        "path": path,
                        "params": safe_params,
                        "request_hash": digest,
                        "status": getattr(response, "status", 200),
                        "elapsed_ms": round((time.monotonic() - started) * 1000, 2),
                        "quota_remaining": self.quota_remaining,
                    }
                )
                return payload, digest
            except HTTPError as error:
                self._last_request_at = time.monotonic()
                self.network_calls += 1
                self.new_requests += 1
                body = error.read().decode("utf-8", errors="replace")
                retry_after = error.headers.get("Retry-After")
                quota = error.headers.get("Quota-Remaining")
                if quota is not None:
                    self.quota_remaining = int(quota)
                last_error = f"HTTP {error.code}: {body[:500]}"
                self._log(
                    {
                        "event": "error",
                        "path": path,
                        "params": safe_params,
                        "request_hash": digest,
                        "status": error.code,
                        "error": last_error,
                        "retry_after": retry_after,
                    }
                )
                if error.code not in {429, 502, 503} or attempt == 2:
                    raise RuntimeError(last_error) from error
                wait_seconds = float(retry_after or (2**attempt))
                self.sleeper(wait_seconds)
            except (URLError, TimeoutError, json.JSONDecodeError) as error:
                last_error = str(error)
                self._log(
                    {
                        "event": "error",
                        "path": path,
                        "params": safe_params,
                        "request_hash": digest,
                        "error": last_error,
                    }
                )
                if attempt == 2:
                    raise RuntimeError(last_error) from error
                self.sleeper(2**attempt)

        raise RuntimeError(last_error or "MarketCheck request failed")


def normalize_powertrain(engine: str) -> str:
    value = re.sub(r"\s+", " ", engine.strip()).upper()
    if "HEMI" in value:
        return "HEMI"
    if "HURRICANE" in value:
        return "HURRICANE"
    if "DIESEL" in value or "ECODIESEL" in value:
        return "DIESEL"
    if "HYBRID" in value:
        return "HYBRID"
    if "ELECTRIC" in value or value in {"EV", "BEV"}:
        return "ELECTRIC"
    return value or "UNKNOWN"


def _facet_terms(response: dict[str, Any], field: str) -> list[tuple[str, int]]:
    values = _nested(response, "facets", field) or []
    result: list[tuple[str, int]] = []
    for item in values:
        if not isinstance(item, dict):
            continue
        term = item.get("term", item.get("item", item.get("value", item.get("result"))))
        if not term or term == "Error":
            continue
        count = _number(item.get("count", 0)) or 0
        result.append((str(term), int(count)))
    return result


def _quality_flags(
    active: int | None,
    price_count: int | None,
    msrp_count: int | None,
    mds: float | int | None,
    sold_45: int | float | None,
    min_active: int,
    min_price: int,
    min_msrp: int,
    high_volume_sales_threshold: int,
    high_volume_min_active: int,
) -> str:
    flags: list[str] = []
    if not active:
        flags.append("NO_CURRENT_INVENTORY")
    elif active < min_active:
        flags.append("LOW_ACTIVE_SAMPLE")
    if price_count is None or price_count < min_price:
        flags.append("LOW_PRICE_SAMPLE")
    if msrp_count is None or msrp_count < min_msrp:
        flags.append("LOW_MSRP_SAMPLE")
    if mds is None:
        flags.append("MDS_UNAVAILABLE")
    if sold_45 == 0:
        flags.append("ZERO_SALES")
    if (
        sold_45 is not None
        and sold_45 >= high_volume_sales_threshold
        and active is not None
        and active < high_volume_min_active
    ):
        flags.append("HIGH_VOLUME_LOW_INVENTORY")
    return ";".join(flags) if flags else "OK"


def _stat_value(stats: dict[str, Any], field: str) -> tuple[float | int | None, int | None]:
    """Return a mean and observation count, tolerating sparse API stats."""
    value = stats.get(field) or {}
    count = _number(value.get("count"))
    mean = _number(value.get("mean"))
    if mean is None and count not in (None, 0) and value.get("sum") is not None:
        mean = _number(value.get("sum"))
        if mean is not None:
            mean = float(mean) / float(count)
    return mean, int(count) if count is not None else None


def _weighted_stat(responses: Iterable[dict[str, Any]], field: str) -> tuple[float | int | None, int | None]:
    total_count = 0
    total_value = 0.0
    found = False
    for response in responses:
        mean, count = _stat_value(response.get("stats", {}), field)
        if mean is None or count in (None, 0):
            continue
        total_value += float(mean) * count
        total_count += count
        found = True
    if not found:
        return None, None
    result: float | int = total_value / total_count
    if result.is_integer():
        result = int(result)
    return result, total_count


class Extractor:
    def __init__(self, client: MarketCheckClient, config: dict[str, Any], output_dir: Path) -> None:
        self.client = client
        self.config = config
        self.output_dir = output_dir
        quality = config.get("quality", {})
        self.min_active = int(quality.get("min_active_inventory", 30))
        self.min_price = int(quality.get("min_price_count", 30))
        self.min_msrp = int(quality.get("min_msrp_count", 30))
        self.high_volume_sales_threshold = int(quality.get("high_volume_sales_threshold", 1000))
        self.high_volume_min_active = int(quality.get("high_volume_min_active_inventory", 100))
        quota = config.get("quota", {})
        self.incentive_max_pages = int(quota.get("incentive_max_pages", 10))
        self.discovery_by_make: dict[str, dict[str, int]] = {}
        self.discovery_rows: list[dict[str, Any]] = []

    @staticmethod
    def _base_params(target: dict[str, Any]) -> dict[str, Any]:
        return {
            "country": "us",
            "car_type": "new",
            "make": target["resolved_make"],
            "model": target["resolved_model"],
        }

    def _request(
        self,
        path: str,
        params: dict[str, Any],
        *,
        bypass_cache: bool = False,
    ) -> tuple[dict[str, Any], str]:
        """Call real clients with cache controls while keeping small test fakes usable."""
        try:
            return self.client.request(path, params, bypass_cache=bypass_cache)
        except TypeError as error:
            if "bypass_cache" not in str(error):
                raise
            return self.client.request(path, params)

    def _discover_make(self, make: str) -> dict[str, int]:
        if make in self.discovery_by_make:
            return self.discovery_by_make[make]
        response, _ = self._request(
            ACTIVE_PATH,
            {
                "country": "us",
                "car_type": "new",
                "make": make,
                "dedup": "true",
                "rows": "0",
                "facets": "model|0|100",
            },
        )
        terms = dict(_facet_terms(response, "model"))
        self.discovery_by_make[make] = terms
        return terms

    def _resolve_target(self, configured: dict[str, Any]) -> dict[str, Any]:
        """Resolve only model identifiers verified by a make-level facet."""
        target = dict(configured)
        makes = target.get("make_candidates", [target["brand"]])
        models = target.get("model_identifiers") or target.get("model_candidates", [target["nameplate"]])
        target["resolved_make"] = makes[0]
        target["resolved_model_identifiers"] = []
        target["resolved_model"] = models[0]
        target["resolution_status"] = "no_verified_identifier"
        for make in makes:
            discovered = self._discover_make(make)
            verified = [model for model in models if discovered.get(model, 0) > 0]
            if verified:
                target["resolved_make"] = make
                target["resolved_model_identifiers"] = verified
                target["resolved_model"] = ",".join(verified)
                target["model_inventory_counts"] = {model: discovered[model] for model in verified}
                target["resolution_status"] = (
                    "verified_complete" if len(verified) == len(models) else "verified_partial"
                )
                target["coverage_corrected"] = len(verified) > 1
                return target
        return target

    def _metric_record(
        self,
        target: dict[str, Any],
        engine_values: list[str] | None = None,
        powertrain_family: str | None = None,
    ) -> dict[str, Any]:
        params = self._base_params(target)
        if engine_values:
            params["engine"] = ",".join(engine_values)

        active_params = {
            **params,
            "dedup": "true",
            "rows": "0",
            "stats": "price,msrp",
        }
        corrected = bool(target.get("coverage_corrected"))
        active, _ = self._request(ACTIVE_PATH, active_params, bypass_cache=corrected)
        mds, _ = self._request(MDS_PATH, {**params, "debug": "true"}, bypass_cache=corrected)

        active_inventory = _number(active.get("num_found"))
        mds_inventory = _number(mds.get("total_active_cars_for_ymmt"))
        if active_inventory is None:
            active_inventory = mds_inventory
        if mds_inventory is None:
            mds_inventory = active_inventory
        sold_45 = _number(mds.get("total_cars_sold_in_last_45_days"))
        raw_mds_days = _number(mds.get("mds"))

        average_price, price_count = _stat_value(active.get("stats", {}), "price")
        average_msrp, msrp_count = _stat_value(active.get("stats", {}), "msrp")

        daily = None
        monthly = None
        if sold_45 is not None and sold_45 > 0:
            daily = float(sold_45) / 45
            monthly = daily * 30
        mds_days = None
        if active_inventory is not None and daily not in (None, 0):
            mds_days = float(active_inventory) / float(daily)

        discount = None
        if average_msrp not in (None, 0) and average_price is not None:
            discount = (average_msrp - average_price) / float(average_msrp) * 100

        row: dict[str, Any] = {
            "brand": target["brand"],
            "nameplate": target["nameplate"],
            "active_sample_count": active_inventory,
            "price_sample_count": price_count,
            "msrp_sample_count": msrp_count,
            "active_inventory": active_inventory,
            "active_search_inventory": active_inventory,
            "mds_inventory": mds_inventory,
            "sold_last_45_days": sold_45,
            "mds_days": mds_days,
            "raw_mds_days": raw_mds_days,
            "implied_daily_sales": daily,
            "implied_monthly_sales": monthly,
            "average_msrp": average_msrp,
            "average_listing_price": average_price,
            "implied_discount_pct": discount,
            "quality_flag": _quality_flags(
                int(active_inventory) if active_inventory is not None else None,
                price_count,
                msrp_count,
                mds_days,
                sold_45,
                self.min_active,
                self.min_price,
                self.min_msrp,
                self.high_volume_sales_threshold,
                self.high_volume_min_active,
            ),
        }
        if powertrain_family is not None:
            row = {"brand": row.pop("brand"), "nameplate": row.pop("nameplate"), "powertrain_family": powertrain_family, **row}
        return row

    def _engine_groups(self, target: dict[str, Any]) -> list[tuple[str, list[str]]]:
        params = {
            **self._base_params(target),
            "dedup": "true",
            "rows": "0",
            "facets": "engine|0|100",
        }
        response, _ = self._request(ACTIVE_PATH, params, bypass_cache=bool(target.get("coverage_corrected")))
        terms = _facet_terms(response, "engine")
        grouped: dict[str, list[tuple[str, int]]] = {}
        for engine, count in terms:
            grouped.setdefault(normalize_powertrain(engine), []).append((engine, count))

        ranked = sorted(
            grouped.items(),
            key=lambda item: max((count for _, count in item[1]), default=0),
            reverse=True,
        )
        limit = int(self.config.get("powertrain", {}).get("max_engine_groups_per_nameplate", 4))
        selected = ranked[:limit]
        for special in ("HEMI", "HURRICANE"):
            if special in grouped and all(name != special for name, _ in selected):
                if len(selected) >= limit:
                    selected[-1] = (special, grouped[special])
                else:
                    selected.append((special, grouped[special]))
        return [(family, [engine for engine, _ in values]) for family, values in selected]

    def _incentive_rows(self, target: dict[str, Any]) -> list[dict[str, Any]]:
        grouped: dict[tuple[Any, ...], dict[str, Any]] = {}
        page = 0
        start = 0
        while page < self.incentive_max_pages:
            response, _ = self._request(
                INCENTIVE_PATH,
                {
                    "country": "us",
                    "make": target["resolved_make"],
                    "model": target["resolved_model"],
                    "rows": "10",
                    "start": str(start),
                },
                bypass_cache=bool(target.get("coverage_corrected")),
            )
            listings = response.get("listings", []) or []
            if not listings:
                break
            for listing in listings:
                offer = listing.get("offer", {}) or {}
                vehicles = offer.get("vehicles") or [{}]
                amounts = offer.get("amounts") or [{}]
                for vehicle in vehicles:
                    for amount in amounts:
                        term = _number(amount.get("term"))
                        term_unit = str(amount.get("term_unit", "")).lower()
                        term_months = term * 12 if term is not None and term_unit.startswith("year") else term
                        key = (
                            listing.get("base_sha", listing.get("id")),
                            vehicle.get("model"),
                            vehicle.get("year"),
                            vehicle.get("trim"),
                            offer.get("offer_type"),
                            amount.get("apr"),
                            amount.get("monthly"),
                            term_months,
                        )
                        row = grouped.setdefault(
                            key,
                            {
                                "brand": target["brand"],
                                "nameplate": target["nameplate"],
                                "model_identifier": vehicle.get("model"),
                                "incentive_id": listing.get("id"),
                                "offer_type": offer.get("offer_type"),
                                "program_name": offer.get("oem_program_name"),
                                "model_year": vehicle.get("year"),
                                "trim": vehicle.get("trim"),
                                "cashback_amount": offer.get("cashback_amount"),
                                "apr": amount.get("apr"),
                                "monthly_payment": amount.get("monthly"),
                                "term_months": term_months,
                                "due_at_signing": offer.get("due_at_signing"),
                                "eligibility_group": offer.get("cashback_target_group"),
                                "valid_from": offer.get("valid_from"),
                                "valid_through": offer.get("valid_through"),
                                "_msas": set(),
                                "_states": set(),
                            },
                        )
                        if listing.get("msa_code"):
                            row["_msas"].add(str(listing["msa_code"]))
                        if listing.get("state"):
                            row["_states"].add(str(listing["state"]))
            page += 1
            start += len(listings)
            if start >= int(response.get("num_found", start)):
                break

        rows = []
        for row in grouped.values():
            row["msa_count"] = len(row.pop("_msas"))
            row["states"] = ";".join(sorted(row.pop("_states")))
            rows.append(row)
        return rows

    def run(self) -> dict[str, Any]:
        targets = [self._resolve_target(configured) for configured in self.config["targets"]]

        nameplate_rows: list[dict[str, Any]] = []
        powertrain_rows: list[dict[str, Any]] = []
        incentive_rows: list[dict[str, Any]] = []
        powertrain_names = set(self.config.get("powertrain", {}).get("enabled_nameplates", []))
        manifest_targets: list[dict[str, Any]] = []

        for target in targets:
            nameplate_rows.append(self._metric_record(target))
            if target["nameplate"] in powertrain_names:
                for family, engines in self._engine_groups(target):
                    powertrain_rows.append(self._metric_record(target, engines, family))
            incentive_rows.extend(self._incentive_rows(target))
            manifest_targets.append(
                {
                    "brand": target["brand"],
                    "nameplate": target["nameplate"],
                    "resolved_make": target["resolved_make"],
                    "resolved_model": target["resolved_model"],
                    "resolved_model_identifiers": target.get("resolved_model_identifiers", []),
                    "model_inventory_counts": target.get("model_inventory_counts", {}),
                    "resolution_status": target["resolution_status"],
                }
            )

        self.output_dir.mkdir(parents=True, exist_ok=True)
        write_csv(self.output_dir / "current_nameplate_metrics.csv", NAMEPLATE_COLUMNS, nameplate_rows)
        write_csv(self.output_dir / "current_powertrain_metrics.csv", POWERTRAIN_COLUMNS, powertrain_rows)
        write_csv(self.output_dir / "current_manufacturer_incentives.csv", INCENTIVE_COLUMNS, incentive_rows)
        unresolved = []
        for row in [*nameplate_rows, *powertrain_rows]:
            if row.get("quality_flag") != "OK":
                unresolved.append(
                    {
                        "nameplate": row["nameplate"],
                        "scope": "powertrain" if row.get("powertrain_family") else "nameplate",
                        "powertrain_family": row.get("powertrain_family"),
                        "issue": "quality_flag",
                        "detail": row.get("quality_flag"),
                    }
                )
        for target in targets:
            if target.get("resolution_status") not in {"verified_complete"}:
                unresolved.append(
                    {
                        "nameplate": target["nameplate"],
                        "issue": "model_resolution",
                        "detail": target.get("resolution_status"),
                    }
                )
        manifest = {
            "environment": self.client.environment,
            "base_url": self.client.base_url,
            "targets": manifest_targets,
            "network_calls": self.client.network_calls,
            "new_network_requests": getattr(self.client, "new_requests", self.client.network_calls),
            "cache_hits": getattr(self.client, "cache_hits", None),
            "legacy_cache_hits": getattr(self.client, "legacy_cache_hits", None),
            "quota_remaining": self.client.quota_remaining,
            "quota_reserve": self.config.get("quota", {}).get("reserve_calls", 100),
            "quota_starting_remaining": self.config.get("quota", {}).get("last_reported_remaining_quota"),
            "api_calls_consumed_since_start": (
                self.config.get("quota", {}).get("last_reported_remaining_quota")
                - self.client.quota_remaining
                if self.config.get("quota", {}).get("last_reported_remaining_quota") is not None
                and self.client.quota_remaining is not None
                else None
            ),
            "combined_model_query_support": {
                "active": True,
                "mds": True,
                "incentives": True,
                "verified_with": "Jeep Wrangler multi-identifier production query",
            },
            "validation": {
                "active_inventory_definition": "active-search num_found",
                "mds_inventory_definition": "MDS total_active_cars_for_ymmt",
                "implied_mds_definition": "active_search_inventory / (sold_last_45_days / 45)",
                "raw_mds_preserved": True,
                "unresolved_data_quality_issues": unresolved,
            },
            "rows": {
                "nameplate_metrics": len(nameplate_rows),
                "powertrain_metrics": len(powertrain_rows),
                "manufacturer_incentives": len(incentive_rows),
            },
        }
        (self.output_dir / "collection_manifest.json").write_text(_json_value(manifest), encoding="utf-8")
        return manifest


def write_csv(path: Path, columns: list[str], rows: Iterable[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({column: row.get(column, "") for column in columns})


def load_config(path: Path) -> dict[str, Any]:
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def load_env_file(path: Path = Path(".env")) -> None:
    """Load simple KEY=VALUE entries without overwriting the shell environment."""
    if not path.exists():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip("\"'")
        if key:
            os.environ.setdefault(key, value)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path("config/targets.json"))
    parser.add_argument("--output", type=Path, default=Path("output"))
    parser.add_argument("--cache-dir", type=Path, default=None)
    parser.add_argument("--log", type=Path, default=Path("logs/marketcheck_requests.jsonl"))
    parser.add_argument("--max-calls", type=int, default=None)
    parser.add_argument("--dry-run", action="store_true", help="validate configuration without API calls")
    args = parser.parse_args(argv)

    load_env_file()
    config = load_config(args.config)
    if args.dry_run:
        print(json.dumps({"targets": len(config["targets"]), "config": str(args.config)}, indent=2))
        return 0

    api_key = os.environ.get("MARKETCHECK_API_KEY")
    if not api_key:
        print("MARKETCHECK_API_KEY is required", file=sys.stderr)
        return 2
    quota = config.get("quota", {})
    environment, configured_base_url = resolve_environment(
        os.environ.get("MARKETCHECK_ENV", "sandbox"),
        os.environ.get("MARKETCHECK_BASE_URL"),
    )
    cache_dir = args.cache_dir
    if cache_dir is None:
        if environment == "production":
            existing = sorted(Path(".cache").glob("marketcheck-production*"))
            cache_dir = existing[-1] if existing else Path(".cache/marketcheck-production")
        else:
            cache_dir = Path(".cache/marketcheck-sandbox")
    try:
        client = MarketCheckClient(
            api_key=api_key,
            cache_dir=cache_dir,
            log_path=args.log,
            base_url=configured_base_url,
            environment=environment,
            max_calls=(
                args.max_calls
                if args.max_calls is not None
                else int(quota.get("monthly_call_budget", 400))
            ),
            reserve_calls=int(quota.get("reserve_calls", 100)),
            reuse_legacy_cache=(environment == "production" and "production" in cache_dir.name.lower()),
        )
    except ValueError as error:
        print(f"invalid MarketCheck environment configuration: {error}", file=sys.stderr)
        return 2
    try:
        manifest = Extractor(client, config, args.output).run()
    except QuotaExceeded as error:
        print(f"collection stopped safely: {error}", file=sys.stderr)
        return 3
    except RuntimeError as error:
        print(f"collection failed: {error}", file=sys.stderr)
        return 1
    print(json.dumps(manifest, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

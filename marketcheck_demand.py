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
    "active_inventory",
    "sold_last_45_days",
    "mds_days",
    "implied_daily_sales",
    "implied_monthly_sales",
    "average_msrp",
    "average_listing_price",
    "implied_discount_pct",
    "price_observation_count",
    "msrp_observation_count",
    "quality_flag",
]

POWERTRAIN_COLUMNS = ["brand", "nameplate", "powertrain_family"] + [
    column for column in NAMEPLATE_COLUMNS if column not in {"brand", "nameplate"}
]

INCENTIVE_COLUMNS = [
    "brand",
    "nameplate",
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


def request_hash(path: str, params: dict[str, Any]) -> str:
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
        self.network_calls = 0
        self.quota_remaining: int | None = None
        self._last_request_at = 0.0
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)

    def _log(self, event: dict[str, Any]) -> None:
        with self.log_path.open("a", encoding="utf-8") as handle:
            handle.write(_json_value({"logged_at": time.time(), **event}) + "\n")

    def request(self, path: str, params: dict[str, Any]) -> tuple[dict[str, Any], str]:
        digest = request_hash(path, params)
        cache_path = self.cache_dir / f"{digest}.json"
        if cache_path.exists():
            with cache_path.open(encoding="utf-8") as handle:
                payload = json.load(handle)
            self._log({"event": "cache_hit", "path": path, "request_hash": digest})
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
    min_active: int,
    min_price: int,
    min_msrp: int,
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
    return ";".join(flags) if flags else "OK"


class Extractor:
    def __init__(self, client: MarketCheckClient, config: dict[str, Any], output_dir: Path) -> None:
        self.client = client
        self.config = config
        self.output_dir = output_dir
        quality = config.get("quality", {})
        self.min_active = int(quality.get("min_active_inventory", 30))
        self.min_price = int(quality.get("min_price_count", 30))
        self.min_msrp = int(quality.get("min_msrp_count", 30))
        quota = config.get("quota", {})
        self.incentive_max_pages = int(quota.get("incentive_max_pages", 10))

    @staticmethod
    def _base_params(target: dict[str, Any]) -> dict[str, Any]:
        return {
            "country": "us",
            "car_type": "new",
            "make": target["resolved_make"],
            "model": target["resolved_model"],
        }

    def _resolve_target(self, configured: dict[str, Any]) -> dict[str, Any]:
        """Resolve configured aliases against active inventory when possible.

        A discontinued nameplate can legitimately have no active rows. In that
        case the first configured candidate is retained so downstream calls
        produce explicit no-current-inventory results.
        """
        target = dict(configured)
        makes = target.get("make_candidates", [target["brand"]])
        models = target.get("model_candidates", [target["nameplate"]])
        target["resolved_make"] = makes[0]
        target["resolved_model"] = models[0]
        target["resolution_status"] = "fallback_no_active_match"

        for make in makes:
            for model in models:
                response, _ = self.client.request(
                    ACTIVE_PATH,
                    {
                        "country": "us",
                        "car_type": "new",
                        "make": make,
                        "model": model,
                        "dedup": "true",
                        "rows": "0",
                        "stats": "price,msrp",
                    },
                )
                if int(_number(response.get("num_found")) or 0) > 0:
                    target["resolved_make"] = make
                    target["resolved_model"] = model
                    target["resolution_status"] = "active_match"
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
        active, _ = self.client.request(ACTIVE_PATH, active_params)
        mds, _ = self.client.request(MDS_PATH, {**params, "debug": "true"})

        price_stats = active.get("stats", {}).get("price", {})
        msrp_stats = active.get("stats", {}).get("msrp", {})
        active_inventory = _number(mds.get("total_active_cars_for_ymmt"))
        if active_inventory is None:
            active_inventory = _number(active.get("num_found"))
        sold_45 = _number(mds.get("total_cars_sold_in_last_45_days"))
        mds_days = _number(mds.get("mds"))

        daily = None
        monthly = None
        if active_inventory is not None and mds_days not in (None, 0):
            daily = active_inventory / float(mds_days)
            monthly = daily * 30

        average_msrp = _number(msrp_stats.get("mean"))
        average_price = _number(price_stats.get("mean"))
        discount = None
        if average_msrp not in (None, 0) and average_price is not None:
            discount = (average_msrp - average_price) / float(average_msrp) * 100

        row: dict[str, Any] = {
            "brand": target["brand"],
            "nameplate": target["nameplate"],
            "active_inventory": active_inventory,
            "sold_last_45_days": sold_45,
            "mds_days": mds_days,
            "implied_daily_sales": daily,
            "implied_monthly_sales": monthly,
            "average_msrp": average_msrp,
            "average_listing_price": average_price,
            "implied_discount_pct": discount,
            "price_observation_count": _number(price_stats.get("count")),
            "msrp_observation_count": _number(msrp_stats.get("count")),
            "quality_flag": _quality_flags(
                int(active_inventory) if active_inventory is not None else None,
                _number(price_stats.get("count")),
                _number(msrp_stats.get("count")),
                mds_days,
                self.min_active,
                self.min_price,
                self.min_msrp,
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
        response, _ = self.client.request(ACTIVE_PATH, params)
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
            response, _ = self.client.request(
                INCENTIVE_PATH,
                {
                    "country": "us",
                    "make": target["resolved_make"],
                    "model": target["resolved_model"],
                    "rows": "10",
                    "start": str(start),
                },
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

        nameplate_rows = []
        powertrain_rows = []
        incentive_rows = []
        powertrain_names = set(self.config.get("powertrain", {}).get("enabled_nameplates", []))
        manifest_targets = []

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
                    "resolution_status": target["resolution_status"],
                }
            )

        self.output_dir.mkdir(parents=True, exist_ok=True)
        write_csv(self.output_dir / "current_nameplate_metrics.csv", NAMEPLATE_COLUMNS, nameplate_rows)
        write_csv(self.output_dir / "current_powertrain_metrics.csv", POWERTRAIN_COLUMNS, powertrain_rows)
        write_csv(self.output_dir / "current_manufacturer_incentives.csv", INCENTIVE_COLUMNS, incentive_rows)
        manifest = {
            "environment": self.client.environment,
            "base_url": self.client.base_url,
            "targets": manifest_targets,
            "network_calls": self.client.network_calls,
            "quota_remaining": self.client.quota_remaining,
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
    parser.add_argument("--cache-dir", type=Path, default=Path(".cache/marketcheck"))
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
    try:
        client = MarketCheckClient(
            api_key=api_key,
            cache_dir=args.cache_dir,
            log_path=args.log,
            base_url=configured_base_url,
            environment=environment,
            max_calls=args.max_calls or int(quota.get("monthly_call_budget", 400)),
            reserve_calls=int(quota.get("reserve_calls", 100)),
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

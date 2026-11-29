# MarketCheck Stellantis Demand Extractor

This repository contains a current-state US-national MarketCheck extractor for
the 18 nameplates in `config/targets.json`.

## Outputs

The CLI writes:

- `current_nameplate_metrics.csv` — all 18 nameplates.
- `current_powertrain_metrics.csv` — engine-family cuts for the three Stellantis nameplates.
- `current_manufacturer_incentives.csv` — compact OEM incentive rows.
- `collection_manifest.json` — canonical mappings and run counts.

Raw API responses are cached under `.cache/marketcheck/`; request metadata is
written to `logs/marketcheck_requests.jsonl`. These paths should not be
committed or shared because the cache may contain response payloads.

## Run

Copy `.env.example` to `.env` and add your sandbox API key, or export the
variables in your shell. The real `.env` file is gitignored. The default is the
MarketCheck sandbox, so the first run cannot accidentally consume production
quota.

```sh
cp .env.example .env
# edit .env and set MARKETCHECK_API_KEY
python3 marketcheck_demand.py --dry-run
python3 marketcheck_demand.py
```

The sandbox host is `api.sandbox.marketcheck.com` and accepts only `mc_test_`
keys. It uses sample data, not live market values, and has a separate sandbox
quota. To collect live data, set `MARKETCHECK_ENV=production` and use a
production key beginning with `mc_live_`; the code rejects a sandbox key on the
production environment.

Useful overrides:

```sh
python3 marketcheck_demand.py \
  --config config/targets.json \
  --output output \
  --cache-dir .cache/marketcheck \
  --log logs/marketcheck_requests.jsonl \
  --max-calls 400
```

The client uses the documented MarketCheck endpoints for active inventory,
Market Days Supply, and OEM incentives. It honors rate limits, retries
transient failures, respects a 100-call reserve, and never writes the API key
to logs or cache keys.

## Tests

```sh
python3 -m unittest discover -s tests -v
```

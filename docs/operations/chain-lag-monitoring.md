# DEV chain lag monitoring

Rollout prerequisites: this documentation is part 1 of a stack. The probe and deployment files are provided by [PR #197](https://github.com/KASPACOM/Markets-indexer/pull/197), and regression tests by [PR #198](https://github.com/KASPACOM/Markets-indexer/pull/198). Installation and qualification below require both implementations in the checkout. Alert activation also requires [Argo PR #557](https://github.com/KASPACOM/argo-cd/pull/557).

`sourceAgeSeconds` measures the time since a node validation. It does not measure chain lag. The read-only `scripts/hetzner/chain_lag.py` probe compares canonical and published checkpoint block timestamps with the TN10 source database's latest accepted block timestamp. It also exports the score distance from the synced node head. The source database must be synced, within 100 score steps of the node, and have accepted a block within 60 seconds; otherwise measurement fails explicitly.

The probe reads PostgreSQL through local Docker/psql in a read-only repeatable-read transaction with a three-second statement timeout and one-second lock timeout. It requires no new database credentials and makes no service-control decisions. A failed sample atomically replaces previous values with `markets_lag_probe_success 0`; a stopped probe is detected from its checked-at timestamp. It never substitutes zero lag for unknown lag.

Install the script at `/opt/markets-indexer/scripts/hetzner/chain_lag.py` and the `deploy/hetzner/markets-chain-lag.*` service/timer files in `/etc/systemd/system/`. Enable `markets-chain-lag.timer`. Add this exact nginx location to the existing Markets server and validate with `nginx -t` before reloading:

```nginx
location = /chain-metrics {
    default_type text/plain;
    alias /run/markets-chain-lag.prom;
    add_header Cache-Control "no-store";
}
```

Argo's `markets-hetzner-monitoring/chain-lag-scrape.yaml` scrapes this endpoint. `MarketsV2ChainLagHigh` fires when ingestion or serving exceeds five minutes for two minutes, independently of checkpoint advancement and recent source checks. `MarketsV2ChainLagWarning` covers one to five minutes for five minutes. `MarketsV2ChainLagMeasurementUnavailable` covers a failed, missing or stopped probe. Critical lag and probe alerts use the existing email/Telegram receiver, in a separate alert group.

To qualify, run `python3 -m unittest discover -s scripts/hetzner -p test_chain_lag.py`, then run the script with a temporary metrics path on the host. Confirm live sample age and compare both stages before enabling the timer. Verify Prometheus targets, rule state and Alertmanager routing after Argo sync. No synthetic production alert is required: promtool fixtures exercise a four-hour lag with advancing checkpoints and fresh source checks.

Rollback: remove the new scrape/rules through Argo, stop/disable only `markets-chain-lag.timer`, and remove its nginx location after validation. Do not stop or restart ingestion, publication, storage protection or API services.

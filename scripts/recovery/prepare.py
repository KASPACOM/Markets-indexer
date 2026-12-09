#!/usr/bin/env python3
"""Prepare bounded, inspectable replay fixtures for an ISOLATED rehearsal only.

This verifies file integrity and structural consistency. It does not certify
node acceptance, complete state, or authorize loading these fixtures into V2.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re

HEX = re.compile(r"[0-9a-f]{64}\Z")
MAX_BYTES = 32 * 1024 * 1024
LIMITS = {"transactions": 128, "currentOutputs": 4096,
          "searchedAddresses": 512, "missingTransactions": 128, "lookupFailures": 128}
COVERAGE = {"currentStateComplete": False, "historyComplete": False,
            "atomicSnapshot": False, "liveImportAllowed": False}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate(bundle):
    require(bundle.get("format") == "kcc20-recovery-candidates/1", "unknown bundle format")
    require(bundle.get("network") == "testnet-10", "TN10 only")
    require(isinstance(bundle.get("tokenId"), str) and HEX.fullmatch(bundle["tokenId"]), "invalid token ID")
    require(isinstance(bundle.get("coverage"), dict) and set(bundle["coverage"]) == set(COVERAGE) and all(v is False for v in bundle["coverage"].values()), "candidate coverage must remain incomplete")
    for key, limit in LIMITS.items():
        require(isinstance(bundle.get(key), list) and len(bundle[key]) <= limit, f"invalid {key} budget")
    require(bundle["tokenId"] in bundle.get("covenantIds", []), "missing requested token")
    require(all(isinstance(x, str) and HEX.fullmatch(x) for x in bundle["covenantIds"]), "invalid covenant ID")
    ids, rest = set(), {}
    for row in bundle["transactions"]:
        txid = row.get("txid")
        require(isinstance(txid, str) and HEX.fullmatch(txid) and txid not in ids, "invalid or duplicate transaction ID")
        ids.add(txid)
        require("rest" in row or "safeJson" in row, "transaction has no evidence")
        if "safeJson" in row:
            require(isinstance(row["safeJson"], str) and len(row["safeJson"]) <= 2 * 1024 * 1024, "invalid signed bytes")
            signed = json.loads(row["safeJson"])
            require(signed.get("id") == txid, "signed transaction label mismatch")
        if "rest" not in row:
            continue  # Never manufacture block/acceptance data for stored bytes.
        tx = row["rest"]
        require(tx.get("transaction_id") == txid and tx.get("is_accepted") is True, "REST identity/acceptance mismatch")
        require(isinstance(tx.get("accepting_block_hash"), str) and HEX.fullmatch(tx["accepting_block_hash"]), "missing acceptance hash")
        require(type(tx.get("accepting_block_blue_score")) is int and tx["accepting_block_blue_score"] >= 0, "missing acceptance score")
        require(isinstance(tx.get("inputs"), list) and isinstance(tx.get("outputs"), list), "missing transaction body")
        require(len(tx["inputs"]) <= 4096 and len(tx["outputs"]) <= 4096, "transaction shape budget")
        for i, output in enumerate(tx["outputs"]):
            require(output.get("index") == i, "output indices must be contiguous")
            require(isinstance(output.get("script_public_key"), str) and len(output["script_public_key"]) <= 1024 * 1024, "invalid output script")
            bytes.fromhex(output["script_public_key"])
        rest[txid] = tx
    observed = set()
    for output in bundle["currentOutputs"]:
        point = output.get("outpoint", {})
        txid, index = point.get("transactionId"), point.get("index")
        require(isinstance(txid, str) and HEX.fullmatch(txid) and type(index) is int and index >= 0, "invalid outpoint")
        require((txid, index) not in observed, "duplicate current outpoint")
        observed.add((txid, index))
        require(output.get("address") in bundle["searchedAddresses"], "unsearched output address")
        spk = output.get("scriptPublicKey", {})
        require(type(spk.get("version")) is int and isinstance(spk.get("script"), str), "missing UTXO script")
        bytes.fromhex(spk["script"])
        require(isinstance(output.get("amount"), str) and output["amount"].isdigit(), "invalid UTXO amount")
        if txid in rest:
            require(index < len(rest[txid]["outputs"]), "UTXO absent from transaction")
            origin = rest[txid]["outputs"][index]
            require(origin["script_public_key"] == spk["script"] and str(origin["amount"]) == output["amount"], "UTXO disagrees with transaction")
    # Topological order preserves all known dependencies, including same-block
    # spends. This is a decoder rehearsal, not a canonical accepted-chain replay.
    pending = dict(rest)
    ordered = []
    while pending:
        eligible = [tx for tx in pending.values() if all(
            item.get("previous_outpoint_hash") not in pending for item in tx["inputs"])]
        require(eligible, "cyclic transaction ancestry")
        eligible.sort(key=lambda tx: (tx["accepting_block_blue_score"], tx["transaction_id"]))
        for tx in eligible:
            ordered.append(tx)
            del pending[tx["transaction_id"]]
    return ordered


def prepare(source, destination, expected_sha256):
    with source.open("rb") as stream:
        raw = stream.read(MAX_BYTES + 1)
    require(len(raw) <= MAX_BYTES, "bundle byte budget exceeded")
    digest = hashlib.sha256(raw).hexdigest()
    require(digest == expected_sha256, "bundle checksum mismatch")
    bundle = json.loads(raw)
    ordered = validate(bundle)
    require(ordered, "no accepted REST transactions to rehearse")
    destination.mkdir(mode=0o700)  # Existing output is never overwritten.
    fixtures = destination / "fixtures"
    fixtures.mkdir()
    files = {}
    for number, tx in enumerate(ordered):
        name = f"{number:04d}-{tx['transaction_id']}.json"
        content = (json.dumps(tx, sort_keys=True, separators=(",", ":")) + "\n").encode()
        (fixtures / name).write_bytes(content)
        files[name] = hashlib.sha256(content).hexdigest()
    observations = (json.dumps(bundle["currentOutputs"], sort_keys=True) + "\n").encode()
    (destination / "observations.json").write_bytes(observations)
    report = {"format": "kcc20-recovery-rehearsal/1", "bundleSha256": digest,
              "tokenId": bundle["tokenId"], "coverage": COVERAGE,
              "acceptedTransactionFixtures": len(ordered),
              "storedWithoutRestAcceptance": sum("rest" not in tx for tx in bundle["transactions"]),
              "observedCurrentOutputs": len(bundle["currentOutputs"]),
              "missingTransactions": bundle["missingTransactions"],
              "lookupFailures": bundle["lookupFailures"],
              "observationsSha256": hashlib.sha256(observations).hexdigest(), "files": files}
    (destination / "manifest.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--sha256", required=True)
    args = parser.parse_args()
    print(json.dumps(prepare(args.bundle, args.destination, args.sha256), indent=2))

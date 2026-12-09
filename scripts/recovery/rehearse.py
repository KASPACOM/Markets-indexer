#!/usr/bin/env python3
"""Replay collected REST evidence in disposable containers with no live access."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import time
import uuid

MAX_BYTES = 32 * 1024 * 1024


def bounded_read(path):
    with path.open("rb") as stream:
        raw = stream.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError("rehearsal file byte budget exceeded")
    return raw


def compare_outputs(replayed, observed):
    current = {(x["txid"], x["vout"]): x for x in replayed}
    seen = {(x["outpoint"]["transactionId"], x["outpoint"]["index"]): x for x in observed}
    shared = current.keys() & seen.keys()
    mismatches = [list(key) for key in sorted(shared)
                  if current[key]["script"] != seen[key]["scriptPublicKey"]["script"]
                  or current[key]["amount"] != seen[key]["amount"]]
    return {"complete": False, "matchedObservedOutputs": len(shared) - len(mismatches),
            "observedMissingFromReplay": [list(x) for x in sorted(seen.keys() - current.keys())],
            "replayOutputsNotObserved": [list(x) for x in sorted(current.keys() - seen.keys())],
            "mismatches": mismatches}


def cleanup_resources(api, pg, network):
    results = []
    for args in [("docker", "rm", "-f", "-v", api),
                 ("docker", "rm", "-f", "-v", pg),
                 ("docker", "network", "rm", network)]:
        try:
            result = command(*args, check=False)
            results.append({"resource": args[-1], "removed": result.returncode == 0,
                            "error": result.stderr[:500] if result.returncode else None})
        except Exception as error:
            results.append({"resource": args[-1], "removed": False, "error": str(error)[:500]})
    return results


def command(*args, check=True):
    result = subprocess.run(args, text=True, capture_output=True, timeout=30)
    if check and result.returncode:
        raise RuntimeError(f"{args[0]} failed: {result.stderr[:500]}")
    return result


def rehearse(directory, api_image, postgres_image, output):
    for image in [api_image, postgres_image]:
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", image):
            raise ValueError("pin local images by full content ID")
    manifest = json.loads(bounded_read(directory / "manifest.json"))
    if manifest.get("coverage", {}).get("liveImportAllowed") is not False:
        raise ValueError("not an isolated candidate rehearsal")
    if output.exists():
        raise ValueError("report already exists")
    fixtures = (directory / "fixtures").resolve()
    expected = manifest["files"]
    if set(expected) != {p.name for p in fixtures.iterdir()}:
        raise ValueError("fixture inventory mismatch")
    if not 0 < len(expected) <= 128:
        raise ValueError("fixture count budget exceeded")
    total_bytes = 0
    for name, digest in expected.items():
        if not re.fullmatch(r"[0-9]{4}-[0-9a-f]{64}\.json", name):
            raise ValueError("invalid fixture name")
        path = fixtures / name
        if path.is_symlink():
            raise ValueError("fixture symlink rejected")
        raw = bounded_read(path)
        total_bytes += len(raw)
        if total_bytes > MAX_BYTES:
            raise ValueError("fixture byte budget exceeded")
        if hashlib.sha256(raw).hexdigest() != digest:
            raise ValueError("fixture checksum mismatch")
    observation_bytes = bounded_read(directory / "observations.json")
    if hashlib.sha256(observation_bytes).hexdigest() != manifest["observationsSha256"]:
        raise ValueError("observation checksum mismatch")
    observations = json.loads(observation_bytes)
    token = manifest["tokenId"]
    if not re.fullmatch(r"[0-9a-f]{64}", token):
        raise ValueError("invalid token ID")
    name = "kcom-rehearsal-" + uuid.uuid4().hex[:12]
    pg, api = name + "-pg", name + "-api"
    report = {"format":"kcc20-decoder-rehearsal/1", "manifest":manifest,
              "apiImage":api_image,"postgresImage":postgres_image,
              "liveImportAllowed":False,"network":name}
    try:
        # Internal Docker network, no host network and no published ports. The
        # database is RAM-backed. Neither service receives source credentials.
        command("docker","network","create","--internal",name)
        command("docker","run","-d","--name",pg,"--network",name,"--network-alias","db",
                "--memory","1g","--cpus","2","--pids-limit","128",
                "--tmpfs","/var/lib/postgresql/data:rw,size=1073741824",
                "-e","POSTGRES_USER=rehearsal","-e","POSTGRES_DB=rehearsal",
                "-e","POSTGRES_HOST_AUTH_METHOD=trust",postgres_image)
        for _ in range(60):
            if command("docker","exec",pg,"pg_isready","-U","rehearsal",check=False).returncode == 0:
                break
            time.sleep(1)
        else:
            raise RuntimeError("isolated PostgreSQL did not start")
        command("docker","run","-d","--name",api,"--network",name,"--network-alias","api",
                "--read-only","--cap-drop","ALL","--security-opt","no-new-privileges",
                "--memory","2g","--cpus","2","--pids-limit","256",
                "--mount",f"type=bind,src={fixtures},dst=/fixtures,readonly",
                "-e","DATABASE_URL=postgresql://rehearsal@db/rehearsal",
                "-e","RUST_LOG=info","--entrypoint","covenant-tools-api",api_image,
                "--migrate","--fixture-dir","/fixtures","--bind","0.0.0.0:8082")

        def http(route):
            # Routes are fixed below and the token is validated hex. No host
            # port is exposed, even temporarily.
            request = f"exec 3<>/dev/tcp/api/8082; printf 'GET {route} HTTP/1.0\\r\\nHost: api\\r\\n\\r\\n' >&3; cat <&3"
            return command("docker","exec",pg,"bash","-c",request,check=False)

        ready = False
        for _ in range(120):
            if command("docker","inspect",api,"--format","{{.State.Running}}").stdout.strip() != "true":
                break
            response = http("/livez")
            if response.stdout.startswith("HTTP/1.0 200") or response.stdout.startswith("HTTP/1.1 200"):
                ready = True
                break
            time.sleep(1)
        report["fixtureReplayCompleted"] = ready
        logs = command("docker","logs","--tail","300",api,check=False)
        report["apiLogs"] = {"stdout": logs.stdout, "stderr": logs.stderr}
        queries = {
            "counts": "SELECT json_build_object('covenants',(SELECT count(*) FROM covenants),'utxos',(SELECT count(*) FROM covenant_utxos),'holders',(SELECT count(*) FROM kcc20_holders),'pending',(SELECT count(*) FROM indexer_deferred_decodes WHERE status='pending'));",
            "covenants": "SELECT COALESCE(json_agg(json_build_object('id',encode(covenant_id,'hex'),'template',template_name,'classification',classification_status)),'[]') FROM covenants;",
            "holders": "SELECT COALESCE(json_agg(json_build_object('token',encode(covenant_id,'hex'),'owner',encode(owner_identifier,'hex'),'amount',amount_total::text)),'[]') FROM kcc20_holders;",
        }
        queries["activeOutputs"] = "SELECT COALESCE(json_agg(json_build_object('txid',encode(txid,'hex'),'vout',vout,'script',encode(script_pubkey,'hex'),'amount',amount_sompi::text)),'[]') FROM covenant_utxos WHERE status='active';"
        for key, query in queries.items():
            result = command("docker","exec",pg,"psql","-U","rehearsal","-d","rehearsal","-Atc",query,check=False)
            report[key] = json.loads(result.stdout) if result.returncode == 0 else {"queryError":result.stderr[:500]}
        if isinstance(report["activeOutputs"], list):
            report["observationComparison"] = compare_outputs(report["activeOutputs"], observations)
        if ready:
            report["apiResponses"] = {route:http(route).stdout for route in [
                f"/covenants/{token}", f"/kcc20/fee-markets/by-canonical/{token}", "/kcc20/discovery?limit=5"]}
        report["checksPassed"] = (ready
            and all(not isinstance(report[key], dict) or "queryError" not in report[key] for key in queries)
            and not report.get("observationComparison", {}).get("mismatches", ["comparison missing"])
            and all(response.startswith(("HTTP/1.0 200 ", "HTTP/1.1 200 "))
                    for response in report.get("apiResponses", {}).values()))
    except Exception as error:
        report["error"] = str(error)[:1000]
        raise
    finally:
        report["cleanup"] = cleanup_resources(api, pg, name)
        report["cleanupSucceeded"] = all(x["removed"] for x in report["cleanup"])
        output.write_text(json.dumps(report,indent=2)+"\n")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory",type=Path)
    parser.add_argument("output",type=Path)
    parser.add_argument("--api-image",required=True)
    parser.add_argument("--postgres-image",required=True)
    args = parser.parse_args()
    result = rehearse(args.directory,args.api_image,args.postgres_image,args.output)
    print(json.dumps({key:result.get(key) for key in ["fixtureReplayCompleted","checksPassed","counts","cleanupSucceeded"]}))
    if not result.get("checksPassed") or not result["cleanupSucceeded"]:
        raise SystemExit(1)

#!/usr/bin/env bash
set -euo pipefail
python3 scripts/ci/verify_import.py
python3 -m unittest discover -s scripts/tests -p test_import_boundary.py -v
python3 scripts/shadow-v2/test_coordination.py
python3 scripts/shadow-v2/test_snapshot.py
python3 scripts/shadow-v2/test_split_snapshot.py
python3 scripts/shadow-v2/test_recovery_bank_seed.py
python3 scripts/shadow-v2/test_identity_pending_count.py
python3 scripts/hetzner/test_retire_undo.py
python3 scripts/shadow-v2/test_archive.py
python3 scripts/shadow-v2/test_database_safety.py

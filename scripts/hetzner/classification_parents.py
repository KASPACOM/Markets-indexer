"""Bounded retained-parent inspection for the read-only classification report."""
import copy
import re
import time

HASH = re.compile(r'^[0-9a-fA-F]{64}$')
PLAIN_SCRIPT = re.compile(r'^(?:0000)?(20[0-9a-f]{64}ac)$', re.IGNORECASE)


def comparable_script(value):
    # Strip version zero only for the supported plain-script shape.
    match = PLAIN_SCRIPT.fullmatch(value) if isinstance(value, str) else None
    return match.group(1).lower() if match else value


def outpoint(item):
    if not isinstance(item, dict):
        return None
    txid, index = item.get('previous_outpoint_hash'), item.get('previous_outpoint_index')
    if (not isinstance(txid, str) or not HASH.fullmatch(txid)
            or type(index) not in (str, int)
            or not re.fullmatch(r'0|[1-9][0-9]{0,9}', str(index))
            or int(index) > 2147483647):
        return None
    return txid.lower(), int(index)


class Parents:
    def __init__(self, connection, max_lookups=64, deadline=None):
        self.connection = connection
        self.deadline = deadline
        self.remaining = max_lookups
        self.lookups = self.loaded_bytes = self.resolved = 0

    def hydrate(self, body, child, byte_budget, body_limit):
        """Return a private copy and a reason; never mutate stored evidence."""
        hydrated = copy.deepcopy(body)
        inputs = hydrated.get('inputs')
        if not isinstance(inputs, list) or len(inputs) > 64:
            return hydrated, 'parent_input_limit'
        for item in inputs:
            if self.deadline is not None and time.monotonic() >= self.deadline:
                return hydrated, 'parent_time_budget'
            identity = outpoint(item)
            if identity is None:
                return hydrated, 'invalid_parent_outpoint'
            if self.remaining == 0:
                return hydrated, 'parent_lookup_budget'
            self.remaining -= 1
            self.lookups += 1
            txid, index = identity
            # Use the existing accepted-tx index; do not scan JSON or fetch RPC.
            row = self.connection.execute("WITH receipt AS MATERIALIZED (SELECT plan_id,cursor,block_hash FROM shadow_v2.acceptance_events WHERE kind='accepted' AND txid=%s AND (plan_id,cursor)<(%s,%s) ORDER BY plan_id DESC,cursor DESC LIMIT 1) SELECT a.plan_id,a.cursor,a.block_hash,octet_length(s.evidence::text),p.status,EXISTS(SELECT 1 FROM shadow_v2.acceptance_events r WHERE r.kind='removed' AND r.block_hash=a.block_hash AND (r.plan_id,r.cursor)>(a.plan_id,a.cursor)) FROM receipt a JOIN shadow_v2.steps s ON s.plan_id=a.plan_id AND s.ordinal=a.cursor AND s.kind='apply' JOIN shadow_v2.plans p ON p.id=a.plan_id", (bytes.fromhex(txid), *child)).fetchone()
            if row is None:
                return hydrated, 'parent_not_retained'
            plan, cursor, block, size, status, removed = row
            if status != 'completed' or removed:
                return hydrated, 'parent_acceptance_not_current'
            if size > body_limit or size > byte_budget:
                return hydrated, 'parent_byte_budget'
            parent = self.connection.execute('SELECT evidence FROM shadow_v2.steps WHERE plan_id=%s AND ordinal=%s', (plan, cursor)).fetchone()[0]
            self.loaded_bytes += size
            byte_budget -= size
            if (not isinstance(parent, dict) or not isinstance(parent.get('transaction_id'), str)
                    or parent['transaction_id'].lower() != txid
                    or not isinstance(parent.get('accepting_block_hash'), str)
                    or parent['accepting_block_hash'].lower() != bytes(block).hex()
                    or parent.get('is_accepted') is not True):
                return hydrated, 'parent_receipt_mismatch'
            outputs = parent.get('outputs')
            if not isinstance(outputs, list) or index >= len(outputs):
                return hydrated, 'parent_output_missing'
            output = outputs[index]
            if not isinstance(output, dict) or str(output.get('index')) != str(index):
                return hydrated, 'parent_output_index_mismatch'
            if output.get('covenant') is not None or output.get('covenant_id') is not None:
                return hydrated, 'parent_contract_binding'
            script = output.get('script_public_key')
            if not isinstance(script, str) or not script:
                return hydrated, 'parent_script_missing'
            supplied = item.get('previous_outpoint_script')
            if supplied is not None and comparable_script(supplied) != comparable_script(script):
                return hydrated, 'parent_script_conflict'
            item['previous_outpoint_script'] = comparable_script(script)
            self.resolved += 1
        return hydrated, None

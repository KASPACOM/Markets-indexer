import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, MagicMock
import chain_lag as lag
import node_head


class ChainLag(unittest.TestCase):
    def source(self):
        return {'hash': 'ab'*32, 'score': 200000, 'timestamp_ms': 20000000}

    def checkpoints(self):
        return {'ingestion_score': 100000, 'ingestion_ms': 5600000,
                'serving_score': 99900, 'serving_ms': 5590000,
                'retained_bytes': 90, 'max_retained_bytes': 100}

    def test_direct_node_observation_measures_advancing_but_delayed_checkpoints(self):
        result = lag.observations(self.checkpoints(), self.source(), 20000)
        self.assertIn('markets_chain_lag_seconds{stage="ingestion"} 14400.0', result)
        self.assertIn('markets_chain_lag_seconds{stage="serving"} 14410.0', result)
        c = self.checkpoints(); c.update(ingestion_ms=19999000)
        self.assertIn('markets_chain_lag_seconds{stage="ingestion"} 1.0', lag.observations(c, self.source(), 20000))

    def test_stale_node_and_invalid_checkpoints_fail_closed(self):
        for value in (None, float('nan'), 0, True, 21000000):
            c = self.checkpoints(); c['serving_ms'] = value
            with self.assertRaises(ValueError): lag.observations(c, self.source(), 20000)
        with self.assertRaises(ValueError): lag.observations(self.checkpoints(), self.source(), 21000)
        c=self.checkpoints();c['serving_score']=200001
        with self.assertRaises(ValueError): lag.observations(c,self.source(),20000)

    def test_invalid_budget_accounting_is_not_exported(self):
        for used, maximum in [(-1, 100), (101, 100), (1, 0), (True, 100), (0, None)]:
            with self.assertRaises(ValueError): lag.capacity_metrics({'retained_bytes': used, 'max_retained_bytes': maximum}, 1)
        self.assertIn('shadow_retained_evidence_bytes 0', lag.capacity_metrics({'retained_bytes': 0, 'max_retained_bytes': 100}, 1))

    def run_probe(self, observation=None, checkpoint_error=None):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'metrics'; path.write_text('markets_lag_probe_success 1\nmarkets_chain_lag_seconds 0\n')
            with patch('sys.argv', ['probe', '--metrics-file', str(path)]), patch.object(lag.time, 'time', return_value=20000), \
                 patch.object(lag, 'collect_checkpoints', return_value=self.checkpoints(), side_effect=checkpoint_error), \
                 patch.object(lag, 'observe', return_value=self.source(), side_effect=observation):
                result = lag.main()
            self.assertEqual(list(Path(folder).iterdir()), [path])
            return result, path.read_text()

    def test_node_failure_preserves_fresh_capacity_and_invalidates_old_lag(self):
        status, text = self.run_probe(TimeoutError())
        self.assertEqual(status, 1)
        self.assertIn('markets_lag_probe_success 0', text)
        self.assertNotIn('markets_chain_lag_seconds', text)
        self.assertIn('shadow_retained_evidence_bytes 90', text)
        self.assertIn('markets_capacity_probe_checked_at_seconds 20000', text)

    def test_db_failure_does_not_export_stale_or_zero_capacity(self):
        status, text = self.run_probe(checkpoint_error=ValueError())
        self.assertEqual(status, 1)
        self.assertNotIn('shadow_retained_evidence_bytes', text)

    def test_success_exports_both_checkpoints_without_rest_health(self):
        status, text = self.run_probe()
        self.assertEqual(status, 0)
        self.assertIn('markets_lag_probe_success 1', text)
        self.assertIn('stage="ingestion"', text)
        self.assertIn('stage="serving"', text)

    def test_interruption_after_db_read_leaves_capacity_but_no_stale_success(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'metrics'
            with patch('sys.argv', ['probe', '--metrics-file', str(path)]), \
                 patch.object(lag, 'collect_checkpoints', return_value=self.checkpoints()), \
                 patch.object(lag, 'observe', side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt): lag.main()
            self.assertIn('markets_lag_probe_success 0', path.read_text())
            self.assertIn('shadow_retained_evidence_bytes 90', path.read_text())
            self.assertNotIn('markets_chain_lag_seconds', path.read_text())


class NodeHead(unittest.TestCase):
    def replies(self):
        return [{'id': 1, 'method': 'getInfo', 'params': {'isSynced': True}},
                {'id': 2, 'method': 'getBlockDagInfo', 'params': {'network': 'testnet-10', 'sink': 'ab'*32}},
                {'id': 3, 'method': 'getBlock', 'params': {'block': {'header': {'hash': 'ab'*32, 'blueScore': 123, 'timestamp': 123000}}}}]

    def observe(self, replies):
        socket = MagicMock(); socket.recv.side_effect = [json.dumps(x) for x in replies]
        with patch.object(node_head, 'connect') as connect:
            connect.return_value.__enter__.return_value = socket
            result = node_head.observe('ws://fixture')
            self.assertEqual(connect.call_args.kwargs['max_size'], 65536)
            self.assertEqual(connect.call_args.kwargs['max_queue'], 1)
            self.assertFalse(json.loads(socket.send.call_args_list[-1].args[0])['params']['includeTransactions'])
            return result

    def test_score_time_and_hash_are_one_header(self):
        self.assertEqual(self.observe(self.replies()), {'hash': 'ab'*32, 'score': 123, 'timestamp_ms': 123000})

    def test_wrong_network_unsynced_mismatched_hash_and_request_are_rejected(self):
        for kind in ('network', 'sync', 'hash', 'id', 'error'):
            r = self.replies()
            if kind == 'network': r[1]['params']['network'] = 'mainnet'
            if kind == 'sync': r[0]['params']['isSynced'] = False
            if kind == 'hash': r[2]['params']['block']['header']['hash'] = 'cd'*32
            if kind == 'id': r[1]['id'] = 1
            if kind == 'error': r[1]['error'] = 'failure'
            with self.assertRaises(ValueError): self.observe(r)


if __name__ == '__main__': unittest.main()

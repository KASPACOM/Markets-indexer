import contextlib
import importlib.util
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('provision', Path(__file__).with_name('provision-comparison.py'))
provision = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(provision)


class ProvisionTests(unittest.TestCase):
    def test_existing_directory_aborts_before_any_docker_command(self):
        with tempfile.TemporaryDirectory() as root, patch.object(provision, 'ROOT', Path(root)), patch.object(provision, 'run') as run:
            with self.assertRaisesRegex(ValueError, 'target exists;.*never overwrite'):
                provision.preflight()
            run.assert_not_called()

    def test_only_new_named_databases_are_created_with_private_credentials(self):
        with tempfile.TemporaryDirectory() as root, patch.object(provision, 'ROOT', Path(root) / 'new'), patch.object(provision, 'preflight'), patch.object(provision, 'run', return_value='id') as run, patch.object(provision.secrets, 'token_hex', side_effect=['a' * 64, 'b' * 64]):
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                provision.apply()
            receipt = json.loads(output.getvalue())
            self.assertFalse(receipt['publicTrafficEnabled'])
            self.assertNotIn('a' * 64, output.getvalue())
            self.assertNotIn('b' * 64, output.getvalue())
            commands = [call.args for call in run.call_args_list]
            self.assertEqual(len(commands), 4)
            for name, spec in receipt['installations'].items():
                self.assertTrue(spec['container'].startswith('agent1-'))
                path = Path(spec['credentialFile'])
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
                command = next(c for c in commands if 'run' in c and spec['container'] in c)
                self.assertIn(f'127.0.0.1:{spec["databasePort"]}:5432', command)
                self.assertEqual(command[-1], provision.POSTGRES)
                self.assertNotIn('markets-postgres', command)
            passwords = []
            for name in ('legacy', 'markets'):
                lines = Path(receipt['installations'][name]['credentialFile']).read_text().splitlines()
                passwords.append(dict(line.split('=', 1) for line in lines)['POSTGRES_PASSWORD'])
            self.assertNotEqual(passwords[0], passwords[1])


if __name__ == '__main__':
    unittest.main()

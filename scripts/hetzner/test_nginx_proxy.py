#!/usr/bin/env python3
"""Exercise trusted peer attribution and per-client limiting in isolated Nginx.
Requires Docker and nginx:stable-alpine. Does not contact DEV.
"""
import pathlib
import socket
import subprocess
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[2]
source = (ROOT / 'deploy/hetzner/nginx.conf').read_text()
trust = '\n'.join(line for line in source.splitlines()
                  if any(word in line for word in ('set_real_ip_from ', 'real_ip_header ', 'real_ip_recursive ')))
assert 'set_real_ip_from 0.0.0.0/0' not in trust
assert 'set_real_ip_from ::/0' not in trust
assert 'set_real_ip_from 127.' not in trust
mapping = source[source.index('map '):source.index('limit_req_zone ')]
zone = next(line for line in source.splitlines() if line.startswith('limit_req_zone '))
limit = next(line for line in source.splitlines() if 'limit_req zone=' in line)
with socket.socket() as sock:
    sock.bind(('127.0.0.1', 0))
    port = sock.getsockname()[1]
with tempfile.TemporaryDirectory(prefix='markets-nginx-') as tmp:
    directory = pathlib.Path(tmp)
    directory.chmod(0o755)
    (directory / 'index.html').write_text('ok')
    # 127.0.0.2 is a test-only trusted transport peer. Production trusts only CF.
    (directory / 'nginx.conf').write_text(f'''
worker_processes 1;
events {{ worker_connections 128; }}
http {{
{mapping}
{zone}
server {{
listen 127.0.0.1:{port};
{trust}
set_real_ip_from 127.0.0.2;
limit_req_status 429;
location / {{
{limit}
root /test;
add_header X-Test-Client $remote_addr always;
add_header X-Test-Peer $realip_remote_addr always;
}}
}}
}}
''')
    name = f'markets-proxy-test-{port}'
    subprocess.run(['docker', 'run', '-d', '--rm', '--name', name, '--network', 'host',
                    '-v', f'{tmp}:/test:ro', 'nginx@sha256:83cc137be6094da4a311e2882a048eb15d463ff06250f4c05dd611d27468bdce', 'nginx', '-c',
                    '/test/nginx.conf', '-g', 'daemon off;'], check=True, stdout=subprocess.DEVNULL)
    try:
        time.sleep(1)
        def request(peer, claimed, method="GET"):
            import http.client
            connection = http.client.HTTPConnection('127.0.0.1', port, timeout=3,
                                                     source_address=(peer, 0))
            connection.request(method, '/', headers={'CF-Connecting-IP': claimed})
            response = connection.getresponse()
            result = response.status, response.getheader('X-Test-Client')
            response.read()
            connection.close()
            return result
        assert request('127.0.0.1', '198.51.100.10') == (200, '127.0.0.1')
        assert request('127.0.0.2', '198.51.100.10') == (200, '198.51.100.10')
        assert request('127.0.0.2', 'invalid') == (200, '127.0.0.2')
        results = [request('127.0.0.2', '198.51.100.20')[0] for _ in range(140)]
        assert 429 in results, 'abuse protection did not reject burst'
        assert request('127.0.0.2', '198.51.100.21') == (200, '198.51.100.21'), 'different client shares bucket'
        # Only the verified service address, restored from a trusted peer,
        # bypasses public GET quotas; spoofed service headers remain limited.
        assert all(request('127.0.0.2', '3.77.60.57')[0] == 200 for _ in range(140))
        spoofed = [request('127.0.0.1', '3.77.60.57')[0] for _ in range(140)]
        assert 429 in spoofed, 'untrusted peer spoofed service exemption'
        mutations = [request('127.0.0.2', '3.77.60.57', 'POST')[0] for _ in range(140)]
        assert 429 in mutations, 'service mutations bypassed public quota'
        print('PASS: untrusted spoof ignored, trusted client restored, invalid header ignored, burst rejected, other client isolated')
    finally:
        subprocess.run(['docker', 'rm', '-f', name], check=True, stdout=subprocess.DEVNULL)

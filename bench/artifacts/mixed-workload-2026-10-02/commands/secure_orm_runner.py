import importlib.metadata
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path('$WORKTREE')
BINARY = Path('/tmp/icegres-baseline-fixed-01a0fc62/icegres')
LOG = Path('/tmp/icegres-first-final-orm.log')
SECURITY = Path(tempfile.mkdtemp(prefix='icegres-orm-security-01a0fc62.'))
password = secrets.token_urlsafe(24)
auth = SECURITY / 'users.txt'
auth.write_text('orm_fixture:' + password + '\n')
auth.chmod(0o600)
cert, key = SECURITY / 'server.crt', SECURITY / 'server.key'
subprocess.run([
    'openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-sha256', '-days', '2',
    '-nodes', '-keyout', str(key), '-out', str(cert), '-subj', '/CN=localhost',
    '-addext', 'subjectAltName=DNS:localhost,IP:127.0.0.1',
], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
key.chmod(0o600)

servers = []
streams = []

def start(port, extra, log_path):
    stream = open(log_path, 'w')
    streams.append(stream)
    server = subprocess.Popen([
        str(BINARY), 'serve', '--host', '127.0.0.1', '--port', str(port), *extra,
    ], stdout=stream, stderr=subprocess.STDOUT, start_new_session=True)
    servers.append(server)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if server.poll() is not None:
            raise RuntimeError(f'fixture server on {port} exited with {server.returncode}; see {log_path}')
        try:
            with socket.create_connection(('127.0.0.1', port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.1)
    raise TimeoutError(f'fixture server on {port} did not become ready')

try:
    start(5548, [], '/tmp/icegres-first-revised-orm-plain-server.log')
    start(5549, ['--auth-file', str(auth), '--tls-cert', str(cert), '--tls-key', str(key)],
          '/tmp/icegres-first-revised-orm-secure-server.log')
    env = os.environ.copy()
    env.update({
        'ICEGRES_PROBE_HOST': '127.0.0.1', 'ICEGRES_PROBE_PORT': '5548',
        'ICEGRES_PROBE_SECURE_PORT': '5549', 'ICEGRES_PROBE_SECURE_USER': 'orm_fixture',
        'ICEGRES_PROBE_SECURE_PASSWORD': password, 'ICEGRES_PROBE_SECURE_ROOTCERT': str(cert),
    })
    with LOG.open('w', buffering=1) as log:
        print('Python:', sys.version.replace('\n', ' '), file=log)
        for name in ['SQLAlchemy', 'psycopg2-binary', 'pg8000', 'pandas']:
            print(f'{name}: {importlib.metadata.version(name)}', file=log)
        print(f'Binary: {BINARY}', file=log)
        print('Frozen build manifest:', BINARY.with_name('manifest.json').read_text(), file=log)
        probe = subprocess.run([
            sys.executable, str(ROOT / 'bench/clients/a8_orm_probe.py'),
        ], cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=180)
        import psycopg2
        with psycopg2.connect(host='127.0.0.1', port=5549, user='orm_fixture',
                              password=password, dbname='icegres', sslmode='verify-full',
                              sslrootcert=str(cert), connect_timeout=5) as connection:
            with connection.cursor() as cursor:
                cursor.execute('SELECT 1')
                assert cursor.fetchone() == (1,)
                assert connection.info.ssl_in_use
        print('PASS extra SCRAM + TLS verify-full certificate validation', file=log)
    print(LOG.read_text(), end='')
    sys.exit(probe.returncode)
finally:
    for server in reversed(servers):
        if server.poll() is None:
            server.terminate()
    for server in reversed(servers):
        try:
            server.wait(timeout=10)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()
    for stream in streams:
        stream.close()

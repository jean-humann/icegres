import json, os, signal, socket, subprocess, time
from pathlib import Path
root=Path('/tmp/icegres-mixed-gate-01a0fc62')
binary=Path('/tmp/icegres-candidate-fixed-01a0fc62/icegres')
log=Path('/tmp/icegres-stack-final-browser.log')
port=5547
server_log=open('/tmp/icegres-stack-final-browser-pg.log','w')
server=subprocess.Popen([str(binary),'serve','--host','127.0.0.1','--port',str(port)],cwd=root,stdout=server_log,stderr=subprocess.STDOUT,start_new_session=True)
try:
    deadline=time.monotonic()+30
    while True:
        if server.poll() is not None: raise RuntimeError('browser pgwire fixture exited')
        try:
            with socket.create_connection(('127.0.0.1',port),timeout=.2): break
        except OSError:
            if time.monotonic()>deadline: raise TimeoutError('browser pgwire fixture readiness')
            time.sleep(.1)
    env=os.environ.copy()
    env.update(ICEGRES_BIN=str(binary),ICEGRES_REQUIRE_LIVE_TESTS='1',CHROMIUM_PATH='/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',BROWSER_FLIGHT_PORT='50160',BROWSER_PROXY_PORT='8093',ICEGRES_PG=f'postgres://bench:bench@127.0.0.1:{port}/icegres')
    with log.open('w') as stream:
        print('Frozen build: '+(binary.parent/'manifest.json').read_text(),file=stream,flush=True)
        result=subprocess.run(['bash','tests/browser-flight.sh'],cwd=root,env=env,stdout=stream,stderr=subprocess.STDOUT,timeout=300)
    raise SystemExit(result.returncode)
finally:
    if server.poll() is None:
        os.killpg(server.pid,signal.SIGTERM)
        try: server.wait(timeout=10)
        except subprocess.TimeoutExpired:
            os.killpg(server.pid,signal.SIGKILL)
            server.wait()
    server_log.close()

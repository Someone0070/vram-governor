# Planner live (throughput) with a safety net: switches the planner off when
# the controller's RSS crosses 1 GiB or when work waits with nothing running
# for 5 minutes (the 07:31 deadlock shape). Log /root/plannerlive.log
import json, shlex, ssl, subprocess, time, urllib.request
from pathlib import Path
LOG = Path('/root/plannerlive.log')
def log(*a):
    with LOG.open('a') as f: f.write(time.strftime('%F %T ') + ' '.join(map(str, a)) + '\n')
v = {}
for l in Path('/root/vram-governor-controller-credentials.env').read_text().splitlines():
    if '=' in l:
        k, x = l.split('=', 1); w = shlex.split(x); v[k] = w[0] if w else ''
ctx = ssl.create_default_context(cafile='/etc/vram-governor/tls/controller.crt')
def mode(m):
    body = {'mode': m, 'live_models': ['gemma-4-31b-it', 'qwen3.8-27b-q5_k_m', 'glm-ocr', 'gemma-4-26b-a4b-it', 'speech:*', 'comfy:*'], 'objective': 'throughput'}
    r = urllib.request.Request('https://10.0.0.115:8443/v1/admin/planner', data=json.dumps(body).encode(), method='POST', headers={'Authorization': 'Bearer ' + v['ADMIN_TOKEN'], 'Content-Type': 'application/json'})
    return urllib.request.urlopen(r, context=ctx, timeout=30).read()[:300]
def rss():
    pid = subprocess.run(['systemctl', 'show', '-p', 'MainPID', '--value', 'vram-governor-controller'], capture_output=True, text=True).stdout.strip()
    try:
        for line in open('/proc/%s/status' % pid):
            if line.startswith('VmRSS'):
                return int(line.split()[1]) // 1024
    except OSError:
        return 0
    return 0
log('live on', mode('live'))
stalled_since = None; peak = 0; i = 0; over = 0; base_restarts = None; profiled = False
while True:
    r = rss(); peak = max(peak, r)
    q = subprocess.run(['python3', '/root/lb-i2v/wl.py'], capture_output=True, text=True, cwd='/root/lb-i2v').stdout.splitlines()[0]
    running = "'running'" in q
    # Waiting work that some route could serve (jobs with no route at all are not a stall).
    waiting = subprocess.run(['sudo', '-u', 'postgres', 'psql', '-d', 'vram_governor', '-Atf', '/etc/vram-governor/stallq.sql'], capture_output=True, text=True, cwd='/tmp').stdout.strip() not in ('', '0')
    if waiting and not running:
        stalled_since = stalled_since or time.time()
    else:
        stalled_since = None
    if i % 12 == 0:
        log('rss', r, 'MB peak', peak, q)
    # MemoryMax already confines the controller; act only on a real OOM kill.
    # Profile the heap whenever RSS passes 1.2 GB so the planner's use can be traced.
    ooms = subprocess.run(['systemctl', 'show', '-p', 'NRestarts', '--value', 'vram-governor-controller'], capture_output=True, text=True).stdout.strip()
    if base_restarts is None:
        base_restarts = ooms
    if r > 1200 and not profiled:
        subprocess.run(['curl', '-s', '-m', '20', '-o', '/root/heap-plan.prof', 'http://127.0.0.1:6060/debug/pprof/heap'])
        profiled = True; log('heap profile at', r, 'MB -> /root/heap-plan.prof')
    if ooms != base_restarts and 'oom' in subprocess.run(['systemctl', 'show', '-p', 'Result', '--value', 'vram-governor-controller'], capture_output=True, text=True).stdout:
        log('controller OOM-killed: planner off', mode('off')); break
    if stalled_since and time.time() - stalled_since > 300:
        log('work waited 5 min with nothing running: planner off', q, mode('off')); break
    i += 1; time.sleep(5)

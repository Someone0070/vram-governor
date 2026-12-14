# Stopgap until the M2 planner: Gemma 31B runs on all three cards (measured
# 67 tok/s vs 40 on two) while it is the only model with work; the cards go
# back to the routers as soon as another model's work is waiting.
# Log: /root/gemma3.log
import json, shlex, ssl, time, urllib.request, urllib.error
from pathlib import Path
LOG = Path('/root/gemma3.log')
def log(*a):
    with LOG.open('a') as f: f.write(time.strftime('%FT%TZ ', time.gmtime()) + ' '.join(map(str, a)) + '\n')
v = {}
for l in Path('/root/vram-governor-controller-credentials.env').read_text().splitlines():
    if '=' in l:
        k, x = l.split('=', 1); w = shlex.split(x); v[k] = w[0] if w else ''
ctx = ssl.create_default_context(cafile='/etc/vram-governor/tls/controller.crt')
def call(method, path, body=None):
    r = urllib.request.Request('https://10.0.0.115:8443' + path, data=json.dumps(body).encode() if body is not None else None, method=method, headers={'Authorization': 'Bearer ' + v['ADMIN_TOKEN'], 'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(r, context=ctx, timeout=120) as resp: return resp.status, json.loads(resp.read() or b'null')
    except urllib.error.HTTPError as e: return e.code, e.read()[:300]
    except Exception as e: return 0, str(e)
MODEL = 'gemma-4-31b-it'
CARDS = ['cmp170-node-gpu0', 'cmp170-node-gpu1', 'cmp170-node-gpu2']
SPEC = {'node_id': 'cmp170-node', 'model_id': MODEL, 'cards': CARDS, 'context': 65536, 'slots': 12, 'mtp': False, 'tensor_split': [12282, 16368, 11264]}
import subprocess
def demand():
    q = "select coalesce(nullif(body::jsonb->'request'->>'model',''), body::jsonb->'plan'->>'model', body::jsonb->'request'->'payload'->>'model'), count(*) from workloads where status in ('queued','waiting') and coalesce(body::jsonb->>'cancellation_owner','')='' and body::jsonb->'request'->>'adapter' in ('llamacpp') group by 1"
    out = subprocess.run(['sudo', '-u', 'postgres', 'psql', '-d', 'vram_governor', '-At', '-F', '|', '-c', q], capture_output=True, text=True).stdout
    d = {}
    for line in out.splitlines():
        m, _, n = line.partition('|')
        if m: d[m] = int(n)
    return d
while True:
    code, rows = call('GET', '/v1/admin/instances')
    mine = [r for r in rows if isinstance(rows, list) and r.get('spec', {}).get('model_id') == MODEL and r.get('state') not in ('stopped', 'failed')] if isinstance(rows, list) else []
    d = demand()
    others = {m: n for m, n in d.items() if m != MODEL}
    if mine and others:
        code, _ = call('DELETE', '/v1/admin/instances/' + mine[0]['id'])
        log('released cards for', others, code)
    elif not mine and d.get(MODEL) and not others:
        code, r = call('POST', '/v1/admin/instances', SPEC)
        log('started 3-card', MODEL, 'for', d.get(MODEL), 'queued:', code, r.get('id') if isinstance(r, dict) else r)
    time.sleep(10)

# Queue summary: Counter of (workload_type, status, model) for unfinished work.
# Reads the database directly; the list API returns full prompts and outputs.
import subprocess
from collections import Counter
q = ("select coalesce(body->'request'->>'workload_type',''), status, "
     "coalesce(body->'request'->'payload'->>'model','') from workloads "
     "where status in ('waiting','running','queued','admitted')")
out = subprocess.run(['sudo', '-u', 'postgres', 'psql', '-d', 'vram_governor', '-AtF', '\t', '-c', q],
                     capture_output=True, text=True, cwd='/tmp').stdout
print(Counter(tuple(line.split('\t')) for line in out.splitlines() if line))

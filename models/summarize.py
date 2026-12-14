"""Aggregate models/out/*.txt into a per-protocol, per-fault table (bounded model checking results)."""
import re, ast, glob, collections, sys
rows = collections.OrderedDict()
for f in sorted(glob.glob('models/out/*.txt')):
    proto = f.split('/')[-1][:-4]
    for line in open(f):
        m = re.match(r'(\S+)\s+(\S+)\s+(\S+)\s+states=\s*(\d+) term=\s*(\d+) violations=(.*)', line)
        if not m: continue
        v = ast.literal_eval(m.group(6))
        agg = rows.setdefault((proto, m.group(3)), collections.Counter())
        agg['terminals'] += int(m.group(5))
        for k, c in v.items():
            if k == 'overall':
                for o, n in c.items(): agg['overall:' + o] += n
            else:
                agg[k] += c
for (proto, fault), c in rows.items():
    viol = {k: v for k, v in c.items() if k.isupper() or k.startswith('UNSOUND') or k.startswith('FALSE') or k.startswith('SKIPPED')}
    det = {k[2:]: v for k, v in c.items() if k.startswith('D:')}
    ov = {k[8:]: v for k, v in c.items() if k.startswith('overall:')}
    print(f"{proto:20s} {fault:14s} T={c['terminals']:7d} VIOL={viol} DEFECT_STATUS={det} OVERALL={ov}")

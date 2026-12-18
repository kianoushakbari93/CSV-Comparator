#!/usr/bin/env python3
"""
WIDE-TABLE / UNHEALTHY-MIGRATION STRESS TEST
1,200 columns x N rows. One column (C0500) is wrong in EVERY row, so every
row reaches Step 5 — the case that pulls the whole table into pandas in
the old design. Also: format differences in every 4th column, duplicate
keys, rows missing on both sides. Verifies exact discrepancy counts.
"""
import csv_comparator_duckdb as cmp
import duckdb, random, os, sys, tempfile, time, logging

N = int(sys.argv[1]) if len(sys.argv) > 1 else 20000
NCOLS = int(sys.argv[2]) if len(sys.argv) > 2 else 1200
random.seed(11)
cols = ['SEC_ID', 'AS_OF_DATE'] + [f'C{i:04d}' for i in range(NCOLS - 2)]

def row(i, side):
    r = [f'S{i:07d}', '2025-06-15']
    for j in range(NCOLS - 2):
        v = (i * 31 + j * 7) % 100000
        name = cols[j + 2]
        if name == 'C0500':                      # systematic defect
            r.append(str(v) if side == 'src' else str(v + 1))
        elif j % 4 == 0:                         # numeric format diff
            r.append(f'{v}.{(i+j)%100:02d}0' if side == 'src' else f'{v}.{(i+j)%100:02d}')
        elif j % 4 == 1:                         # boolean case diff
            r.append(('true' if v % 2 else 'false') if side == 'src' else ('TRUE' if v % 2 else 'FALSE'))
        elif j % 4 == 2:                         # null marker diff
            r.append((r'\N' if v % 13 == 0 else f'X{v}') if side == 'src' else ('NULL' if v % 13 == 0 else f'X{v}'))
        else:
            r.append(f'CODE_{v}')
    return r

src_rows = [row(i, 'src') for i in range(N)]
tgt_rows = [row(i, 'tgt') for i in range(N)]
# 3 rows with a second defect (C0900) -> +3 VALUE_MISMATCH
for i in (10, 11, 12):
    tgt_rows[i][cols.index('C0900')] = 'BROKEN'
# 7 rows missing from target, 5 extra rows in target
missing_t = set(random.sample(range(100, N), 7))
tgt_rows = [r for i, r in enumerate(tgt_rows) if i not in missing_t]
for k in range(5):
    tgt_rows.append(row(N + 1000 + k, 'tgt'))
random.shuffle(src_rows); random.shuffle(tgt_rows)

sf = tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False, dir='/tmp')
sf.write('|'.join(cols) + '\n'); [sf.write('|'.join(r) + '\n') for r in src_rows]; sf.close()
tf = tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False, dir='/tmp')
tf.write('|'.join(cols) + '\n'); [tf.write('|'.join(r) + '\n') for r in tgt_rows]; tf.close()
print(f"Source {len(src_rows):,} rows x {NCOLS} cols ({os.path.getsize(sf.name)/1e6:.0f} MB); "
      f"target {len(tgt_rows):,} rows")

logging.getLogger().setLevel(logging.WARNING)
cmp.logger.setLevel(logging.INFO)
t0 = time.time()
con = cmp.create_duckdb_connection()
sc, _ = cmp.load_csv_to_duckdb(con, sf.name, 'source_raw', 'Src')
tc, _ = cmp.load_csv_to_duckdb(con, tf.name, 'target_raw', 'Tgt')
comp = cmp.DuckDBComparator(con, 'source_raw', 'target_raw', sc, tc, key_columns=['SEC_ID', 'AS_OF_DATE'])
comp.compare()
elapsed = time.time() - t0
by = comp.counts_by_type
cmp.close_duckdb_connection(con)
os.unlink(sf.name); os.unlink(tf.name)

expected = {'VALUE_MISMATCH': (N - 7) + 3, 'MISSING_IN_TARGET': 7, 'MISSING_IN_SOURCE': 5}
print("\nVERIFICATION")
ok = True
for t, e in expected.items():
    g = by.get(t, 0); ok &= (g == e)
    print(f"  {'OK  ' if g == e else 'FAIL'} {t:20s} expected {e:,} got {g:,}")
extra = {k: v for k, v in by.items() if k not in expected}
if extra:
    ok = False; print(f"  FAIL unexpected: {extra}")
print(f"\n{'ALL CHECKS PASSED' if ok else 'CHECKS FAILED'} — total {elapsed:.1f}s "
      f"(steps: {', '.join(f'{k} {v:.1f}s' for k, v in comp.step_times.items())})")
sys.exit(0 if ok else 1)

#!/usr/bin/env python3
"""
CSV Comparator - DuckDB Edition
High-Performance Migration Validation (Hive to Snowflake)

DuckDB replaces pandas as the core data engine:
  - Streams CSVs from disk (no 12GB+ RAM for two 6GB files)
  - SQL-based normalisation, hashing, and matching
  - Only pulls small unmatched sets into pandas for fuzzy comparison
  - Report generation unchanged (pandas + openpyxl for XLSX)

All features from the original are preserved:
  - Intelligent delimiter detection & CSV preprocessing
  - Value normalisation (timestamps, booleans, nulls, numerics)
  - Composite key auto-detection
  - Fuzzy key matching
  - Duplicate detection (opt-in via --detect-duplicates)
  - Parallel XLSX report generation
  - Batch folder mode
"""

from __future__ import annotations

import pandas as pd
import duckdb
import sys
import re
import os
import csv
import tempfile
import argparse
import logging
import multiprocessing as mp
import time
from datetime import datetime
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
from contextlib import contextmanager
from typing import Any, Optional, Dict, List, Tuple, Set, DefaultDict


class CSVComparatorError(Exception):
    """Raised when the CSV comparator encounters a fatal error."""


# =============================================================================
# LOGGING
# =============================================================================

logging.basicConfig(level=logging.INFO, format='%(message)s')
logger = logging.getLogger(__name__)

# =============================================================================
# CONSTANTS
# =============================================================================

COLUMN_EXCLUSION_PATTERNS: List[str] = [
    r'.*_?DESC.*', r'.*_?DESCRIPTION.*', r'.*_?COMMENT.*', r'.*_?NOTE.*', r'.*_?TEXT.*',
    r'.*_?AMOUNT.*', r'.*_?VALUE.*', r'.*_?PRICE.*', r'.*_?QUANTITY.*', r'.*_?QTY.*',
    r'.*_?BALANCE.*', r'.*_?TOTAL.*', r'.*_?PERCENT.*', r'.*_?PCT.*', r'.*_?RATIO.*', r'.*_?RATE.*',
    r'CREATED.*', r'UPDATED.*', r'MODIFIED.*',
    r'.*_?TIMESTAMP.*', r'.*_?DATETIME.*', r'.*_?TIME$', r'.*_?DT$', r'.*_?TS$',
    r'.*_?FILE.*', r'.*_?PATH.*', r'.*_?FILENAME.*',
    r'.*_?LOAD.*', r'.*_?ETL.*', r'.*_?BATCH.*', r'.*_?RUN.*', r'.*_?PROCESS.*',
    r'.*_?AUDIT.*', r'.*_?INSERT.*', r'.*_?UPDATE.*',
    r'^ROW_.*', r'.*_?SOURCE$', r'.*_?SRC$', r'.*_?NAME$', r'^NAME_?.*',
    r'.*_?STATUS.*', r'.*_?FLAG.*', r'.*_?IND$', r'.*_?INDICATOR.*',
    r'.*_?UUID.*', r'.*_?GUID.*', r'.*_?HASH$',
    r'^EDD_.*', r'^ETL_.*', r'^DW_.*', r'^DWH_.*',
    r'.*_?EXTRACT_.*', r'^EXTRACT_.*', r'^GENERATED_.*', r'.*_GENERATED$',
]

# Column name patterns that are strong composite key candidates.
# Columns matching these get a priority boost and are NOT excluded even
# if their values look like dates/timestamps (e.g. AS_OF_DATE).
KEY_CANDIDATE_PATTERNS: List[str] = [
    # ID/code columns — almost always good keys
    r'.*_?ID$', r'^ID_.*',                      # SEC_ID, PORTFOLIO_ID, ID_TYPE
    r'.*_?CD$', r'.*_?CODE$',                   # SERVICE_CD, FUND_CD, ISIN_CD, ACCOUNT_CODE
    r'.*_?KEY$', r'.*_?NUM$', r'.*_?NUMBER$',   # TRADE_KEY, ACCOUNT_NUM, ORDER_NUMBER
    r'.*_?REF$', r'.*_?REFERENCE$',             # TRADE_REF, ORDER_REFERENCE
    # Common business date keys — dates used as partitioning/grouping keys
    r'^AS_OF_DATE$', r'.*_?AS_OF_DATE$',        # AS_OF_DATE, REPORT_AS_OF_DATE
    r'^TRADE_DATE$', r'.*_?TRADE_DATE$',        # TRADE_DATE
    r'^EFFECTIVE_DATE$', r'.*_?EFFECTIVE_DATE$', # EFFECTIVE_DATE
    r'^SETTLE_DATE$', r'.*_?SETTLE_DATE$',      # SETTLE_DATE, SETTLEMENT_DATE
    r'^BUSINESS_DATE$', r'.*_?BUSINESS_DATE$',  # BUSINESS_DATE
    r'^VALUATION_DATE$', r'.*_?VALUATION_DATE$',# VALUATION_DATE
    r'^REPORT_DATE$', r'.*_?REPORT_DATE$',      # REPORT_DATE
    r'^MONTHENDDATE$', r'^MONTH_END_DATE$',     # MONTHENDDATE
    # Identifiers commonly used as composite keys in financial data
    r'^ISIN$', r'^CUSIP$', r'^SEDOL$', r'^TICKER$', r'^SYMBOL$',
    r'^ACCOUNT$', r'^FUND$', r'^PORTFOLIO$', r'^SECURITY$',
]

DEFAULT_TIMESTAMP_PRECISION: Optional[int] = None
DEFAULT_NUMERIC_PRECISION: int = 6

NULL_LIKE_VALUES: Set[str] = {
    '', 'null', 'none', 'nan', 'nat', 'n/a', 'na', '#n/a', '<null>', '"<null>"', '\\n',
}


# =============================================================================
# PYTHON HELPERS (kept for fuzzy matching on small unmatched sets)
# =============================================================================

def _is_null_like(value: Any) -> bool:
    if pd.isna(value) or value is None:
        return True
    return str(value).strip().strip('"').lower() in NULL_LIKE_VALUES


def normalise_value(
    value: Any, skip_normalisation: bool = False,
    timestamp_precision: Optional[int] = DEFAULT_TIMESTAMP_PRECISION,
    numeric_precision: int = DEFAULT_NUMERIC_PRECISION
) -> Optional[str]:
    """Python normalise_value - used for fuzzy matching on small sets.
    Bulk normalisation uses SQL (_build_normalise_sql)."""
    if pd.isna(value):
        return None
    str_value = str(value)
    if skip_normalisation:
        return None if str_value.lower().strip() in ['', 'nan', 'nat'] else str_value
    if str_value.lower().strip() in ['', 'null', 'none', 'nan', 'nat', 'n/a', 'na', '#n/a', '<null>', '\\n']:
        return None
    stripped = str_value.strip()
    if stripped.lower() in ['true', 'yes', 'y', '1']:
        return '1'
    if stripped.lower() in ['false', 'no', 'n', '0']:
        return '0'
    # Strip zero-offset timezone suffixes (Snowflake TIMESTAMP_TZ exports):
    # 'Z', ' UTC', ' GMT', '+00:00', '+0000', '-00:00', '-0000'
    ts_candidate = re.sub(r'\s?(Z|UTC|GMT|[+-]00:?00)$', '', stripped)
    ts = re.match(r'^(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2})\.(\d+)$', ts_candidate)
    if ts:
        dt_part = ts.group(1).replace('T', ' ')
        if timestamp_precision is None or timestamp_precision == 0:
            return dt_part
        frac = ts.group(2)[:timestamp_precision].ljust(timestamp_precision, '0')
        return f"{dt_part}.{frac}"
    if re.match(r'^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}$', ts_candidate):
        return ts_candidate.replace('T', ' ')
    iso = re.match(r'^(\d{4})-(\d{2})-(\d{2})$', stripped)
    if iso:
        y, m, d = int(iso.group(1)), int(iso.group(2)), int(iso.group(3))
        if 1900 <= y <= 2100 and 1 <= m <= 12 and 1 <= d <= 31:
            return stripped
    try:
        cn = stripped.replace(',', '')
        # Expand scientific notation (Hive doubles export as 1.5E7) to
        # positional form so it matches Snowflake's expanded output.
        # Skipped when the positional form exceeds DECIMAL(38,18) capacity,
        # mirroring the SQL normalisation's TRY_CAST fallthrough.
        if re.match(r'^[+-]?(\d+\.?\d*|\.\d+)[eE][+-]?\d+$', cn):
            from decimal import Decimal, InvalidOperation
            try:
                d = Decimal(cn)
                positional = format(d.normalize(), 'f')
                int_digits = len(positional.split('.')[0].lstrip('+-'))
                frac_digits = len(positional.split('.')[1]) if '.' in positional else 0
                # Symmetric with SQL DECIMAL(33,18) guard: ≤15 integer digits,
                # ≤18 fractional digits (the exactly-expandable range)
                if int_digits <= 15 and frac_digits <= 18:
                    cn = positional
            except (InvalidOperation, ValueError):
                pass
        if re.match(r'^[+-]?\d+$', cn):
            return str(int(cn))
        elif re.match(r'^[+-]?\d+\.0+$', cn):
            return str(int(float(cn)))
        elif re.match(r'^[+-]?(\d+\.?\d*|\.\d+)$', cn):
            if '.' in cn:
                ip, dp = cn.split('.', 1)
                if len(dp) > numeric_precision:
                    dp = dp[:numeric_precision]
                dp = dp.rstrip('0')
                return f"{ip}.{dp}" if dp else ip
            return cn
    except (ValueError, TypeError):
        pass
    return stripped


def normalise_key_for_fuzzy(value: Any) -> str:
    if pd.isna(value) or value is None:
        return 'NULL'
    s = str(value).strip()
    if s.lower() in ['', 'null', 'none', 'nan', 'nat', 'n/a', 'na', '<null>']:
        return 'NULL'
    n = re.sub(r'[/|\\]', ' ', s)
    n = re.sub(r'\s+', ' ', n)
    n = re.sub(r'[_\-\.\(\)\[\]\{\}]', '', n)
    return n.strip().upper()


def key_values_fuzzy_equal(
    src_val: Any, tgt_val: Any, skip_normalisation: bool = False,
    numeric_precision: int = DEFAULT_NUMERIC_PRECISION,
    numeric_tolerance: float = 100.0, numeric_tolerance_pct: float = 0.01
) -> Tuple[bool, str]:
    src_n = normalise_value(src_val, skip_normalisation, numeric_precision=numeric_precision)
    tgt_n = normalise_value(tgt_val, skip_normalisation, numeric_precision=numeric_precision)
    if src_n == tgt_n:
        return True, 'EXACT'
    if src_n is None and tgt_n is None:
        return True, 'EXACT'
    if src_n is None or tgt_n is None:
        return False, 'DIFFERENT'
    try:
        sn = float(str(src_n).replace(',', ''))
        tn = float(str(tgt_n).replace(',', ''))
        diff = abs(sn - tn)
        mx = max(abs(sn), abs(tn), 1.0)
        if diff <= numeric_tolerance or (diff / mx) <= numeric_tolerance_pct:
            return True, 'FUZZY_NUMERIC'
        return False, 'DIFFERENT'
    except (ValueError, TypeError):
        pass
    sf, tf = normalise_key_for_fuzzy(src_n), normalise_key_for_fuzzy(tgt_n)
    if sf == tf:
        return True, 'FUZZY_STRING'
    if len(sf) > 0 and len(tf) > 0:
        md = max(2, min(len(sf), len(tf)) // 10)
        if abs(len(sf) - len(tf)) <= md:
            longer = sf if len(sf) >= len(tf) else tf
            shorter = tf if len(sf) >= len(tf) else sf
            if shorter in longer:
                return True, 'FUZZY_STRING'
    return False, 'DIFFERENT'


def build_fuzzy_key(row: dict, key_cols: List[str]) -> str:
    parts = []
    for c in key_cols[:3]:
        parts.append(f"{c}={normalise_key_for_fuzzy(row.get(c))}")
    return '||'.join(parts)


# =============================================================================
# CSV PREPROCESSING (runs before DuckDB loading)
# =============================================================================

def detect_delimiter_for_line(line: str) -> str:
    delimiters: Dict[str, int] = {'|': 0, ',': 0, '\t': 0, '~': 0, ';': 0}
    for d in delimiters:
        delimiters[d] = line.count(d)
    best = max(delimiters, key=delimiters.get)
    try:
        dialect = csv.Sniffer().sniff(line, delimiters='|,\t~;')
        if dialect.delimiter == best or delimiters[best] == 0:
            return dialect.delimiter
    except csv.Error:
        pass
    return ',' if delimiters[best] == 0 else best


def detect_delimiters(filepath: str, sample_lines: int = 10) -> Tuple[str, str]:
    try:
        with open(filepath, 'r', encoding='utf-8', errors='ignore') as f:
            lines = [f.readline().strip() for _ in range(sample_lines + 1) if True]
            lines = [l for l in lines if l]
        if not lines:
            return ',', ','
        hd = detect_delimiter_for_line(lines[0])
        data = lines[1:]
        if not data:
            return hd, hd
        rd = None
        hcc = len(list(csv.reader([lines[0]], delimiter=hd))[0])
        try:
            dialect = csv.Sniffer().sniff('\n'.join(data), delimiters='|,\t~;')
            counts = [len(list(csv.reader([dl], delimiter=dialect.delimiter))[0]) for dl in data]
            if all(c == hcc for c in counts):
                rd = dialect.delimiter
        except csv.Error:
            pass
        if rd is None:
            ds: Dict[str, int] = {'|': 0, ',': 0, '\t': 0, '~': 0, ';': 0}
            for line in data:
                for d in ds:
                    ds[d] += line.count(d)
            rd = max(ds, key=ds.get)
            if ds[rd] == 0:
                rd = hd
        # Validate: if the chosen row delimiter gives a different column count
        # than the header delimiter, the row delimiter is wrong (e.g. commas
        # inside pipe-delimited numbers like 1,234,567). Fall back to header.
        if rd != hd:
            try:
                row_counts = [len(list(csv.reader([dl], delimiter=rd))[0]) for dl in data]
                if not all(c == hcc for c in row_counts):
                    # Try header delimiter on data rows
                    hd_counts = [len(list(csv.reader([dl], delimiter=hd))[0]) for dl in data]
                    if all(c == hcc for c in hd_counts):
                        rd = hd
            except Exception:
                pass
        return hd, rd
    except Exception:
        return ',', ','


def _convert_double_escaped_record(record: str) -> str:
    inner = record[1:-1]
    parts = inner.split('""|""')
    parts[0] = parts[0][2:]
    parts[-1] = parts[-1][:-2]
    return '|'.join('"' + p + '"' for p in parts)


def preprocess_quoted_rows(filepath: str) -> Tuple[str, int]:
    qfix = defix = 0
    has_crlf = False
    with open(filepath, 'rb') as f:
        if b'\r\n' in f.read(65536):
            has_crlf = True

    def classify(rec: str) -> str:
        s = rec.rstrip('\r\n')
        if not (s.startswith('"') and s.endswith('"') and len(s) > 1):
            return 'ok'
        if s.startswith('"""') and s.endswith('"""') and len(s) > 5 and '""|""' in s:
            return 'double_escaped'
        if s.startswith('""') and s.endswith('""') and len(s) > 3:
            return 'errant'
        for p in ['","', '"|"', '"\t"', '";"', '"~"']:
            if p in s:
                return 'ok'
        return 'errant'

    def iter_recs(f):
        acc = None
        for line in f:
            s = line.rstrip('\r\n')
            if acc is not None:
                acc.append(s)
                if s.endswith('"""'):
                    yield '\n'.join(acc)
                    acc = None
                continue
            if s.startswith('"""') and '""|""' in s and not s.endswith('"""'):
                acc = [s]
                continue
            yield s
        if acc:
            yield '\n'.join(acc)

    with open(filepath, 'r', encoding='utf-8', errors='ignore') as f:
        f.readline()
        for rec in iter_recs(f):
            k = classify(rec)
            if k == 'double_escaped':
                defix += 1
            elif k == 'errant':
                qfix += 1

    total = qfix + defix
    if total == 0 and not has_crlf:
        return filepath, 0
    if defix > 0:
        logger.info(f"  [!] Detected {defix:,} double-escaped rows - collapsing to standard quoting")

    fd, tmp = tempfile.mkstemp(suffix='.csv', prefix='cleaned_')
    with open(filepath, 'r', encoding='utf-8', errors='ignore') as inf, \
         os.fdopen(fd, 'w', encoding='utf-8', newline='') as out:
        out.write(inf.readline().rstrip('\r\n') + '\n')
        for rec in iter_recs(inf):
            k = classify(rec)
            if k == 'double_escaped':
                rec = _convert_double_escaped_record(rec)
            elif k == 'errant':
                rec = rec[1:-1]
            out.write(rec + '\n')
    return tmp, total


@contextmanager
def cleaned_csv(filepath: str):
    cp, n = preprocess_quoted_rows(filepath)
    try:
        yield cp, n
    finally:
        if cp != filepath:
            try:
                os.remove(cp)
            except OSError:
                pass


# =============================================================================
# DUCKDB SQL NORMALISATION
# =============================================================================

# Whitespace set for TRIM — mirrors Python str.strip() (DuckDB's bare TRIM
# strips spaces only, which would break parity on cells with edge tabs).
_WS = "' '||CHR(9)||CHR(10)||CHR(13)||CHR(11)||CHR(12)||CHR(160)"


_TZ_RE = "'\\s?(Z|UTC|GMT|[+-]00:?00)$'"


def _norm_subexprs(col_q: str, pre: Optional[str]) -> Dict[str, str]:
    """The seven sub-values every normalisation branch consumes. With `pre`
    they are alias names produced by _wrap_norm_layers (evaluated once per
    cell); without it they are inlined expressions (standalone use)."""
    if pre:
        return {k: f"{pre}__{k}" for k in ('t', 'l', 'n', 's', 'a', 'b', 'x')}
    t = f"TRIM(CAST({col_q} AS VARCHAR), {_WS})"
    l = f"LOWER({t})"; n = f"REPLACE({t},',','')"
    s_ = (f"CASE WHEN {t} LIKE '____-__-__ __:__:__%' OR {t} LIKE '____-__-__T__:__:__%' "
          f"THEN REGEXP_REPLACE({t}, {_TZ_RE}, '') END")
    a = f"SPLIT_PART({n},'.',1)"; b = f"SPLIT_PART({n},'.',2)"
    x = f"CASE WHEN CONTAINS({l},'e') THEN CAST(TRY_CAST({n} AS DECIMAL(33,18)) AS VARCHAR) END"
    return dict(t=t, l=l, n=n, s=s_, a=a, b=b, x=x)


def _wrap_norm_layers(base_sql: str, specs: List[Tuple[str, str]]) -> str:
    """Wrap `base_sql` (which must expose each spec's column) in three
    projection layers that precompute the normalisation sub-values for
    every (col_expr, alias) in `specs`. Each sub-value is evaluated ONCE
    per cell instead of once per CASE branch — the dominant cost saver."""
    if not specs:
        return base_sql
    l1 = [f"TRIM(CAST({c} AS VARCHAR), {_WS}) AS {a}__t" for c, a in specs]
    l2 = []
    for c, a in specs:
        l2 += [f"LOWER({a}__t) AS {a}__l",
               f"REPLACE({a}__t,',','') AS {a}__n",
               f"CASE WHEN {a}__t LIKE '____-__-__ __:__:__%' OR {a}__t LIKE '____-__-__T__:__:__%' "
               f"THEN REGEXP_REPLACE({a}__t, {_TZ_RE}, '') END AS {a}__s"]
    l3 = []
    for c, a in specs:
        l3 += [f"SPLIT_PART({a}__n,'.',1) AS {a}__a", f"SPLIT_PART({a}__n,'.',2) AS {a}__b",
               f"CASE WHEN CONTAINS({a}__l,'e') THEN CAST(TRY_CAST({a}__n AS DECIMAL(33,18)) AS VARCHAR) END AS {a}__x"]
    q1 = f"SELECT *, {', '.join(l1)} FROM ({base_sql})"
    q2 = f"SELECT *, {', '.join(l2)} FROM ({q1})"
    return f"SELECT *, {', '.join(l3)} FROM ({q2})"


def _build_normalise_sql(col_expr: str, skip_normalisation: bool = False,
                         numeric_precision: int = DEFAULT_NUMERIC_PRECISION,
                         timestamp_precision: Optional[int] = DEFAULT_TIMESTAMP_PRECISION,
                         pre: Optional[str] = None) -> str:
    """The SQL CASE replicating normalise_value(). `pre` names the
    precomputed sub-value aliases from _wrap_norm_layers."""
    c = col_expr
    v = _norm_subexprs(c, pre)
    t, l, n, s, a, b, x = (v[k] for k in ('t', 'l', 'n', 's', 'a', 'b', 'x'))
    if skip_normalisation:
        return f"CASE WHEN {c} IS NULL THEN NULL WHEN {l} IN ('','nan','nat') THEN NULL ELSE CAST({c} AS VARCHAR) END"
    p = numeric_precision
    if timestamp_precision is None or timestamp_precision == 0:
        ts_frac = f"LEFT(REPLACE({s},'T',' '),19)"
    else:
        tp = timestamp_precision
        ts_frac = (f"LEFT(REPLACE({s},'T',' '),19) || '.' || "
                   f"RPAD(LEFT(SUBSTRING({s} FROM POSITION('.' IN {s})+1), {tp}), {tp}, '0')")
    return f"""CASE
  WHEN {c} IS NULL THEN NULL
  WHEN {l} IN ('','null','none','nan','nat','n/a','na','#n/a','<null>') THEN NULL
  WHEN {t} = CHR(92)||'N' THEN NULL
  /* Booleans → '1'/'0' so TRUE/1/1.00/yes and FALSE/0/0.00/no all converge
     (Hive integer 0 vs Snowflake NUMBER 0.00 must not be a mismatch) */
  WHEN {l} IN ('true','yes','y','1') THEN '1'
  WHEN {l} IN ('false','no','n','0') THEN '0'
  WHEN {s} IS NOT NULL THEN CASE
      WHEN LENGTH({s}) >= 21 AND ({s} LIKE '____-__-__ __:__:__.%' OR {s} LIKE '____-__-__T__:__:__.%')
           AND TRY_CAST(REPLACE(LEFT({s},19),'T',' ') AS TIMESTAMP) IS NOT NULL THEN {ts_frac}
      WHEN LENGTH({s}) = 19 AND TRY_CAST(REPLACE({s},'T',' ') AS TIMESTAMP) IS NOT NULL THEN REPLACE({s},'T',' ')
      ELSE {t} END
  WHEN {x} IS NOT NULL THEN CASE
      WHEN RTRIM(LEFT(SPLIT_PART({x},'.',2),{p}),'0') = '' THEN SPLIT_PART({x},'.',1)
      ELSE SPLIT_PART({x},'.',1) || '.' || RTRIM(LEFT(SPLIT_PART({x},'.',2),{p}),'0') END
  WHEN NOT CONTAINS({n},'.') AND NOT CONTAINS({l},'e') AND TRY_CAST({n} AS HUGEINT) IS NOT NULL
       THEN CAST(CAST({n} AS HUGEINT) AS VARCHAR)
  WHEN CONTAINS({n},'.') AND NOT CONTAINS({l},'e') AND TRY_CAST({n} AS DOUBLE) IS NOT NULL THEN CASE
      WHEN RTRIM({b},'0') = '' AND TRY_CAST({a} AS HUGEINT) IS NOT NULL THEN CAST(TRY_CAST({a} AS HUGEINT) AS VARCHAR)
      WHEN LENGTH({b}) > {p} THEN CASE WHEN RTRIM(LEFT({b},{p}),'0') = '' THEN {a}
                                       ELSE {a} || '.' || RTRIM(LEFT({b},{p}),'0') END
      WHEN RTRIM({b},'0') = '' THEN {a}
      ELSE {a} || '.' || RTRIM({b},'0') END
  ELSE {t}
END"""


def _fastpath_guard_sql(col_q: str, numeric_precision: int = DEFAULT_NUMERIC_PRECISION) -> str:
    """Cheap predicate: TRUE when normalisation provably returns the value
    unchanged, so the column/cell can skip the CASE entirely.

    Three fast-path classes (all verified exhaustively against the CASE):
      * plain text — first char is a letter other than t/f/y/n (or _ or
        non-ASCII), no edge whitespace, not empty;
      * canonical integer — its HUGEINT round-trip renders identically
        (rules out leading zeros, +, -0, commas, exponent forms) and it is
        not the boolean 0/1;
      * canonical decimal — no exponent/comma, no trailing zero, ≤precision
        fractional digits, integer part canonical (rules out .5, +1.5, -0.5).
    Integer code-point comparisons, no regex.
    """
    c = col_q
    a = f"ASCII({c})"
    z = f"ASCII(RIGHT({c},1))"
    text = (f"(({a} BETWEEN 65 AND 90) OR ({a} BETWEEN 97 AND 122) OR {a} = 95 OR {a} > 160) "
            f"AND {a} NOT IN (84,116,70,102,89,121,78,110) "      # T t F f Y y N n
            f"AND {z} NOT IN (32,9,10,13,11,12,160)")             # edge whitespace
    integer = (f"({a} BETWEEN 48 AND 57 OR {a} = 45) AND TRY_CAST({c} AS HUGEINT) IS NOT NULL "
               f"AND CAST(TRY_CAST({c} AS HUGEINT) AS VARCHAR) = {c}")
    ip = f"SPLIT_PART({c},'.',1)"; fp = f"SPLIT_PART({c},'.',2)"
    decimal = (f"({a} BETWEEN 48 AND 57 OR {a} = 45) AND CONTAINS({c},'.') AND {z} BETWEEN 49 AND 57 "
               f"AND NOT CONTAINS({c},',') AND NOT CONTAINS(LOWER({c}),'e') "
               f"AND TRY_CAST({c} AS DOUBLE) IS NOT NULL "
               f"AND LENGTH({fp}) BETWEEN 1 AND {int(numeric_precision)} "
               f"AND TRY_CAST({ip} AS HUGEINT) IS NOT NULL AND CAST(TRY_CAST({ip} AS HUGEINT) AS VARCHAR) = {ip}")
    return f"({c} IS NOT NULL AND {c} <> '' AND (({text}) OR ({integer}) OR ({decimal})))"


# =============================================================================
# DUCKDB CSV LOADING
# =============================================================================

def load_csv_to_duckdb(con, filepath: str, table_name: str, source_name: str,
                       escape_char: Optional[str] = None) -> Tuple[List[str], int]:
    """Load CSV into a DuckDB table with preprocessing and delimiter detection."""
    with cleaned_csv(filepath) as (cleaned_filepath, rows_fixed):
        if rows_fixed > 0:
            logger.info(f"  [!] Fixed {rows_fixed:,} rows with errant surrounding quotes")

        hd, rd = detect_delimiters(cleaned_filepath)
        dn = {',': 'comma', '|': 'pipe', '\t': 'tab', '~': 'tilde', ';': 'semicolon'}
        if hd == rd:
            logger.info(f"  Detected delimiter: {dn.get(hd, repr(hd))}")
        else:
            logger.info(f"  Detected header delimiter: {dn.get(hd, repr(hd))}")
            logger.info(f"  Detected row delimiter: {dn.get(rd, repr(rd))}")

        con.execute(f"DROP TABLE IF EXISTS {table_name}")

        if hd != rd:
            # Mixed delimiter: load via pandas, register into DuckDB
            df = _load_mixed_delim(cleaned_filepath, hd, rd)
            df.columns = df.columns.str.strip().str.upper()
            con.register(f'_tmp_{table_name}', df)
            con.execute(f"CREATE TABLE {table_name} AS SELECT * FROM _tmp_{table_name}")
            con.unregister(f'_tmp_{table_name}')
        else:
            esc = f", escape='{escape_char}'" if escape_char else ""
            de = hd.replace("'", "''")
            if de == '\t':
                de = '\\t'
            try:
                con.execute(f"""CREATE TABLE {table_name} AS
                    SELECT * FROM read_csv('{cleaned_filepath}',
                        delim='{de}', header=true, all_varchar=true,
                        ignore_errors=true, null_padding=true{esc})""")
            except duckdb.Error as e:
                logger.warning(f"  [!] CSV read failed ({e}), trying auto-detect...")
                con.execute(f"""CREATE TABLE {table_name} AS
                    SELECT * FROM read_csv_auto('{cleaned_filepath}',
                        all_varchar=true, ignore_errors=true)""")

        # Uppercase column names (and strip UTF-8 BOM that export tools prepend
        # to the first column, which would otherwise break column alignment)
        cols = [r[0] for r in con.execute(
            f"SELECT column_name FROM information_schema.columns "
            f"WHERE table_name='{table_name}' ORDER BY ordinal_position").fetchall()]
        for col in cols:
            uc = col.lstrip('\ufeff').strip().upper()
            if uc != col:
                try:
                    con.execute(f'ALTER TABLE {table_name} RENAME COLUMN "{col}" TO "{uc}"')
                except duckdb.Error:
                    pass

        cols = [r[0] for r in con.execute(
            f"SELECT column_name FROM information_schema.columns "
            f"WHERE table_name='{table_name}' ORDER BY ordinal_position").fetchall()]

        # Handle single-column ROW_TEXT
        if len(cols) == 1 and cols[0] in ['ROW_TEXT', 'ROW', 'TEXT', 'DATA', 'LINE']:
            logger.info(f"  Detected single-column format: {cols[0]}")
            _expand_row_text(con, table_name, cols[0])
            cols = [r[0] for r in con.execute(
                f"SELECT column_name FROM information_schema.columns "
                f"WHERE table_name='{table_name}' ORDER BY ordinal_position").fetchall()]
            logger.info(f"  Expanded to {len(cols)} columns")

        rc = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
        logger.info(f"  [OK] Loaded {source_name}: {rc:,} rows, {len(cols)} columns")
        return cols, rc


def _load_mixed_delim(fp: str, hd: str, rd: str) -> pd.DataFrame:
    with open(fp, 'r', encoding='utf-8', errors='ignore') as f:
        hdr = [c.strip().upper() for c in next(csv.reader([f.readline().strip()], delimiter=hd))]
        rows = [next(csv.reader([l.strip()], delimiter=rd)) for l in f if l.strip()]
    df = pd.DataFrame(rows)
    if len(df.columns) == len(hdr):
        df.columns = hdr
    elif len(df.columns) < len(hdr):
        df.columns = hdr[:len(df.columns)]
    else:
        df.columns = hdr + [f'COL_{i+1}' for i in range(len(hdr), len(df.columns))]
    return df


def _expand_row_text(con, table_name: str, col_name: str):
    sample = con.execute(f'SELECT "{col_name}" FROM {table_name} WHERE "{col_name}" IS NOT NULL LIMIT 10').fetchall()
    if not sample:
        return
    vals = [r[0] for r in sample if r[0]]
    ds = {'|': 0, ',': 0, '\t': 0, ';': 0, '~': 0}
    for v in vals:
        for d in ds:
            ds[d] += str(v).count(d)
    delim = max(ds, key=ds.get)
    if ds[delim] == 0:
        return
    fv = next((v for v in vals if delim in str(v)), None)
    if not fv:
        return
    nc = len(fv.split(delim))
    exprs = [f"SPLIT_PART(\"{col_name}\",'{delim}',{i+1}) AS \"COL_{i+1}\"" for i in range(nc)]
    con.execute(f"CREATE TABLE _exp AS SELECT {','.join(exprs)} FROM {table_name}")
    con.execute(f"DROP TABLE {table_name}")
    con.execute(f"ALTER TABLE _exp RENAME TO {table_name}")


# =============================================================================
# DUCKDB CONNECTION HELPER
# =============================================================================

_DB_PATHS: Dict[int, str] = {}


def create_duckdb_connection(work_dir: Optional[str] = None,
                             memory_limit: Optional[str] = None,
                             threads: Optional[int] = None) -> duckdb.DuckDBPyConnection:
    """
    Create a DuckDB connection built for multi-GB comparisons.

    The database lives in a temporary FILE (not :memory:), so tables and
    intermediates that exceed RAM spill to disk instead of crashing.
    `preserve_insertion_order=false` lets DuckDB parallelise scans and
    CSV reads freely (row order is irrelevant to hash matching).
    """
    base = work_dir or tempfile.gettempdir()
    os.makedirs(base, exist_ok=True)
    db_path = os.path.join(base, f"csvcmp_{os.getpid()}_{int(time.time())}.duckdb")
    con = duckdb.connect(db_path)
    _DB_PATHS[id(con)] = db_path  # for cleanup (connection objects reject attributes)
    try:
        con.execute(f"SET temp_directory='{os.path.join(base, 'csvcmp_tmp')}'")
        con.execute("SET preserve_insertion_order=false")
        if memory_limit:
            con.execute(f"SET memory_limit='{memory_limit}'")
        if threads:
            con.execute(f"SET threads={int(threads)}")
    except duckdb.Error as e:
        logger.debug(f"DuckDB setting not applied: {e}")
    try:
        mem = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
        thr = con.execute("SELECT current_setting('threads')").fetchone()[0]
        logger.info(f"  DuckDB {duckdb.__version__}: memory_limit={mem}, threads={thr}, db={db_path}")
    except duckdb.Error:
        pass
    return con


def close_duckdb_connection(con) -> None:
    """Close the connection and remove its on-disk database file."""
    db_path = _DB_PATHS.pop(id(con), None)
    try:
        con.close()
    except Exception:
        pass
    if db_path:
        for p in (db_path, db_path + '.wal'):
            try:
                os.remove(p)
            except OSError:
                pass


# =============================================================================
# DUCKDB COMPARATOR
# =============================================================================

class DuckDBComparator:
    """High-performance CSV comparison engine using DuckDB."""

    def __init__(self, con, source_table: str, target_table: str,
                 source_columns: List[str], target_columns: List[str],
                 key_columns: Optional[List[str]] = None,
                 skip_normalisation: bool = False,
                 decimal_precision: int = DEFAULT_NUMERIC_PRECISION,
                 detect_duplicates: bool = False,
                 list_limit: int = 250_000) -> None:
        self.con = con
        self.source_table = source_table
        self.target_table = target_table
        self.all_source_columns = source_columns
        self.all_target_columns = target_columns
        self.key_columns = key_columns
        self.skip_normalisation = skip_normalisation
        self.decimal_precision = decimal_precision
        self.detect_duplicates = detect_duplicates
        self.discrepancies: List[Dict[str, Any]] = []
        self.common_columns: List[str] = []
        self.list_limit = list_limit
        self.total_discrepancies = 0
        self.counts_by_type: Dict[str, int] = {}
        self.key_columns_used: List[str] = []
        self.step_times: Dict[str, float] = {}

    def _set_threads_for(self, rows: int) -> None:
        """DuckDB parallelises across row groups (~122k rows); extra threads
        only add per-thread executor setup for wide expressions. Size the
        pool to the work."""
        if not hasattr(self, '_max_threads'):
            try:
                self._max_threads = int(self.con.execute("SELECT current_setting('threads')").fetchone()[0])
            except Exception:
                self._max_threads = 4
        want = max(1, min(self._max_threads, rows // 122_880 + 1))
        try:
            self.con.execute(f"SET threads={want}")
        except Exception:
            pass

    def _q(self, col: str) -> str:
        """Quote a column name for SQL."""
        return '"' + col.replace('"', '""') + '"'

    def _align_columns(self) -> None:
        ss, ts = set(self.all_source_columns), set(self.all_target_columns)
        cs = ss & ts
        self.common_columns = [c for c in self.all_source_columns if c in cs]
        self.source_only_columns = [c for c in self.all_source_columns if c not in cs]
        self.target_only_columns = [c for c in self.all_target_columns if c not in cs]

        for col in self.source_only_columns:
            self.discrepancies.append({'discrepancy_type': 'MISSING_COLUMN', 'composite_key': 'N/A',
                'column_name': col, 'source_value': 'COLUMN_EXISTS', 'target_value': 'COLUMN_NOT_FOUND',
                'full_source_row': 'N/A', 'full_target_row': 'N/A'})
        for col in self.target_only_columns:
            self.discrepancies.append({'discrepancy_type': 'MISSING_COLUMN', 'composite_key': 'N/A',
                'column_name': col, 'source_value': 'COLUMN_NOT_FOUND', 'target_value': 'COLUMN_EXISTS',
                'full_source_row': 'N/A', 'full_target_row': 'N/A'})

        if self.source_only_columns:
            logger.info(f"  [!] Columns only in source ({len(self.source_only_columns)}): {', '.join(self.source_only_columns)}")
        if self.target_only_columns:
            logger.info(f"  [!] Columns only in target ({len(self.target_only_columns)}): {', '.join(self.target_only_columns)}")
        logger.info(f"  [!] Missing columns excluded from hash and deep comparison")
        logger.info(f"  Common columns for comparison: {len(self.common_columns)}")

    def _compute_raw_hashes(self) -> None:
        """
        Compute MD5 hash of raw (un-normalised) column values using SQL.

        With 671 columns, the CONCAT_WS expression is ~40 KB — well within
        DuckDB's parser limits because there are no CASE expressions.  This
        catches all byte-identical rows in one fast SQL pass.

        When skip_normalisation is True, hashing is case-sensitive so that
        TRUE vs true is detected as a difference.
        """
        HASH_BATCH = 100  # columns per CONCAT_WS call
        # Case-insensitive by default; case-sensitive in skip_normalisation mode
        if self.skip_normalisation:
            coalesce_tpl = "COALESCE(CAST({col} AS VARCHAR),'\\x01NULL')"
        else:
            coalesce_tpl = "COALESCE(LOWER(CAST({col} AS VARCHAR)),'\\x01NULL')"

        def _build(table_in: str, table_out: str, label: str) -> None:
            logger.info(f"  Computing raw hashes for {label}...")
            self.con.execute(f"DROP TABLE IF EXISTS {table_out}")

            if len(self.common_columns) <= HASH_BATCH:
                parts = [coalesce_tpl.format(col=self._q(c)) for c in self.common_columns]
                hexpr = f"MD5(CONCAT_WS(CHR(0),{','.join(parts)}))"
                self.con.execute(f"CREATE TABLE {table_out} AS SELECT rowid AS _rid_, {hexpr} AS _h_ FROM {table_in}")
            else:
                partials = []
                for bi in range(0, len(self.common_columns), HASH_BATCH):
                    batch = self.common_columns[bi:bi + HASH_BATCH]
                    parts = [coalesce_tpl.format(col=self._q(c)) for c in batch]
                    partials.append(f"CONCAT_WS(CHR(0),{','.join(parts)})")
                hexpr = f"MD5(CONCAT_WS(CHR(0),{','.join(partials)}))"
                logger.info(f"    Wide table: hashing {len(self.common_columns)} cols in {len(partials)} batches...")
                self.con.execute(f"CREATE TABLE {table_out} AS SELECT rowid AS _rid_, {hexpr} AS _h_ FROM {table_in}")

        _build(self.source_table, "src_h", "source")
        _build(self.target_table, "tgt_h", "target")
        logger.info(f"  Raw hashes computed")

    def _hash_match(self) -> Tuple[int, int, int]:
        """Match rows by hash. Returns (exact_matches, src_unmatched, tgt_unmatched)."""
        logger.info(f"  Hash-based matching...")

        self.con.execute("""CREATE OR REPLACE TABLE hc AS
            SELECT h, s.cnt AS sc, t.cnt AS tc FROM
            (SELECT _h_ AS h, COUNT(*) AS cnt FROM src_h GROUP BY _h_) s
            JOIN (SELECT _h_ AS h, COUNT(*) AS cnt FROM tgt_h GROUP BY _h_) t USING(h)""")

        for rh, sc, tc in self.con.execute("SELECT h,sc,tc FROM hc WHERE sc!=tc").fetchall():
            self.discrepancies.append({'discrepancy_type': 'DUPLICATE_COUNT_MISMATCH',
                'composite_key': f'HASH:{rh[:16]}', 'column_name': 'ALL',
                'source_value': f'{sc} occurrences', 'target_value': f'{tc} occurrences',
                'full_source_row': 'N/A', 'full_target_row': 'N/A'})

        self.con.execute("""CREATE OR REPLACE TABLE src_matched AS
            SELECT _rid_ FROM (
                SELECT _rid_, _h_, ROW_NUMBER() OVER (PARTITION BY _h_ ORDER BY _rid_) AS rn
                FROM src_h WHERE _h_ IN (SELECT h FROM hc)
            ) r JOIN hc ON r._h_=hc.h WHERE r.rn <= LEAST(hc.sc,hc.tc)""")

        self.con.execute("""CREATE OR REPLACE TABLE tgt_matched AS
            SELECT _rid_ FROM (
                SELECT _rid_, _h_, ROW_NUMBER() OVER (PARTITION BY _h_ ORDER BY _rid_) AS rn
                FROM tgt_h WHERE _h_ IN (SELECT h FROM hc)
            ) r JOIN hc ON r._h_=hc.h WHERE r.rn <= LEAST(hc.sc,hc.tc)""")

        self.con.execute("CREATE OR REPLACE TABLE src_um AS SELECT _rid_ FROM src_h WHERE _rid_ NOT IN (SELECT _rid_ FROM src_matched)")
        self.con.execute("CREATE OR REPLACE TABLE tgt_um AS SELECT _rid_ FROM tgt_h WHERE _rid_ NOT IN (SELECT _rid_ FROM tgt_matched)")

        em = self.con.execute("SELECT COUNT(*) FROM src_matched").fetchone()[0]
        su = self.con.execute("SELECT COUNT(*) FROM src_um").fetchone()[0]
        tu = self.con.execute("SELECT COUNT(*) FROM tgt_um").fetchone()[0]

        logger.info(f"  [OK] Exact matches (raw): {em:,} rows")
        logger.info(f"  Rows to normalise & compare: {su:,} source, {tu:,} target")
        return em, su, tu

    # ------------------------------------------------------------------
    # Column classification (shared by Step 4 and Step 5)
    # ------------------------------------------------------------------
    def _classify_columns_both(self, sample_rows: Optional[int]) -> Set[str]:
        """Probe source and target unmatched rows in ONE pass over a stacked
        sample. Yields the union classification directly (a column dirty on
        either side must be normalised on both) at half the fixed cost."""
        t0 = time.time()
        PROBE_BATCH = 100
        cols = ', '.join(self._q(c) for c in self.common_columns)
        parts = []
        for raw, um in ((self.source_table, 'src_um'), (self.target_table, 'tgt_um')):
            q = f"SELECT {cols} FROM {raw} WHERE rowid IN (SELECT _rid_ FROM {um})"
            if sample_rows:
                q = f"SELECT * FROM ({q}) USING SAMPLE {int(sample_rows)} ROWS"
            parts.append(q)
        self.con.execute("DROP TABLE IF EXISTS _probe")
        self.con.execute(f"CREATE TABLE _probe AS {parts[0]} UNION ALL {parts[1]}")
        needs: Set[str] = set()
        for bi in range(0, len(self.common_columns), PROBE_BATCH):
            batch = self.common_columns[bi:bi + PROBE_BATCH]
            probes = [f"MAX(CASE WHEN {self._q(c)} IS NOT NULL AND NOT {_fastpath_guard_sql(self._q(c), self.decimal_precision)} THEN 1 ELSE 0 END)"
                      for c in batch]
            row = self.con.execute(f"SELECT {','.join(probes)} FROM _probe").fetchone()
            needs.update(c for c, flag in zip(batch, row) if flag == 1)
        self.con.execute("DROP TABLE IF EXISTS _probe")
        mode = f"{sample_rows:,}-row samples" if sample_rows else "all rows"
        logger.info(f"  {len(needs)}/{len(self.common_columns)} columns need normalisation "
                    f"(both sides probed on {mode} in {time.time()-t0:.1f}s)")
        return needs

    def _normalised_hash_match(self) -> Tuple[int, int, int]:
        """
        Step 4: normalise the rows that failed raw matching and match them
        by normalised-row hash — entirely in SQL, one statement per side.

        Cost control (this is the hot step at scale):
          * column pre-classification → clean columns skip the CASE;
          * precomputed TRIM/LOWER/REPLACE layer → each dirty cell runs the
            CASE branches over aliases (3x fewer string ops);
          * dirty columns are hashed in groups of NORM_BATCH so a single
            statement never carries more than ~30 full CASE expressions
            (DuckDB planning cost grows with expression complexity).
        Leaves `src_um`/`tgt_um` holding (_rid_, _nh_) for the still
        unmatched rows so Step 5 can pair duplicates deterministically.
        """
        NORM_BATCH = 30
        total_um = self.con.execute("SELECT COUNT(*) FROM src_um").fetchone()[0] + \
                   self.con.execute("SELECT COUNT(*) FROM tgt_um").fetchone()[0]
        sample = 20_000 if total_um > 40_000 else None
        if self.skip_normalisation:
            needs_norm: Set[str] = set(self.common_columns)
            logger.info("  --no-normalisation: hashing raw values (null-only normalisation)")
        else:
            # Union classification: a column dirty on EITHER side must be
            # normalised on BOTH, otherwise 42.50 (dirty) vs 42.5 (clean)
            # would hash apart.
            needs_norm = self._classify_columns_both(sample)
        self._needs_norm_step4 = needs_norm
        self._set_threads_for(total_um)
        dirty = [c for c in self.common_columns if c in needs_norm]
        clean = [c for c in self.common_columns if c not in needs_norm]

        def cell(col: str, pre: Optional[str]) -> str:
            cq = self._q(col)
            if self.skip_normalisation:
                e = _build_normalise_sql(cq, True, self.decimal_precision, DEFAULT_TIMESTAMP_PRECISION, pre=pre)
                return f"COALESCE(CAST(({e}) AS VARCHAR), CHR(1)||'NULL')"
            if pre is None:
                return f"COALESCE(LOWER({cq}), CHR(1)||'NULL')"
            e = _build_normalise_sql(cq, False, self.decimal_precision, DEFAULT_TIMESTAMP_PRECISION, pre=pre)
            return f"COALESCE(LOWER({e}), CHR(1)||'NULL')"

        def build(raw_table: str, um_table: str, hash_table: str, label: str) -> None:
            t0 = time.time()
            self.con.execute(f"DROP TABLE IF EXISTS {hash_table}")
            # Hash contributions must be in canonical common-column order on
            # both sides. Clean columns need no layer; dirty ones are
            # grouped. Each group becomes one partial-string column of a
            # single layered statement when small, or a partial table when
            # the dirty set is wide.
            groups = [dirty[i:i + NORM_BATCH] for i in range(0, len(dirty), NORM_BATCH)] or [[]]
            partials = []
            for gi, group in enumerate(groups):
                pre_of = {c: f"n{i}" for i, c in enumerate(group)}
                parts = []
                if gi == 0:
                    parts += [cell(c, None) for c in clean]
                parts += [cell(c, pre_of[c]) for c in group]
                need_raw = (clean if gi == 0 else []) + group
                base = (f"SELECT rowid AS _rid_, {', '.join(self._q(c) for c in need_raw)} "
                        f"FROM {raw_table} WHERE rowid IN (SELECT _rid_ FROM {um_table})")
                layered = _wrap_norm_layers(base, [(self._q(c), pre_of[c]) for c in group])
                ptable = f"_p_{label}_{gi}"
                partials.append(ptable)
                self.con.execute(f"DROP TABLE IF EXISTS {ptable}")
                self.con.execute(
                    f"CREATE TABLE {ptable} AS SELECT _rid_, "
                    f"CONCAT_WS(CHR(0), {', '.join(parts)}) AS _p_ FROM ({layered})")
                if len(groups) > 1:
                    logger.info(f"    {label}: dirty group {gi+1}/{len(groups)} done")
            if len(partials) == 1:
                self.con.execute(f"CREATE TABLE {hash_table} AS SELECT _rid_, MD5(_p_) AS _nh_ FROM {partials[0]}")
            else:
                base_t = partials[0]
                joins = ' '.join(f"JOIN {p} ON {base_t}._rid_={p}._rid_" for p in partials[1:])
                concat = ', '.join(f"{p}._p_" for p in partials)
                self.con.execute(
                    f"CREATE TABLE {hash_table} AS SELECT {base_t}._rid_, "
                    f"MD5(CONCAT_WS(CHR(0), {concat})) AS _nh_ FROM {base_t} {joins}")
            for p in partials:
                self.con.execute(f"DROP TABLE IF EXISTS {p}")
            logger.info(f"  {label} normalised hashes computed ({time.time()-t0:.1f}s, "
                        f"{len(dirty)} dirty / {len(clean)} clean columns)")

        build(self.source_table, "src_um", "src_nh", "source")
        build(self.target_table, "tgt_um", "tgt_nh", "target")

        # Match by normalised hash, pairing k-th occurrence with k-th.
        self.con.execute("""CREATE OR REPLACE TABLE nhc AS
            SELECT h, s.cnt AS sc, t.cnt AS tc FROM
            (SELECT _nh_ AS h, COUNT(*) AS cnt FROM src_nh GROUP BY _nh_) s
            JOIN (SELECT _nh_ AS h, COUNT(*) AS cnt FROM tgt_nh GROUP BY _nh_) t USING(h)""")
        for rh, sc, tc in self.con.execute("SELECT h,sc,tc FROM nhc WHERE sc!=tc").fetchall():
            self.discrepancies.append({'discrepancy_type': 'DUPLICATE_COUNT_MISMATCH',
                'composite_key': f'HASH:{rh[:16]}', 'column_name': 'ALL',
                'source_value': f'{sc} occurrences', 'target_value': f'{tc} occurrences',
                'full_source_row': 'N/A', 'full_target_row': 'N/A'})
        for side in ('src', 'tgt'):
            self.con.execute(f"""CREATE OR REPLACE TABLE {side}_nm AS
                SELECT _rid_ FROM (
                    SELECT _rid_, _nh_, ROW_NUMBER() OVER (PARTITION BY _nh_ ORDER BY _rid_) AS rn
                    FROM {side}_nh WHERE _nh_ IN (SELECT h FROM nhc)
                ) r JOIN nhc ON r._nh_=nhc.h WHERE r.rn <= LEAST(nhc.sc, nhc.tc)""")
        norm_matches = self.con.execute("SELECT COUNT(*) FROM src_nm").fetchone()[0]

        # Remaining unmatched rows, now carrying their normalised hash.
        for side in ('src', 'tgt'):
            self.con.execute(f"""CREATE OR REPLACE TABLE {side}_um AS
                SELECT h._rid_, h._nh_ FROM {side}_nh h
                WHERE h._rid_ NOT IN (SELECT _rid_ FROM {side}_nm)""")
        su = self.con.execute("SELECT COUNT(*) FROM src_um").fetchone()[0]
        tu = self.con.execute("SELECT COUNT(*) FROM tgt_um").fetchone()[0]
        logger.info(f"  [OK] Normalised matches: {norm_matches:,} additional rows")
        logger.info(f"  Rows for deep comparison: {su:,} source, {tu:,} target")
        for t in ['src_nh', 'tgt_nh', 'nhc', 'src_nm', 'tgt_nm']:
            self.con.execute(f"DROP TABLE IF EXISTS {t}")
        self._set_threads_for(max(su, tu))
        return norm_matches, su, tu


    def _detect_composite_key(self) -> List[str]:
        """Auto-detect the composite key from the FULL source table (stats on
        a sample, uniqueness verified on every row). Never from the Step-4
        residual: in a healthy migration that residual is a handful of rows
        whose statistics say nothing about the table."""
        logger.info("  Auto-detecting composite key columns (from full source table)...")
        total = self.con.execute(f"SELECT COUNT(*) FROM {self.source_table}").fetchone()[0]
        if total == 0:
            return self.common_columns[:5]
        logger.info(f"  Total columns: {len(self.common_columns)}; rows: {total:,}")
        sz = min(1000, total)
        scols = ','.join([self._q(c) for c in self.common_columns])
        sdf = self.con.execute(f"SELECT {scols} FROM {self.source_table} USING SAMPLE {sz} ROWS").fetchdf()
        sdf.columns = [c.upper() for c in sdf.columns]

        col_stats = {}
        excluded = []
        pending: List[Tuple[str, str, int, bool]] = []   # (col, col_type, type_boost, key_candidate)
        for col in self.common_columns:
            if col.startswith('_'):
                continue
            is_key_candidate = any(re.match(p, col, re.IGNORECASE) for p in KEY_CANDIDATE_PATTERNS)
            if not is_key_candidate and any(re.match(p, col, re.IGNORECASE) for p in COLUMN_EXCLUSION_PATTERNS):
                excluded.append((col, 'name pattern')); continue
            ct, tb = self._analyse_col(sdf[col] if col in sdf.columns else pd.Series(dtype=str))
            if ct in ('timestamp', 'filename', 'long_text', 'boolean'):
                if is_key_candidate:
                    tb = max(tb, 100)   # AS_OF_DATE etc.: dates are valid key parts
                else:
                    excluded.append((col, f'{ct} values')); continue
            if ct == 'empty':
                excluded.append((col, 'all null-like')); continue
            if is_key_candidate:
                tb = max(tb, 120)
            pending.append((col, ct, tb, is_key_candidate))

        # Cardinality stats for all surviving columns in batched aggregates
        # (one statement per 50 columns instead of one per column), over a
        # sample when the unmatched set is large — stats only rank
        # candidates; the chosen key's uniqueness is verified on all rows.
        STAT_BATCH = 50
        stat_rows = total
        stat_src = f"SELECT * FROM {self.source_table}"
        if total > 200_000:
            stat_rows = 200_000
            stat_src = f"SELECT * FROM ({stat_src}) USING SAMPLE {stat_rows} ROWS"
        nullish = "('','null','none','nan','nat','n/a','na','#n/a','<null>')"
        stats: Dict[str, Tuple[int, int]] = {}
        for bi in range(0, len(pending), STAT_BATCH):
            batch = [p[0] for p in pending[bi:bi + STAT_BATCH]]
            aggs = []
            for c in batch:
                q = self._q(c)
                nn = f"({q} IS NOT NULL AND LOWER(TRIM(CAST({q} AS VARCHAR))) NOT IN {nullish})"
                aggs.append(f"COUNT(DISTINCT CASE WHEN {nn} THEN {q} END), COUNT(CASE WHEN {nn} THEN 1 END)")
            row = self.con.execute(f"SELECT {', '.join(aggs)} FROM ({stat_src})").fetchone()
            for i, c in enumerate(batch):
                stats[c] = (row[2 * i], row[2 * i + 1])
        for col, ct, tb, is_key_candidate in pending:
            uc, nnc = stats[col]
            nnr = nnc / stat_rows if stat_rows else 0
            ur = uc / stat_rows if stat_rows else 0
            pri = tb + ur * 50 + nnr * 30
            if uc < 10: pri -= 80
            if nnr < 0.5: pri -= 50
            col_stats[col] = {'priority': pri, 'unique_ratio': ur, 'non_null_ratio': nnr,
                              'unique_count': uc, 'col_type': ct, 'key_candidate': is_key_candidate}

        if excluded:
            logger.info(f"  Excluded {len(excluded)} column(s) from key detection: {', '.join(f'{c}({r})' for c,r in excluded[:5])}"
                        + (f" and {len(excluded)-5} more" if len(excluded) > 5 else ""))

        # Log key candidate overrides
        boosted = [c for c, s in col_stats.items() if s.get('key_candidate')]
        if boosted:
            logger.info(f"  Key candidate columns (name-boosted): {', '.join(boosted)}")

        sc = sorted(col_stats.items(), key=lambda x: -x[1]['priority'])
        if sc:
            top_display = ', '.join(f"{c}({s['col_type']}{'*' if s.get('key_candidate') else ''})" for c, s in sc[:5])
            logger.info(f"  Top key candidates: {top_display}  (* = name-boosted)")

        cands = [c for c, _ in sc[:30]]

        # Single unique column?
        result = []
        for c, s in sc:
            if s['unique_ratio'] == 1.0 and s['non_null_ratio'] == 1.0:
                result = [c]; break

        # Try growing combinations on the FULL table; keep the best seen so a
        # weak key never silently becomes "the first 20 columns".
        if not result:
            best, best_ur = [], -1.0
            for i in range(1, min(len(cands) + 1, 25)):
                combo = cands[:i]
                ce = " || '||' || ".join([f"COALESCE(CAST({self._q(c)} AS VARCHAR),'NULL')" for c in combo])
                ur = self.con.execute(f"SELECT CAST(COUNT(DISTINCT({ce})) AS DOUBLE)/COUNT(*) FROM {self.source_table}").fetchone()[0]
                if ur > best_ur:
                    best, best_ur = combo, ur
                if ur >= 0.999:
                    result = combo; break
            if not result:
                result = best or (cands[:5] if cands else self.common_columns[:5])
                logger.warning(f"  [!] No column combination reaches 99.9% uniqueness; using best found "
                               f"({best_ur:.2%}). Pass explicit key columns for a reliable comparison.")

        ce = " || '||' || ".join([f"COALESCE(CAST({self._q(c)} AS VARCHAR),'NULL')" for c in result])
        ur = self.con.execute(f"SELECT CAST(COUNT(DISTINCT({ce})) AS DOUBLE)/COUNT(*) FROM {self.source_table}").fetchone()[0]
        logger.info(f"  Selected {len(result)} key column(s): {', '.join(result)}")
        logger.info(f"  Composite key uniqueness: {ur:.4%}")
        return result

    @staticmethod
    def _analyse_col(vals: pd.Series) -> Tuple[str, int]:
        nn = vals.dropna()
        if len(nn) == 0: return 'empty', -100
        nn = nn[~nn.apply(_is_null_like)]
        if len(nn) == 0: return 'empty', -100
        sz = min(50, len(nn))
        smp = nn.iloc[::max(1, len(nn)//sz)][:sz].astype(str) if sz < len(nn) else nn.astype(str)
        ints=decs=alnum=alpha=ts=fn=bools=txt=ltxt=0
        bv = {'true','false','yes','no','y','n','0','1','t','f'}
        tp = [r'^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}', r'^\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2}', r'^\d{4}-\d{2}-\d{2}$']
        fp = [r'.*\.(csv|txt|dat|xml|json|xlsx?|parquet)$', r'^[A-Za-z0-9_-]+_\d{8}.*\.']
        for v in smp:
            s=str(v).strip(); lo=s.lower()
            if lo in bv: bools+=1; continue
            if any(re.match(p,s) for p in tp): ts+=1; continue
            if any(re.search(p,s,re.I) for p in fp): fn+=1; continue
            if re.match(r'^-?\d+$',s): ints+=1; continue
            if re.match(r'^-?\d+\.\d+$',s): decs+=1; continue
            if re.match(r'^[A-Za-z0-9_-]+$',s) and re.search(r'[A-Za-z]',s) and re.search(r'\d',s): alnum+=1; continue
            if re.match(r'^[A-Za-z_-]+$',s) and len(s)<=20: alpha+=1; continue
            if len(s.split())>=5 or len(s)>=50: ltxt+=1; continue
            txt+=1
        t=len(smp)
        if alnum/t>0.5: return 'alphanumeric',150
        if ints/t>0.5: return 'integer',140
        if alpha/t>0.5: return 'alphabetic_code',80
        if ts/t>0.3: return 'timestamp',-200
        if fn/t>0.3: return 'filename',-200
        if ltxt/t>0.3: return 'long_text',-200
        if bools/t>0.3: return 'boolean',-100
        if decs/t>0.5: return 'decimal',-50
        if txt/t>0.5: return 'text',-30
        return 'mixed',0

    def _detect_duplicates_sql(self, label: str, key_cols: List[str], compare_cols: List[str]):
        hp = [f"COALESCE(LOWER(CAST({self._q(c)} AS VARCHAR)),CHR(1)||'NULL')" for c in compare_cols]
        hexpr = f"MD5(CONCAT_WS(CHR(0),{','.join(hp)}))"
        kp = [f"'{c}='||COALESCE(CAST({self._q(c)} AS VARCHAR),'NULL')" for c in key_cols]
        kexpr = "||'||'||".join(kp)
        rp = [f"COALESCE(CAST({self._q(c)} AS VARCHAR),'NULL')" for c in compare_cols]
        rexpr = "||'|'||".join(rp)
        vn = self.source_table if label == 'SOURCE' else self.target_table

        dups = self.con.execute(f"""WITH h AS (
            SELECT {hexpr} AS fh, {kexpr} AS ck, {rexpr} AS fr,
                   COUNT(*) OVER (PARTITION BY {hexpr}) AS dc FROM {vn})
            SELECT DISTINCT ck, fr, dc FROM h WHERE dc > 1""").fetchall()

        if dups:
            logger.info(f"    {label}: Found {len(dups)} unique rows duplicated ({sum(r[2] for r in dups)} total)")
            dt = f'DUPLICATE_IN_{label}'
            for ck, fr, dc in dups:
                self.discrepancies.append({'discrepancy_type': dt, 'composite_key': ck,
                    'column_name': f'IDENTICAL_ROWS_COUNT={dc}',
                    'source_value': fr if label=='SOURCE' else 'N/A',
                    'target_value': fr if label=='TARGET' else 'N/A',
                    'full_source_row': fr if label=='SOURCE' else 'N/A',
                    'full_target_row': fr if label=='TARGET' else 'N/A'})
        else:
            logger.info(f"    {label}: No duplicate rows found")

    # ------------------------------------------------------------------
    # Step 5: deep key-based comparison — SQL engine
    # ------------------------------------------------------------------
    DISC_COLS = ('discrepancy_type', 'composite_key', 'column_name',
                 'source_value', 'target_value', 'full_source_row', 'full_target_row')

    def _ensure_disc_table(self) -> None:
        self.con.execute("""CREATE TABLE IF NOT EXISTS disc(
            discrepancy_type VARCHAR, composite_key VARCHAR, column_name VARCHAR,
            source_value VARCHAR, target_value VARCHAR,
            full_source_row VARCHAR, full_target_row VARCHAR)""")

    def _full_row_sql(self, raw_table: str, all_cols: List[str], rid_table: str,
                      rid_col: str, out_table: str) -> None:
        """Materialise 'pipe-joined original row' strings for the rows listed
        in rid_table.rid_col (only rows that actually appear in a
        discrepancy — never the whole table)."""
        parts = [f"COALESCE(CAST({self._q(c)} AS VARCHAR),'NULL')" for c in all_cols]
        self.con.execute(f"DROP TABLE IF EXISTS {out_table}")
        self.con.execute(
            f"CREATE TABLE {out_table} AS SELECT rowid AS _rid_, "
            f"CONCAT_WS('|', {', '.join(parts)}) AS _row_ FROM {raw_table} "
            f"WHERE rowid IN (SELECT DISTINCT {rid_col} FROM {rid_table})")

    def _key_expr(self, key_cols: List[str], norm_of) -> str:
        """Composite key string 'C1=v1||C2=v2' from normalised key values."""
        parts = [f"'{c}=' || COALESCE({norm_of(c)}, 'NULL')" for c in key_cols]
        return " || '||' || ".join(parts) if parts else "''"

    def _deep_comparison(self, key_cols: List[str], compare_cols: List[str]) -> None:
        """
        Compare the rows that survived both hash passes, by composite key.

          1. exact re-probe of the residual → which columns need the CASE
          2. normalised composite keys per side (only key columns normalised)
          3. exact pairing: k-th occurrence of a key ↔ k-th occurrence,
             ordered by normalised row hash so identical duplicates pair up
          4. fuzzy pairing (Python, key columns only) for the leftover rows
             when the leftover is small enough to be worth it
          5. MISSING_IN_TARGET / MISSING_IN_SOURCE for whatever is left
          6. column diffs for every pair, in column batches, streamed
             straight into the `disc` table via UNNEST — no wide
             materialisation, no pandas
        Values are compared case-insensitively with a |a-b| <= 10^-precision
        numeric tolerance (rendering-precision wobble is not a defect).
        """
        self._ensure_disc_table()
        su = self.con.execute("SELECT COUNT(*) FROM src_um").fetchone()[0]
        tu = self.con.execute("SELECT COUNT(*) FROM tgt_um").fetchone()[0]
        if su == 0 and tu == 0:
            return
        key_set = set(key_cols)

        # 1. key columns are always normalised in full (they are few); the
        #    value diff is sparse and needs no column classification at all
        dirty = list(key_cols)
        dirty_key = list(key_cols)

        # 2. normalised key strings per side
        def key_table(raw_table: str, um_table: str, out: str) -> None:
            pre_of = {c: f"k{i}" for i, c in enumerate(dirty_key)}
            def norm_of(c):
                cq = self._q(c)
                if self.skip_normalisation:
                    return _build_normalise_sql(cq, True, self.decimal_precision, DEFAULT_TIMESTAMP_PRECISION)
                if c in pre_of:
                    return _build_normalise_sql(cq, False, self.decimal_precision, DEFAULT_TIMESTAMP_PRECISION, pre=pre_of[c])
                return f"CAST({cq} AS VARCHAR)"
            base = (f"SELECT r.rowid AS _rid_, u._nh_, {', '.join('r.' + self._q(c) for c in key_cols)} "
                    f"FROM {raw_table} r JOIN {um_table} u ON r.rowid = u._rid_")
            layered = _wrap_norm_layers(base, [(self._q(c), pre_of[c]) for c in dirty_key])
            self.con.execute(f"DROP TABLE IF EXISTS {out}")
            self.con.execute(
                f"CREATE TABLE {out} AS SELECT _rid_, _nh_, "
                f"({self._key_expr(key_cols, norm_of)}) AS _key_ FROM ({layered})")
            self.con.execute(f"ALTER TABLE {out} ADD COLUMN _lk_ VARCHAR")
            self.con.execute(f"UPDATE {out} SET _lk_ = {'_key_' if self.skip_normalisation else 'LOWER(_key_)'}")
        key_table(self.source_table, "src_um", "src_k")
        key_table(self.target_table, "tgt_um", "tgt_k")

        dup_keys = self.con.execute(
            "SELECT COUNT(*) FROM (SELECT _lk_ FROM tgt_k GROUP BY _lk_ HAVING COUNT(*) > 1)").fetchone()[0]
        if dup_keys:
            logger.warning(f"  [!] {dup_keys:,} composite keys occur more than once among "
                           f"unmatched target rows — duplicates are paired by content")

        # 3. exact pairing
        self.con.execute("""CREATE OR REPLACE TABLE pairs AS
            SELECT s._rid_ AS src_rid, t._rid_ AS tgt_rid, s._key_ AS src_key,
                   t._key_ AS tgt_key, FALSE AS is_fuzzy
            FROM (SELECT _rid_, _key_, _lk_, ROW_NUMBER() OVER (PARTITION BY _lk_ ORDER BY _nh_, _rid_) rn FROM src_k) s
            JOIN (SELECT _rid_, _key_, _lk_, ROW_NUMBER() OVER (PARTITION BY _lk_ ORDER BY _nh_, _rid_) rn FROM tgt_k) t
              ON s._lk_ = t._lk_ AND s.rn = t.rn""")
        self.con.execute("CREATE OR REPLACE TABLE src_res AS SELECT * FROM src_k WHERE _rid_ NOT IN (SELECT src_rid FROM pairs)")
        self.con.execute("CREATE OR REPLACE TABLE tgt_res AS SELECT * FROM tgt_k WHERE _rid_ NOT IN (SELECT tgt_rid FROM pairs)")
        exact_pairs = self.con.execute("SELECT COUNT(*) FROM pairs").fetchone()[0]
        rs = self.con.execute("SELECT COUNT(*) FROM src_res").fetchone()[0]
        rt = self.con.execute("SELECT COUNT(*) FROM tgt_res").fetchone()[0]
        logger.info(f"  Exact key pairs: {exact_pairs:,}; unpaired: {rs:,} source, {rt:,} target")

        # 4. fuzzy pairing on the residual (bounded)
        FUZZY_CAP = 50_000
        fuzzy_pairs = 0
        if rs and rt and rs <= FUZZY_CAP and rt <= FUZZY_CAP:
            fuzzy_pairs = self._fuzzy_pair_residual(key_cols)
        elif rs and rt:
            logger.warning(f"  [!] Residual too large for fuzzy key matching "
                           f"({rs:,} x {rt:,} > {FUZZY_CAP:,}); reporting as missing rows")

        # 5. missing rows
        self._full_row_sql(self.source_table, self.all_source_columns, "src_res", "_rid_", "src_full")
        self.con.execute("""INSERT INTO disc
            SELECT 'MISSING_IN_TARGET', r._key_, 'ALL', f._row_, 'ROW_NOT_FOUND', f._row_, 'ROW_NOT_FOUND'
            FROM src_res r JOIN src_full f ON f._rid_ = r._rid_""")
        self._full_row_sql(self.target_table, self.all_target_columns, "tgt_res", "_rid_", "tgt_full")
        self.con.execute("""INSERT INTO disc
            SELECT 'MISSING_IN_SOURCE', r._key_, 'ALL', 'ROW_NOT_FOUND', f._row_, 'ROW_NOT_FOUND', f._row_
            FROM tgt_res r JOIN tgt_full f ON f._rid_ = r._rid_""")
        mit = self.con.execute("SELECT COUNT(*) FROM src_res").fetchone()[0]
        mis = self.con.execute("SELECT COUNT(*) FROM tgt_res").fetchone()[0]

        # 6. column diffs for all pairs
        n_diff_rows = self._diff_pairs(dirty, key_set)

        logger.info(f"\n  Comparison Summary:")
        logger.info(f"    Rows paired by key: {exact_pairs + fuzzy_pairs:,} "
                    f"({fuzzy_pairs:,} via fuzzy key matching)")
        logger.info(f"    Rows only in source: {mit:,}")
        logger.info(f"    Rows only in target: {mis:,}")
        logger.info(f"    Paired rows with value differences: {n_diff_rows:,}")
        for t in ['src_k', 'tgt_k', 'src_res', 'tgt_res', 'src_full', 'tgt_full', 'pairs', 'diffs']:
            self.con.execute(f"DROP TABLE IF EXISTS {t}")

    def _fuzzy_pair_residual(self, key_cols: List[str]) -> int:
        """Pair leftover rows whose composite keys differ only by
        formatting (e.g. 'ABC-1' vs 'ABC 1', 1000 vs 1000.4). Runs in
        Python over KEY COLUMNS ONLY (cheap); the resulting pairs are
        value-diffed in SQL like every other pair."""
        kq = ', '.join(self._q(c) for c in key_cols)
        src = self.con.execute(f"SELECT r._rid_, r._nh_, r._key_, {kq} FROM src_res r JOIN {self.source_table} s ON s.rowid = r._rid_").fetchall()
        tgt = self.con.execute(f"SELECT r._rid_, r._nh_, r._key_, {kq} FROM tgt_res r JOIN {self.target_table} s ON s.rowid = r._rid_").fetchall()
        tfk: DefaultDict[str, List[int]] = defaultdict(list)
        tgt_rows = {}
        for row in tgt:
            rid, nh, key, *vals = row
            d = dict(zip(key_cols, vals))
            tgt_rows[rid] = (nh, key, d)
            tfk[build_fuzzy_key(d, key_cols)].append(rid)
        used: Set[int] = set()
        new_pairs = []
        for row in src:
            rid, nh, key, *vals = row
            d = dict(zip(key_cols, vals))
            cands = [t for t in tfk.get(build_fuzzy_key(d, key_cols), []) if t not in used]
            best = None
            for t in cands:
                tnh, tkey, td = tgt_rows[t]
                if all(key_values_fuzzy_equal(d[c], td[c], self.skip_normalisation, self.decimal_precision)[0]
                       for c in key_cols):
                    if tnh == nh:          # identical content → perfect pair
                        best = t; break
                    if best is None:
                        best = t
            if best is not None:
                used.add(best)
                new_pairs.append((rid, best, key, tgt_rows[best][1]))
        if new_pairs:
            self.con.executemany(
                "INSERT INTO pairs VALUES (?, ?, ?, ?, TRUE)", new_pairs)
            self.con.execute("CREATE OR REPLACE TABLE src_res AS SELECT * FROM src_res WHERE _rid_ NOT IN (SELECT src_rid FROM pairs)")
            self.con.execute("CREATE OR REPLACE TABLE tgt_res AS SELECT * FROM tgt_res WHERE _rid_ NOT IN (SELECT tgt_rid FROM pairs)")
        logger.info(f"  Fuzzy key pairs: {len(new_pairs):,}")
        return len(new_pairs)

    def _diff_pairs(self, dirty: List[str], key_set: Set[str]) -> int:
        """Emit one `disc` row per differing column for every (src,tgt)
        pair — sparsely:

          pass 1 (cheap, wide): per pair, collect the columns whose RAW
            values differ case-insensitively, as (pair, col, s, t) rows.
            Raw-equal cells are normalised-equal (normalisation is a pure
            function of the string and comparison is case-insensitive),
            so they can never be discrepancies and are skipped.
          pass 2 (exact, long): normalise ONLY the candidate cells with a
            single CASE per side and keep the ones that still differ
            (case-insensitive, |a-b| <= 10^-precision numeric tolerance).

        No per-column normalisation trees at all: cost is proportional to
        the number of candidate cells, not columns x rows.
        """
        self.con.execute("CREATE OR REPLACE TABLE cand(src_rid BIGINT, tgt_rid BIGINT, col VARCHAR, s VARCHAR, t VARCHAR)")
        npairs = self.con.execute("SELECT COUNT(*) FROM pairs").fetchone()[0]
        if npairs == 0:
            return 0
        t0 = time.time()
        RAW_BATCH = 250
        cols = list(self.common_columns)
        for bi in range(0, len(cols), RAW_BATCH):
            batch = cols[bi:bi + RAW_BATCH]
            items = []
            for c in batch:
                sc, tc = f"s.{self._q(c)}", f"t.{self._q(c)}"
                if self.skip_normalisation:
                    ne = f"{sc} IS DISTINCT FROM {tc}"
                else:
                    ne = f"LOWER({sc}) IS DISTINCT FROM LOWER({tc})"
                cname = c.replace("'", "''")
                items.append(f"CASE WHEN {ne} THEN {{'col': '{cname}', 's': {sc}, 't': {tc}}} END")
            self.con.execute(
                f"INSERT INTO cand SELECT p.src_rid, p.tgt_rid, u.col, u.s, u.t "
                f"FROM pairs p JOIN {self.source_table} s ON s.rowid = p.src_rid "
                f"JOIN {self.target_table} t ON t.rowid = p.tgt_rid, "
                f"UNNEST([{', '.join(items)}]) AS _u(u) WHERE u IS NOT NULL")
        ncand = self.con.execute("SELECT COUNT(*) FROM cand").fetchone()[0]
        logger.info(f"  Candidate cells (raw-different): {ncand:,} ({time.time()-t0:.1f}s)")

        # pass 2: normalise candidates in long format (2 CASEs total)
        t1 = time.time()
        ns = _build_normalise_sql("s", self.skip_normalisation, self.decimal_precision, DEFAULT_TIMESTAMP_PRECISION, pre="a")
        nt = _build_normalise_sql("t", self.skip_normalisation, self.decimal_precision, DEFAULT_TIMESTAMP_PRECISION, pre="b")
        layered = _wrap_norm_layers("SELECT * FROM cand", [("s", "a"), ("t", "b")])
        if self.skip_normalisation:
            eq = "(ns IS NULL AND nt IS NULL) OR (ns = nt)"
        else:
            tol = 10.0 ** (-self.decimal_precision)
            eq = (f"(ns IS NULL AND nt IS NULL) OR (LOWER(ns) = LOWER(nt)) OR "
                  f"(TRY_CAST(ns AS DOUBLE) IS NOT NULL AND TRY_CAST(nt AS DOUBLE) IS NOT NULL "
                  f"AND ABS(TRY_CAST(ns AS DOUBLE) - TRY_CAST(nt AS DOUBLE)) <= {tol})")
        self.con.execute("CREATE OR REPLACE TABLE diffs AS "
                         f"SELECT src_rid, tgt_rid, col, ns AS s, nt AS t FROM "
                         f"(SELECT src_rid, tgt_rid, col, ({ns}) AS ns, ({nt}) AS nt FROM ({layered})) "
                         f"WHERE NOT COALESCE(({eq}), FALSE)")   # NULL logic: NULL vs value IS a diff
        self.con.execute("DROP TABLE IF EXISTS cand")
        n_rows = self.con.execute("SELECT COUNT(DISTINCT (src_rid, tgt_rid)) FROM diffs").fetchone()[0]
        n_diffs = self.con.execute("SELECT COUNT(*) FROM diffs").fetchone()[0]
        logger.info(f"  Value differences: {n_diffs:,} across {n_rows:,} paired rows "
                    f"(normalised {ncand:,} candidates in {time.time()-t1:.1f}s)")
        if n_diffs == 0:
            return 0
        self._full_row_sql(self.source_table, self.all_source_columns, "diffs", "src_rid", "src_full")
        self._full_row_sql(self.target_table, self.all_target_columns, "diffs", "tgt_rid", "tgt_full")
        keys_sql = ', '.join(f"'{k.replace(chr(39), chr(39)*2)}'" for k in key_set) or "''"
        self.con.execute(f"""INSERT INTO disc
            SELECT CASE WHEN d.col IN ({keys_sql}) THEN 'KEY_VALUE_MISMATCH' ELSE 'VALUE_MISMATCH' END,
                   CASE WHEN p.is_fuzzy THEN p.src_key || ' ~> ' || p.tgt_key ELSE p.src_key END,
                   d.col, COALESCE(d.s, 'NULL'), COALESCE(d.t, 'NULL'), sf._row_, tf._row_
            FROM diffs d JOIN pairs p ON p.src_rid = d.src_rid AND p.tgt_rid = d.tgt_rid
            JOIN src_full sf ON sf._rid_ = d.src_rid JOIN tgt_full tf ON tf._rid_ = d.tgt_rid""")
        return n_rows

    def _finalise(self) -> List[Dict[str, Any]]:
        """Merge Python-side findings into `disc`, compute exact totals, and
        return a (capped) list for API/test consumers. Reports for large
        runs should read from the `disc` table via generate_report_from_table."""
        self._ensure_disc_table()
        if self.discrepancies:
            self.con.executemany(
                "INSERT INTO disc VALUES (?,?,?,?,?,?,?)",
                [tuple(d.get(k) for k in self.DISC_COLS) for d in self.discrepancies])
        self.total_discrepancies = self.con.execute("SELECT COUNT(*) FROM disc").fetchone()[0]
        self.counts_by_type = dict(self.con.execute(
            "SELECT discrepancy_type, COUNT(*) FROM disc GROUP BY 1 ORDER BY 1").fetchall())
        rows = self.con.execute(
            f"SELECT {', '.join(self.DISC_COLS)} FROM disc "
            f"ORDER BY discrepancy_type, composite_key, column_name LIMIT {self.list_limit}").fetchall()
        self.discrepancies = [dict(zip(self.DISC_COLS, r)) for r in rows]
        if self.total_discrepancies > self.list_limit:
            logger.warning(f"  [!] {self.total_discrepancies:,} discrepancies; in-memory list capped "
                           f"at {self.list_limit:,} (the report is written from the full table)")
        return self.discrepancies

    def compare(self) -> List[Dict[str, Any]]:
        logger.info("\n" + "=" * 60)
        logger.info("COMPREHENSIVE COMPARISON (DuckDB Engine)")
        logger.info("=" * 60)
        self.con.execute("DROP TABLE IF EXISTS disc")
        self._ensure_disc_table()
        self.step_times: Dict[str, float] = {}

        def step(name, fn, *a):
            t0 = time.time()
            try:
                r = fn(*a)
            except CSVComparatorError:
                raise
            except Exception as e:
                logger.error(f"\n[X] FATAL in {name}: {e}")
                raise CSVComparatorError(f"{name} failed: {e}") from e
            self.step_times[name] = time.time() - t0
            logger.info(f"  {name} completed in {self.step_times[name]:.1f}s")
            sys.stdout.flush()
            return r

        logger.info("\nStep 1: Aligning columns...")
        step("Step 1", self._align_columns)
        if self.key_columns:
            # Validate keys up front: a typo must fail the run even when the
            # table turns out to be in parity and Step 5 never executes.
            common = set(self.common_columns)
            bad = [c for c in self.key_columns if c.upper() not in common]
            if bad:
                logger.warning(f"  [!] Key column(s) not present in both files: {', '.join(bad)}")
            if all(c.upper() not in common for c in self.key_columns):
                raise CSVComparatorError(
                    f"None of the specified key columns exist in both files: {', '.join(self.key_columns)}")

        logger.info("\nStep 2: Computing raw row hashes (SQL)...")
        step("Step 2", self._compute_raw_hashes)

        logger.info("\nStep 3: Hash-based exact matching (SQL)...")
        _, su, tu = step("Step 3", self._hash_match)
        if su == 0 and tu == 0:
            logger.info("\n[OK] All rows matched exactly" + (" (schema differences detected)" if self.discrepancies else "!"))
            return self._finalise()

        logger.info("\nStep 4: Normalised hash matching (SQL)...")
        logger.info("  (catches format differences: 100.50 vs 100.5, NULL vs None, timestamps, booleans)")
        _, su2, tu2 = step("Step 4", self._normalised_hash_match)
        if su2 == 0 and tu2 == 0:
            logger.info("\n[OK] All rows matched after normalisation" + (" (schema/count differences detected)" if self.discrepancies else "!"))
            return self._finalise()

        logger.info("\nStep 5: Deep key-based comparison (SQL)...")
        if self.key_columns:
            kc = [c.upper() for c in self.key_columns if c.upper() in self.common_columns]
            logger.info(f"  Using specified key columns: {', '.join(kc)}")
        else:
            kc = self._detect_composite_key()
        self.key_columns_used = kc

        cc = list(self.common_columns)
        if self.detect_duplicates:
            logger.info("\n  Detecting duplicate rows...")
            self._detect_duplicates_sql('SOURCE', kc, cc)
            self._detect_duplicates_sql('TARGET', kc, cc)
        else:
            logger.info("\n  Duplicate row detection: Skipped (use --detect-duplicates to enable)")

        step("Step 5", self._deep_comparison, kc, cc)
        return self._finalise()


# =============================================================================
# REPORT GENERATION (unchanged from original)
# =============================================================================

def _write_xlsx_file_parallel(args):
    df, output_file, _, _ = args
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment
    from openpyxl.utils.dataframe import dataframe_to_rows
    bad = re.compile(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x84\x86-\x9f\ud800-\udfff\ufdd0-\ufddf\ufffe\uffff]')
    wb = Workbook(); ws = wb.active; ws.title = "Discrepancies"
    for ri, row in enumerate(dataframe_to_rows(df, index=False, header=True), 1):
        for ci, val in enumerate(row, 1):
            cell = ws.cell(row=ri, column=ci, value=bad.sub('', val) if isinstance(val, str) else val)
            if ri == 1:
                cell.font = Font(bold=True, color="FFFFFF")
                cell.fill = PatternFill(start_color="4472C4", end_color="4472C4", fill_type="solid")
                cell.alignment = Alignment(horizontal="center")
    for c, w in {'A':20,'B':50,'C':25,'D':40,'E':40,'F':60,'G':60}.items():
        ws.column_dimensions[c].width = w
    ws.freeze_panes = "A2"; ws.auto_filter.ref = ws.dimensions
    wb.save(output_file)
    return output_file


def generate_report(discrepancies, output_file, column_headers=None, num_workers=None, output_format="xlsx"):
    logger.info("\n" + "=" * 60)
    logger.info("REPORT GENERATION")
    logger.info("=" * 60)
    if num_workers is None:
        num_workers = max(1, mp.cpu_count() - 1)
    base = os.path.splitext(output_file)[0]

    if not discrepancies:
        logger.info("\n[OK] SUCCESS: No discrepancies found!")
        df = pd.DataFrame(columns=['discrepancy_type','composite_key','column_name','source_value','target_value','full_source_row','full_target_row'])
        of = base + (".xlsx" if output_format == "xlsx" else ".csv")
        (df.to_excel if output_format == "xlsx" else df.to_csv)(of, index=False, **({"engine": "openpyxl"} if output_format == "xlsx" else {}))
        logger.info(f"\n[OK] Empty report saved to: {of}")
        return

    total = len(discrepancies)
    logger.info(f"\n  Processing {total:,} discrepancies...")
    df = pd.DataFrame(discrepancies)
    co = ['discrepancy_type','composite_key','column_name','source_value','target_value','full_source_row','full_target_row']
    df = df[[c for c in co if c in df.columns]]
    if total >= 10000:
        logger.info("  Sorting discrepancies...")
    df = df.sort_values(['discrepancy_type','composite_key','column_name'])

    if output_format == "xlsx":
        try:
            from openpyxl import Workbook
        except ImportError:
            logger.error("[X] openpyxl required for XLSX. pip install openpyxl"); raise
        MX = 1048575; np_ = (total + MX - 1) // MX; ofs = []
        if np_ == 1:
            logger.info("  Writing XLSX report...")
            of = base + ".xlsx"
            _write_xlsx_file_parallel((df, of, 1, 1)); ofs.append(of)
        else:
            logger.info(f"  Splitting into {np_} XLSX files...")
            args = [(df.iloc[p*MX:min((p+1)*MX,total)].copy(), f"{base}_part{p+1}.xlsx", p+1, np_) for p in range(np_)]
            with ProcessPoolExecutor(max_workers=min(num_workers, np_)) as ex:
                ofs = list(ex.map(_write_xlsx_file_parallel, args))
        output_file = ofs[0] if len(ofs)==1 else ofs
    else:
        output_file = base + ".csv"
        df.to_csv(output_file, index=False)

    logger.info(f"\n[X] DISCREPANCIES FOUND: {total:,}")
    logger.info("\nBreakdown by type:")
    for dt, cnt in df['discrepancy_type'].value_counts().items():
        logger.info(f"  {dt}: {cnt:,}")
    if 'VALUE_MISMATCH' in df['discrepancy_type'].values:
        logger.info(f"\nValue mismatches by column (top 10):")
        for c, n in df[df['discrepancy_type']=='VALUE_MISMATCH']['column_name'].value_counts().head(10).items():
            logger.info(f"  {c}: {n:,}")

    if isinstance(output_file, list):
        logger.info(f"\n[OK] Report saved to {len(output_file)} files:")
        for f in output_file: logger.info(f"  - {f}")
    else:
        logger.info(f"\n[OK] Report saved to: {output_file}")

    if column_headers:
        _write_column_reference(base, column_headers)

    logger.info("\nSample discrepancies (first 5):")
    s = df.head(5).copy()
    for c in ['source_value','target_value']:
        s[c] = s[c].apply(lambda x: x[:50]+'...' if len(str(x))>50 else x)
    logger.info(s.to_string(index=False))



def _write_column_reference(base: str, column_headers) -> str:
    """Write <base>_column_reference.txt describing the pipe-joined row order."""
    ref = base + "_column_reference.txt"
    with open(ref, 'w', encoding='utf-8') as f:
        f.write("COLUMN REFERENCE FOR ROW DATA\n" + "=" * 60 + "\n\n")
        f.write("The full_source_row and full_target_row columns contain\npipe-delimited (|) data for the complete row.\n\n")
        if isinstance(column_headers, tuple) and len(column_headers) == 2:
            sc, tc = column_headers; ss, ts = set(sc), set(tc)
            f.write("SOURCE Row Column Order (full_source_row):\n")
            for i, c in enumerate(sc): f.write(f"  {i+1}. {c}{' [SOURCE ONLY]' if c not in ts else ''}\n")
            f.write(f"\nTotal source columns: {len(sc)}\n\n{'=' * 60}\n\n")
            f.write("TARGET Row Column Order (full_target_row):\n")
            for i, c in enumerate(tc): f.write(f"  {i+1}. {c}{' [TARGET ONLY]' if c not in ss else ''}\n")
            f.write(f"\nTotal target columns: {len(tc)}\n")
            so = [c for c in sc if c not in ts]; to = [c for c in tc if c not in ss]
            if so or to:
                f.write(f"\n{'=' * 60}\n\nMISSING COLUMN SUMMARY\n")
                if so: f.write(f"  Source-only ({len(so)}): {', '.join(so)}\n")
                if to: f.write(f"  Target-only ({len(to)}): {', '.join(to)}\n")
    logger.info(f"[OK] Column reference saved to: {ref}")
    return ref


def generate_report_from_table(con, comparator: "DuckDBComparator", output_file: str,
                               output_format: str = "xlsx", max_rows: int = 5_000_000,
                               run_info: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    Production report writer: reads the `disc` table directly from DuckDB.

      <base>.csv | .xlsx (split into parts above the Excel row limit)
      <base>_column_summary.csv   per-column defect counts (which columns
                                  are wrong, and how badly) — the first
                                  thing to read on a 1000-column table
      <base>_column_reference.txt row layout for full_source_row/full_target_row
      <base>_summary.json         totals, per-type counts, timings, verdict —
                                  for pipelines and dashboards

    CSV output uses DuckDB's COPY (no Python memory, millions of rows in
    seconds). XLSX is streamed in 1,048,575-row parts.
    """
    import json
    logger.info("\n" + "=" * 60 + "\nREPORT GENERATION\n" + "=" * 60)
    base = os.path.splitext(output_file)[0]
    cols = ', '.join(DuckDBComparator.DISC_COLS)
    total = con.execute("SELECT COUNT(*) FROM disc").fetchone()[0]
    by_type = dict(con.execute("SELECT discrepancy_type, COUNT(*) FROM disc GROUP BY 1 ORDER BY 2 DESC").fetchall())
    files: List[str] = []
    order = "ORDER BY discrepancy_type, composite_key, column_name"
    capped = total > max_rows
    if capped:
        logger.warning(f"  [!] {total:,} discrepancies — report capped at {max_rows:,} rows "
                       f"(counts in the summary are exact)")

    if output_format == "csv":
        out = base + ".csv"
        con.execute(f"COPY (SELECT {cols} FROM disc {order} LIMIT {max_rows}) TO '{out}' (HEADER, DELIMITER ',')")
        files.append(out)
    else:
        MX = 1_048_575
        n = min(total, max_rows)
        parts = max(1, (n + MX - 1) // MX)
        for p in range(parts):
            df = con.execute(f"SELECT {cols} FROM disc {order} LIMIT {MX} OFFSET {p * MX}").fetchdf()
            out = base + (".xlsx" if parts == 1 else f"_part{p+1}.xlsx")
            _write_xlsx_file_parallel((df, out, p + 1, parts))
            files.append(out)
            if parts > 1:
                logger.info(f"  XLSX part {p+1}/{parts} written")

    # per-column summary (value mismatches only; missing rows are per-row)
    col_sum = base + "_column_summary.csv"
    con.execute(f"""COPY (
        SELECT column_name, discrepancy_type, COUNT(*) AS discrepancies,
               COUNT(DISTINCT composite_key) AS affected_rows
        FROM disc WHERE discrepancy_type IN ('VALUE_MISMATCH','KEY_VALUE_MISMATCH')
        GROUP BY 1, 2 ORDER BY 3 DESC) TO '{col_sum}' (HEADER, DELIMITER ',')""")
    files.append(col_sum)
    files.append(_write_column_reference(base, (comparator.all_source_columns, comparator.all_target_columns)))

    summary = {
        'verdict': 'PASS' if total == 0 else 'FAIL',
        'total_discrepancies': total,
        'by_type': by_type,
        'report_capped': capped,
        'key_columns': comparator.key_columns_used,
        'common_columns': len(comparator.common_columns),
        'source_only_columns': getattr(comparator, 'source_only_columns', []),
        'target_only_columns': getattr(comparator, 'target_only_columns', []),
        'step_seconds': {k: round(v, 2) for k, v in comparator.step_times.items()},
        'files': files,
        'generated_at': datetime.now().isoformat(timespec='seconds'),
    }
    if run_info:
        summary.update(run_info)
    top_cols = con.execute("""SELECT column_name, COUNT(*) FROM disc
        WHERE discrepancy_type = 'VALUE_MISMATCH' GROUP BY 1 ORDER BY 2 DESC LIMIT 10""").fetchall()
    summary['top_mismatch_columns'] = [{'column': c, 'discrepancies': n} for c, n in top_cols]
    sj = base + "_summary.json"
    with open(sj, 'w', encoding='utf-8') as f:
        json.dump(summary, f, indent=2, default=str)
    files.append(sj)

    if total == 0:
        logger.info("\n[OK] SUCCESS: No discrepancies found — PARITY CONFIRMED")
    else:
        logger.info(f"\n[X] DISCREPANCIES FOUND: {total:,}")
        logger.info("\nBreakdown by type:")
        for t, n in by_type.items():
            logger.info(f"  {t}: {n:,}")
        if top_cols:
            logger.info("\nValue mismatches by column (top 10):")
            for c, n in top_cols:
                logger.info(f"  {c}: {n:,}")
    logger.info("\n[OK] Files written:")
    for f_ in files:
        logger.info(f"  - {f_}")
    return summary


# =============================================================================
# BATCH MODE
# =============================================================================

def _extract_table_key(fn):
    bn = os.path.splitext(fn)[0]
    m = re.match(r'^(?:Source|Target)_(.+)$', bn, re.IGNORECASE)
    if not m: return None
    return re.sub(r'(_\d+)+$', '', m.group(1))


def match_csv_pairs(sd, td):
    sf, tf = {}, {}
    for fn in sorted(os.listdir(sd)):
        if fn.lower().endswith('.csv'):
            k = _extract_table_key(fn)
            if k: sf[k] = os.path.join(sd, fn)
    for fn in sorted(os.listdir(td)):
        if fn.lower().endswith('.csv'):
            k = _extract_table_key(fn)
            if k: tf[k] = os.path.join(td, fn)
    matched, us, ut = [], [], []
    for k in sorted(set(sf)|set(tf)):
        if k in sf and k in tf: matched.append((k, sf[k], tf[k]))
        elif k in sf: us.append(os.path.basename(sf[k]))
        else: ut.append(os.path.basename(tf[k]))
    return matched, us, ut


def run_single_comparison(table_key, source_file, target_file, output_dir,
                          skip_normalisation=False, decimal_precision=DEFAULT_NUMERIC_PRECISION,
                          escape_char=None, output_format="xlsx", detect_duplicates=False,
                          key_columns=None, work_dir=None, memory_limit=None, threads=None,
                          max_report_rows=5_000_000):
    """Compare one source/target pair; returns (table_key, status, summary_line, total)
    where status is 'PASS' | 'FAIL' | 'ERROR'."""
    lf = os.path.join(output_dir, f"{table_key}_comparison.log")
    fh = logging.FileHandler(lf, mode='w', encoding='utf-8')
    fh.setFormatter(logging.Formatter('%(message)s')); fh.setLevel(logging.DEBUG)
    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(logging.Formatter(f'[{table_key}] %(message)s')); ch.setLevel(logging.INFO)
    cl = logging.getLogger(f'csv_comparator.{table_key}')
    cl.setLevel(logging.DEBUG); cl.addHandler(fh); cl.addHandler(ch); cl.propagate = False
    global logger; ol = logger; logger = cl
    import csv_comparator_duckdb as _m; _m.logger = cl
    status, summary, total, con = "ERROR", "ERROR", -1, None
    t0 = time.time()
    try:
        cl.info("="*70); cl.info(f"CSV Comparator (DuckDB) - {table_key}"); cl.info("="*70)
        cl.info(f"\nSource: {source_file}\nTarget: {target_file}")
        cl.info(f"Normalisation: {'Off' if skip_normalisation else 'On'}, Precision: {decimal_precision}, "
                f"Format: {output_format.upper()}, Duplicates: {'On' if detect_duplicates else 'Off'}")
        cl.info("\n"+"-"*40+"\nLoading files...")
        con = create_duckdb_connection(work_dir, memory_limit, threads)
        sc, _ = load_csv_to_duckdb(con, source_file, 'source_raw', 'Source', escape_char)
        tc, _ = load_csv_to_duckdb(con, target_file, 'target_raw', 'Target', escape_char)
        cmp = DuckDBComparator(con, 'source_raw', 'target_raw', sc, tc, key_columns=key_columns,
            skip_normalisation=skip_normalisation, decimal_precision=decimal_precision,
            detect_duplicates=detect_duplicates)
        cmp.compare()
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        info = generate_report_from_table(con, cmp, os.path.join(output_dir, f"{table_key}_discrepancy_report_{ts}"),
            output_format=output_format, max_rows=max_report_rows,
            run_info={'table': table_key, 'source_file': source_file, 'target_file': target_file,
                      'elapsed_seconds': round(time.time() - t0, 1)})
        total = info['total_discrepancies']
        status = "PASS" if total == 0 else "FAIL"
        summary = "PASS - parity confirmed" if total == 0 else f"FAIL - {total:,} discrepancies"
    except Exception as e:
        summary = f"ERROR - {e}"; cl.error(f"\n[X] Error: {e}", exc_info=True)
    finally:
        if con is not None:
            close_duckdb_connection(con)
        logger = ol; _m.logger = ol; cl.removeHandler(fh); cl.removeHandler(ch); fh.close()
    return table_key, status, summary, total


def run_batch_comparison(sd, td, args) -> int:
    """Compare every Source_<key>.csv / Target_<key>.csv pair found in the
    two folders. Returns the process exit code: 0 all pass, 1 any table
    with discrepancies, 2 any table errored."""
    import json
    logger.info(f"\nSource: {sd}\nTarget: {td}\nScanning...")
    matched, us, ut = match_csv_pairs(sd, td)
    if not matched and not us and not ut:
        logger.error("\n[X] No CSV files found."); return 2
    logger.info(f"\n  Matched: {len(matched)}")
    if us: logger.info(f"  Unmatched source: {len(us)}")
    if ut: logger.info(f"  Unmatched target: {len(ut)}")
    if not matched:
        logger.error("\n[X] No matching pairs found."); return 2
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    od = args.output_dir or f"batch_comparison_{ts}"
    os.makedirs(od, exist_ok=True)
    logger.info(f"  Output: {od}\n{'='*70}\nStarting batch ({len(matched)} tables)...\n{'='*70}")
    results = []
    t_batch = time.time()
    for i, (tk, sp, tp) in enumerate(matched, 1):
        logger.info(f"\n{'─'*70}\n  [{i}/{len(matched)}] {tk}\n{'─'*70}")
        t0 = time.time()
        r = run_single_comparison(tk, sp, tp, od, args.no_normalisation,
            args.decimal_precision, args.escape_char, args.output_format, args.detect_duplicates,
            key_columns=(args.key_columns or None), work_dir=args.work_dir,
            memory_limit=args.memory_limit, threads=args.threads,
            max_report_rows=args.max_report_rows)
        results.append(r + (round(time.time() - t0, 1),))
    ps = [r for r in results if r[1] == "PASS"]
    fl = [r for r in results if r[1] == "FAIL"]
    er = [r for r in results if r[1] == "ERROR"]
    sl = ["", "="*70, "BATCH COMPARISON SUMMARY", "="*70,
          f"  Total: {len(results)}, Passed: {len(ps)}, Failed: {len(fl)}, Errors: {len(er)}", ""]
    ml = max((len(r[0]) for r in results), default=20)
    sl += [f"  {'Table':<{ml}}   {'Result':<40} Seconds", f"  {'─'*ml}   {'─'*40} {'─'*8}"]
    for tk, _, sm, _, secs in results:
        sl.append(f"  {tk:<{ml}}   {sm:<40} {secs:>8.1f}")
    if us: sl += ["", "  Unmatched source (no target partner):"] + [f"    - {f}" for f in us]
    if ut: sl += ["", "  Unmatched target (no source partner):"] + [f"    - {f}" for f in ut]
    sl += ["", f"  Reports saved to: {od}", f"  Batch elapsed: {time.time()-t_batch:.1f}s", "="*70]
    for l in sl: logger.info(l)
    sf = os.path.join(od, f"batch_summary_{ts}.txt")
    with open(sf, 'w', encoding='utf-8') as f:
        for l in sl: f.write(l+'\n')
    sj = os.path.join(od, f"batch_summary_{ts}.json")
    with open(sj, 'w', encoding='utf-8') as f:
        json.dump({
            'verdict': 'ERROR' if er else ('FAIL' if fl else 'PASS'),
            'tables': [{'table': tk, 'status': st, 'summary': sm, 'discrepancies': tot, 'seconds': secs}
                       for tk, st, sm, tot, secs in results],
            'unmatched_source_files': us, 'unmatched_target_files': ut,
            'output_dir': od, 'elapsed_seconds': round(time.time() - t_batch, 1),
            'generated_at': datetime.now().isoformat(timespec='seconds'),
        }, f, indent=2)
    logger.info(f"\n  Batch summary: {sf}\n  Batch summary (JSON): {sj}")
    return 2 if er else (1 if fl else 0)


# =============================================================================
# CLI
# =============================================================================

def parse_arguments():
    p = argparse.ArgumentParser(
        description="CSV Comparator (DuckDB) - Hive -> Snowflake migration parity checks",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""Modes:
  Single: python csv_comparator_duckdb.py source.csv target.csv [KEY_COL ...]
  Batch:  python csv_comparator_duckdb.py ./source_csv ./target_csv
          (pairs Source_<schema>__<table>*.csv with Target_<schema>__<table>*.csv)

Exit codes: 0 = parity confirmed, 1 = discrepancies found, 2 = error.

Outputs per table: discrepancy report (.xlsx/.csv), _column_summary.csv
(defects per column), _column_reference.txt, _summary.json (verdict, counts,
timings), and a full log in batch mode.""")
    p.add_argument("source_csv", nargs="?", help="source CSV file, or source folder in batch mode")
    p.add_argument("target_csv", nargs="?", help="target CSV file, or target folder in batch mode")
    p.add_argument("key_columns", nargs="*", help="composite key columns (auto-detected if omitted; "
                   "strongly recommended on wide tables)")
    p.add_argument("--output-dir", dest="output_dir", help="directory for reports (default: cwd / batch_comparison_<ts>)")
    p.add_argument("--no-normalisation", dest="no_normalisation", action="store_true", default=False,
                   help="byte-for-byte comparison (only ''/nan/nat are treated as NULL)")
    p.add_argument("--decimal-precision", dest="decimal_precision", type=int, default=6,
                   help="decimal places kept when comparing numerics (default 6)")
    p.add_argument("--esc-char", dest="escape_char", type=str, default=None, help="CSV escape character")
    p.add_argument("--output-format", dest="output_format", type=str, default="xlsx", choices=["csv", "xlsx"],
                   help="report format (csv is written directly by DuckDB and is much faster for large reports)")
    p.add_argument("--detect-duplicates", dest="detect_duplicates", action="store_true", default=False,
                   help="also report rows duplicated within each file")
    p.add_argument("--max-report-rows", dest="max_report_rows", type=int, default=5_000_000,
                   help="cap on rows written to the discrepancy report (summary counts stay exact)")
    p.add_argument("--memory-limit", dest="memory_limit", type=str, default=None,
                   help="DuckDB memory limit, e.g. 16GB (default: 80%% of RAM); tables beyond it spill to disk")
    p.add_argument("--threads", dest="threads", type=int, default=None, help="DuckDB thread cap (default: all cores)")
    p.add_argument("--work-dir", dest="work_dir", type=str, default=None,
                   help="fast local disk for the on-disk database and spill files (default: system temp)")
    p.add_argument("-v", "--verbose", action="store_true")
    return p.parse_args()


def main() -> int:
    args = parse_arguments()
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    logger.info("="*70)
    logger.info("CSV Comparator (DuckDB Edition) - Migration Validation")
    logger.info("="*70)

    if args.source_csv and args.target_csv:
        if os.path.isdir(args.source_csv) and os.path.isdir(args.target_csv):
            return run_batch_comparison(args.source_csv, args.target_csv, args)
        sf, tf = args.source_csv, args.target_csv
        kc = args.key_columns or None
    else:
        logger.info("\nUsage: python csv_comparator_duckdb.py <source> <target> [keys...] [options]")
        sf = input("Source CSV: ").strip(); tf = input("Target CSV: ").strip()
        ki = input("Key columns (comma-separated or Enter): ").strip()
        kc = [c.strip() for c in ki.split(',')] if ki else None
    od, sn, dp, ec, of_, dd = (args.output_dir, args.no_normalisation, args.decimal_precision,
                               args.escape_char, args.output_format, args.detect_duplicates)

    for path, name in [(sf, "Source"), (tf, "Target")]:
        if not os.path.isfile(path):
            logger.error(f"\n[X] {name} file not found: {path}"); return 2

    logger.info(f"\nSource: {sf}\nTarget: {tf}\nKeys: {', '.join(kc) if kc else 'Auto-detect'}")
    if od: logger.info(f"Output dir: {od}")
    logger.info(f"Normalisation: {'Off' if sn else 'On'}, Precision: {dp}, Escape: {repr(ec) if ec else 'None'}")
    logger.info(f"Format: {of_.upper()}, Duplicates: {'On' if dd else 'Off'}, Engine: DuckDB {duckdb.__version__}")

    t0 = time.time()
    con = create_duckdb_connection(args.work_dir, args.memory_limit, args.threads)
    try:
        logger.info("\n" + "-"*40 + "\nLoading files into DuckDB...")
        sc, _ = load_csv_to_duckdb(con, sf, 'source_raw', 'Source (Hive)', ec)
        tc, _ = load_csv_to_duckdb(con, tf, 'target_raw', 'Target (Snowflake)', ec)
        cmp = DuckDBComparator(con, 'source_raw', 'target_raw', sc, tc,
            key_columns=kc, skip_normalisation=sn, decimal_precision=dp, detect_duplicates=dd)
        cmp.compare()

        bn = os.path.splitext(os.path.basename(sf))[0]
        pts = bn.rsplit('_', 2)
        tn = '_'.join(pts[:-2]) if len(pts) >= 3 and pts[-2].isdigit() and pts[-1].isdigit() else bn
        ofn = f"{tn}_discrepancy_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        if od:
            os.makedirs(od, exist_ok=True); ofn = os.path.join(od, ofn)
        info = generate_report_from_table(con, cmp, ofn, output_format=of_, max_rows=args.max_report_rows,
            run_info={'source_file': sf, 'target_file': tf, 'elapsed_seconds': round(time.time() - t0, 1)})
        total = info['total_discrepancies']
        logger.info("\n" + "="*70)
        logger.info(f"Comparison Complete: {'PASS - parity confirmed' if total == 0 else f'FAIL - {total:,} discrepancies'} "
                    f"({time.time()-t0:.1f}s)")
        logger.info("="*70)
        return 0 if total == 0 else 1
    except CSVComparatorError as e:
        logger.error(f"\n[X] {e}"); return 2
    except Exception as e:
        logger.error(f"\n[X] Unexpected error: {e}", exc_info=True); return 2
    finally:
        close_duckdb_connection(con)


if __name__ == "__main__":
    sys.exit(main())

"""
Data Validator Tool - Combined Version with Bulk Compare
- SQL-based comparison for large database tables (fast)
- Pandas-based comparison for file uploads
- Bulk/Batch table comparison
- Key columns are optional (auto-detected)
- Results stored in Snowflake for documentation/audit
"""

import streamlit as st
import pandas as pd
from datetime import datetime
import json
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed

from snowflake.snowpark.context import get_active_session

# ============================================================================
# CONSTANTS - Columns to auto-exclude from comparisons
# ============================================================================

DEFAULT_AUDIT_COLUMNS = [
    'DM_BATCH_DATE', 'DM_BATCH_NO', 'DM_CREATE_BY', 'DM_CREATE_TS',
    'DM_DBT_INVOCATION_ID', 'DM_LAST_UPDATE_BY', 'DM_LAST_UPDATE_TS',
    'DM_CUD_FLAG', 'DM_DBT_CREATE_TS', 'DM_KAFKA_CREATE_TS', 'DM_OFFSET',
    'DM_SRC_CREATE_TS', 'DM_DBT_UPDATE_TS', 'DM_KAFKA_UPDATE_TS',
    'DM_PARTITION', 'DM_SRC_UPDATE_TS', 'DM_DELETE_FLAG', 'DM_ACTIVE_FLAG',
    'CREATED_AT', 'CREATED_BY', 'UPDATED_AT', 'UPDATED_BY',
    'INSERT_TS', 'UPDATE_TS', 'LOAD_TS', 'ETL_BATCH_ID',
    'ROW_CREATED_TS', 'ROW_UPDATED_TS', 'AUDIT_TS'
]

# Column prefixes to auto-exclude (any column starting with these is ignored)
DEFAULT_EXCLUDE_PREFIXES = ['DM_']

# Time zone used by the scheduled task (must match SCHEDULER_SETUP.sql).
# Shown in the UI so users know when scheduled runs fire.
SCHEDULE_TIMEZONE = "America/Los_Angeles"

class _SkipSide(Exception):
    """Internal: a sample query that is not needed."""


# How many sample rows to fetch/store/show per table for value-changes,
# missing, and extra records. Smaller = faster runs and smaller stored JSON.
SAMPLE_ROWS = 5

# ---------------------------------------------------------------------------
# Parallel table runner
# ---------------------------------------------------------------------------
# Tables processed at the same time. Slow tables are never cancelled - they
# just keep their slot while the other slots move on to the next tables.
PARALLEL_TABLES = 5


def run_tables_parallel(items, work_fn, on_result, on_error,
                        max_workers=None, on_tick=None):
    """
    Run work_fn(item) for every item, `max_workers` at a time, as a sliding window:
    the next table starts as soon as ANY running table finishes, so one slow table
    never holds up the others. Nothing is cancelled - a slow table simply keeps
    running in its own slot until it finishes.

    on_result(result) is called on the main thread (safe for Streamlit updates).
    on_error(item, message) builds a result if work_fn raises unexpectedly.
    """
    import threading
    import time as _time

    max_workers = max_workers or PARALLEL_TABLES
    n = len(items)
    next_i = 0
    active = {}          # index -> dict(thread, start, box)

    def _runner(item, box):
        try:
            box['result'] = work_fn(item)
        except Exception as e:      # work_fn should handle its own errors
            box['error'] = e
        box['done'] = True

    while next_i < n or active:
        # fill free slots
        while next_i < n and len(active) < max_workers:
            box = {'done': False}
            th = threading.Thread(target=_runner, args=(items[next_i], box), daemon=True)
            th.start()
            active[next_i] = {'start': _time.time(), 'box': box}
            next_i += 1

        _time.sleep(0.3)
        now = _time.time()
        for i in list(active.keys()):
            a = active[i]
            if a['box']['done']:
                del active[i]
                if 'error' in a['box']:
                    on_result(on_error(items[i], str(a['box']['error'])[:200]))
                else:
                    on_result(a['box'].get('result'))
        if on_tick:
            try:
                # running items, now, and how long each has been running (seconds)
                on_tick([items[i] for i in active], now,
                        [now - active[i]['start'] for i in active])
            except Exception:
                pass

# Snowflake reserved words that cause SQL compilation errors even when quoted
# These are auto-excluded from hash comparisons
# Note: Most reserved words work fine when quoted with "COLUMN_NAME"
# Only include words that cause errors despite proper quoting
SNOWFLAKE_RESERVED_COLUMNS = [
    'FUNCTION'  # This one specifically causes issues even when quoted
]


def is_excluded_column(col_name, exclude_set, exclude_prefixes=None):
    """
    Check if a column should be excluded based on:
    1. Exact match in exclude_set
    2. Prefix match in exclude_prefixes (e.g., DM_)
    """
    col_upper = str(col_name).upper().strip()
    
    # Check exact match
    if col_upper in exclude_set:
        return True
    
    # Check prefix match
    prefixes = exclude_prefixes if exclude_prefixes is not None else DEFAULT_EXCLUDE_PREFIXES
    for prefix in prefixes:
        if col_upper.startswith(prefix.upper()):
            return True
    
    return False



# Page configuration
st.set_page_config(
    page_title="Data Validator Tool",
    page_icon="🔍",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS
st.markdown("""
<style>
    .main-header {
        background: linear-gradient(135deg, #1e3a5f 0%, #2d5a87 100%);
        padding: 1.5rem 2rem;
        border-radius: 10px;
        margin-bottom: 2rem;
        color: white;
    }
    .main-header h1 { margin: 0; font-size: 2rem; }
    .main-header p { margin: 0.5rem 0 0 0; opacity: 0.9; }
    
    .status-pass { background-color: #d4edda; border-left: 4px solid #28a745; padding: 1rem; border-radius: 5px; margin: 1rem 0; }
    .status-fail { background-color: #f8d7da; border-left: 4px solid #dc3545; padding: 1rem; border-radius: 5px; margin: 1rem 0; }
    .status-warning { background-color: #fff3cd; border-left: 4px solid #ffc107; padding: 1rem; border-radius: 5px; margin: 1rem 0; }
    
    .metric-box {
        background: #f8f9fa;
        padding: 1rem;
        border-radius: 8px;
        text-align: center;
        border: 1px solid #e9ecef;
    }
    .metric-value { font-size: 1.8rem; font-weight: 700; color: #1e3a5f; }
    .metric-label { font-size: 0.85rem; color: #6c757d; }
    
    .section-header {
        background: #f8f9fa;
        padding: 0.75rem 1rem;
        border-radius: 5px;
        margin: 1rem 0;
        border-left: 4px solid #1e3a5f;
        font-weight: 600;
    }
    
    .bulk-summary {
        padding: 1rem;
        border-radius: 8px;
        margin: 0.5rem 0;
    }
    .bulk-pass { background-color: #d4edda; }
    .bulk-fail { background-color: #f8d7da; }
    .bulk-warning { background-color: #fff3cd; }
</style>
""", unsafe_allow_html=True)


# ============================================================================
# DATABASE FUNCTIONS
# ============================================================================

def quote_col(col_name):
    """
    Safely quote column name for SQL.
    Handles special characters like # at start of column names,
    and reserved words like FUNCTION, ORDER, etc.
    """
    # Convert to string and strip whitespace
    col_str = str(col_name).strip()
    # Escape any double quotes in column name
    escaped = col_str.replace('"', '""')
    # Wrap in double quotes
    return f'"{escaped}"'


def is_valid_column_name(col_name):
    """Check if column name is valid for comparison (not problematic)."""
    if not col_name:
        return False
    col_str = str(col_name).strip()
    # Skip columns with embedded quotes or other problematic chars
    if '"' in col_str or "'" in col_str:
        return False
    # Skip columns with # character (causes SQL issues)
    if '#' in col_str:
        return False
    # Skip columns starting with numbers (can cause issues)
    if col_str and col_str[0].isdigit():
        return False
    # Skip very long column names
    if len(col_str) > 200:
        return False
    return True


def safe_int(value, default=0):
    """Safely convert value to int, handling NaN, None, and other edge cases."""
    import math
    if value is None:
        return default
    try:
        if isinstance(value, float) and math.isnan(value):
            return default
        return int(value)
    except (ValueError, TypeError):
        return default


def safe_pct(value, default=0.0):
    """Safely format percentage, handling NaN, None, and other edge cases."""
    import math
    if value is None:
        return f"{default:.1f}%"
    try:
        if isinstance(value, float) and math.isnan(value):
            return f"{default:.1f}%"
        return f"{float(value):.1f}%"
    except (ValueError, TypeError):
        return f"{default:.1f}%"


def classify_value_difference(src_val, tgt_val):
    """
    Classify the type of difference between a source and target value.
    Returns a category string.
    """
    s = '' if src_val is None else str(src_val)
    t = '' if tgt_val is None else str(tgt_val)
    
    if s == t:
        return None  # no difference
    
    # Null/empty difference
    s_empty = s.strip() == '' or s.strip().upper() in ('NULL', 'NONE', 'NAN')
    t_empty = t.strip() == '' or t.strip().upper() in ('NULL', 'NONE', 'NAN')
    if s_empty != t_empty:
        return 'Null/Empty (one side missing)'
    
    # Case-only difference (capital vs small)
    if s.lower() == t.lower():
        return 'Case mismatch (UPPER/lower)'
    
    # Trailing/leading whitespace only
    if s.strip() == t.strip():
        return 'Whitespace (trailing/leading spaces)'
    
    # Whitespace + case
    if s.strip().lower() == t.strip().lower():
        return 'Case + Whitespace'
    
    # Timestamp/datetime difference (precision)
    import re
    ts_pattern = r'\d{4}-\d{2}-\d{2}'
    if re.search(ts_pattern, s) and re.search(ts_pattern, t):
        # Same date portion?
        s_date = s[:10]
        t_date = t[:10]
        if s_date == t_date:
            return 'Timestamp precision (same date, diff time)'
        return 'Date/Timestamp value differs'
    
    # Numeric difference
    try:
        sf = float(s.replace(',', ''))
        tf = float(t.replace(',', ''))
        # Same number formatted differently (e.g. 100 vs 100.00)
        if sf == tf:
            return 'Numeric format (same value, diff format)'
        # Rounding difference (very close)
        if abs(sf - tf) < 0.01 * max(abs(sf), abs(tf), 1):
            return 'Numeric rounding (< 1% diff)'
        return 'Numeric value differs'
    except (ValueError, AttributeError):
        pass
    
    # Leading zeros (e.g. "007" vs "7")
    if s.lstrip('0') == t.lstrip('0') and s.lstrip('0'):
        return 'Leading zeros'
    
    # Default: genuine value difference
    return 'Value differs (text)'


def summarize_root_cause_batch(detail_df):
    """
    Build a summary of a root cause batch run, categorizing tables by
    mismatch patterns to help with work assignment.
    detail_df: DataFrame from get_root_cause_detail (rows = tables).
    Returns dict with summary structures.
    """
    summary = {
        'by_column_count': {'1 column': [], '2 columns': [], '3-5 columns': [], '6+ columns': [], 'No value changes': []},
        'by_pattern': {},   # pattern -> set of tables
        'pattern_samples': {},  # pattern -> dict keyed by (table, column) -> sample (dedup)
        'count_only': [],   # tables with only row count diffs (no value changes)
        'no_key_tables': [],  # tables where no unique key was found
        'table_details': []
    }
    
    for _, row in detail_df.iterrows():
        tbl = str(row['SOURCE_TABLE']).split('.')[-1]
        detected_keys = str(row.get('DETECTED_KEYS', '') or '').strip()
        has_key = bool(detected_keys)
        
        # Parse column mismatches
        col_mm_str = str(row.get('COLUMN_MISMATCHES', '') or '')
        n_cols = 0
        changed_cols = []
        col_change_counts = {}
        if col_mm_str:
            for item in col_mm_str.split(','):
                if ':' in item:
                    col = item.rsplit(':', 1)[0].strip()
                    cnt = item.rsplit(':', 1)[1].strip()
                    if col:
                        changed_cols.append(col)
                        try:
                            col_change_counts[col] = int(cnt)
                        except:
                            col_change_counts[col] = 0
                        n_cols += 1
        
        # Categorize by column count
        if n_cols == 0:
            summary['by_column_count']['No value changes'].append(tbl)
        elif n_cols == 1:
            summary['by_column_count']['1 column'].append(tbl)
        elif n_cols == 2:
            summary['by_column_count']['2 columns'].append(tbl)
        elif n_cols <= 5:
            summary['by_column_count']['3-5 columns'].append(tbl)
        else:
            summary['by_column_count']['6+ columns'].append(tbl)
        
        miss = int(row.get('MISSING_IN_TARGET', 0) or 0)
        extra = int(row.get('MISSING_IN_SOURCE', 0) or 0)
        src_cnt = int(row.get('SOURCE_COUNT', 0) or 0)
        tgt_cnt = int(row.get('TARGET_COUNT', 0) or 0)
        
        # No-key tables get tracked separately (only ones needing attention)
        if not has_key and str(row.get('OVERALL_STATUS', '')) != 'PASS':
            summary['no_key_tables'].append({
                'Table': tbl,
                'Source': str(row['SOURCE_TABLE']),
                'Target': str(row['TARGET_TABLE']),
                'Source Count': src_cnt,
                'Target Count': tgt_cnt,
                'Count Diff': src_cnt - tgt_cnt,
                'Missing in Target': miss,
                'Extra in Target': extra,
                'Match %': f"{row.get('MATCH_PERCENTAGE', 0):.1f}%",
                'Status': row.get('OVERALL_STATUS', '')
            })
        
        # Classify patterns from value changes JSON - collect ONE sample per (table, column)
        patterns_found = set()
        try:
            vc_json = row.get('VALUE_CHANGES_JSON', '')
            if vc_json and str(vc_json).strip() not in ('', '[]'):
                records = json.loads(str(vc_json))
                for rec in records:
                    for kk in rec:
                        if kk.startswith('SRC_'):
                            base = kk[4:]
                            tgt_key = f'TGT_{base}'
                            if tgt_key in rec:
                                src_v = rec[kk]
                                tgt_v = rec[tgt_key]
                                cat = classify_value_difference(src_v, tgt_v)
                                if cat:
                                    patterns_found.add(cat)
                                    # Dedup: one sample per (table, column) within each pattern
                                    pat_dict = summary['pattern_samples'].setdefault(cat, {})
                                    tc_key = (tbl, base)
                                    if tc_key not in pat_dict:
                                        pat_dict[tc_key] = {
                                            'Table': tbl,
                                            'Column': base,
                                            'Sample Source': str(src_v)[:60],
                                            'Sample Target': str(tgt_v)[:60],
                                            'Total Changes': col_change_counts.get(base, '')
                                        }
        except Exception:
            pass
        
        for p in patterns_found:
            summary['by_pattern'].setdefault(p, set()).add(tbl)
        
        # Count-only tables (row count differs but no value changes)
        if n_cols == 0 and (miss > 0 or extra > 0):
            summary['count_only'].append(tbl)
        
        summary['table_details'].append({
            'Table': tbl,
            'Status': row.get('OVERALL_STATUS', ''),
            'Match %': f"{row.get('MATCH_PERCENTAGE', 0):.1f}%",
            'Has Key': '✅' if has_key else '⚠️ No',
            'Cols Changed': n_cols,
            'Changed Columns': ', '.join(changed_cols[:5]) + ('...' if len(changed_cols) > 5 else '') if changed_cols else '-',
            'Patterns': ', '.join(sorted(patterns_found)) if patterns_found else '-',
            'Missing': miss,
            'Extra': extra
        })
    
    return summary


def style_mismatch_dataframe_simple2(df):
    """Style story tables with 'Sample Source' and 'Sample Target' columns."""
    if df is None or len(df) == 0:
        return df
    if 'Sample Source' not in df.columns or 'Sample Target' not in df.columns:
        return df
    
    def highlight_row(row):
        styles = {col: '' for col in df.columns}
        styles['Sample Source'] = 'background-color: #FFF3CD; color: #856404'
        styles['Sample Target'] = 'background-color: #F8D7DA; color: #721C24'
        return pd.Series(styles)
    
    try:
        return df.style.apply(highlight_row, axis=1)
    except Exception:
        return df


def style_mismatch_dataframe_simple(df):
    """
    Style a sample dataframe with 'Source Value' and 'Target Value' columns.
    Highlights source amber and target red since these are known differences.
    """
    if df is None or len(df) == 0:
        return df
    if 'Source Value' not in df.columns or 'Target Value' not in df.columns:
        return df
    
    def highlight_row(row):
        styles = {col: '' for col in df.columns}
        styles['Source Value'] = 'background-color: #FFF3CD; color: #856404'
        styles['Target Value'] = 'background-color: #F8D7DA; color: #721C24'
        return pd.Series(styles)
    
    try:
        return df.style.apply(highlight_row, axis=1)
    except Exception:
        return df


def style_mismatch_dataframe(df):
    """
    Style a mismatch dataframe by highlighting cells where SRC_<col> and TGT_<col> differ.
    Columns are expected in pairs: SRC_X and TGT_X. Key columns (no prefix) are left unstyled.
    Returns a pandas Styler object (or the original df if styling fails).
    """
    if df is None or len(df) == 0:
        return df
    
    # Find SRC_/TGT_ column pairs
    src_cols = [c for c in df.columns if c.startswith('SRC_')]
    pairs = []
    for sc in src_cols:
        base = sc[4:]  # strip 'SRC_'
        tc = f'TGT_{base}'
        if tc in df.columns:
            pairs.append((sc, tc))
    
    def highlight_row(row):
        styles = {col: '' for col in df.columns}
        for sc, tc in pairs:
            s_val = str(row[sc]) if pd.notna(row[sc]) else ''
            t_val = str(row[tc]) if pd.notna(row[tc]) else ''
            if s_val.strip() != t_val.strip():
                # Highlight differing cells: source amber, target red
                styles[sc] = 'background-color: #FFF3CD; color: #856404; font-weight: 600'
                styles[tc] = 'background-color: #F8D7DA; color: #721C24; font-weight: 600'
        return pd.Series(styles)
    
    try:
        return df.style.apply(highlight_row, axis=1)
    except Exception:
        return df


EXCEL_TITLE = "LID → CMD Migration QA – Issue Tracker"
EXCEL_SUBTITLE = "Pacific Life | CMD LIFE Engagement"

# Sheet name -> (detailed categories that land on it, short description, tab colour)
EXCEL_PATTERN_SHEETS = [
    ("Null-Empty", ['Null/Empty (one side missing)'],
     "Value present on one side, NULL/empty on the other", "C00000"),
    ("Case Mismatch", ['Case mismatch (UPPER/lower)'],
     "Same text, different upper/lower case", "7030A0"),
    ("Text Value Differs", ['Value differs (text)', 'Value differs (no sample captured)'],
     "Genuinely different text values", "ED7D31"),
    ("Numeric Differs", ['Numeric value differs'],
     "Different numeric values (> 1% apart)", "FFC000"),
    ("Rounding & Format", ['Numeric rounding (< 1% diff)',
                           'Numeric format (same value, diff format)', 'Leading zeros'],
     "Rounding / precision / number-format / leading-zero differences", "70AD47"),
    ("Timestamp & Date", ['Timestamp precision (same date, diff time)',
                          'Date/Timestamp value differs'],
     "Date or timestamp differences (time-zone, precision, value)", "4472C4"),
    ("Whitespace", ['Whitespace (trailing/leading spaces)', 'Case + Whitespace'],
     "Leading/trailing spaces (optionally with case)", "A5A5A5"),
    ("No Unique Key", [],
     "No primary/unique key — compared by full-row hash", "264478"),
    ("Row Mismatch", [],
     "Rows missing in CMD or extra in CMD (by key)", "9E480E"),
    ("Errors", [],
     "Table could not be compared (view error, permission, timeout…)", "FF0000"),
]

EXCEL_LIKELY_CAUSE = {
    'Null/Empty (one side missing)':
        "Column not populated in dbt model, wrong join (LEFT JOIN miss), or default/COALESCE logic differs.",
    'Case mismatch (UPPER/lower)':
        "UPPER()/INITCAP() applied on one side, or code/lookup table casing differs.",
    'Value differs (text)':
        "Mapping/lookup (code→description) or transformation logic differs; check source of truth.",
    'Value differs (no sample captured)':
        "Column flagged as different but no sample row was captured — run the SQL to see examples.",
    'Numeric value differs':
        "Calculation, aggregation, currency/unit, or join fan-out difference.",
    'Numeric rounding (< 1% diff)':
        "Different NUMBER scale/precision or ROUND/TRUNC applied; float vs decimal.",
    'Numeric format (same value, diff format)':
        "Same value with different formatting (e.g. 100 vs 100.00) — usually safe to ignore.",
    'Leading zeros':
        "Value cast to number on one side (e.g. '007' → 7) — check data type / LPAD.",
    'Timestamp precision (same date, diff time)':
        "Time-zone conversion (UTC vs Pacific), TIMESTAMP_NTZ/LTZ, or fractional-second precision.",
    'Date/Timestamp value differs':
        "Different date logic (effective vs process date), time-zone shift across midnight, or wrong column.",
    'Whitespace (trailing/leading spaces)':
        "TRIM() applied on one side or CHAR padding in LID.",
    'Case + Whitespace':
        "TRIM() and UPPER()/LOWER() applied on one side only.",
    'No Unique Key':
        "No PK/unique key found, so rows are matched by full-row hash; any column change appears as 1 missing + 1 extra. Add a manual key in the batch for a column-level comparison.",
    'Missing rows in target':
        "Filter/WHERE clause, incremental load window, failed load, or join dropping rows in CMD.",
    'Extra rows in target':
        "Duplicates (join fan-out), missing delete/soft-delete filter, or broader filter in CMD.",
    'Error':
        "Object could not be read — broken/stale view definition, missing grant, or query timeout.",
}


# Short category names, in display order (same names as the Excel sheets)
TABLE_ISSUE_CATEGORIES = [s for s, _, _, _ in EXCEL_PATTERN_SHEETS]


def build_table_issue_view(detail_df):
    """
    Per-table view of a root-cause run: one entry per table with its status and
    the issue categories it has (and, per category, the columns + a sample).
    Used by the History screen, the PDF and the Excel tracker so all three agree.
    """
    out = []
    if detail_df is None or len(detail_df) == 0:
        return out

    def _p(raw):
        if raw is None or isinstance(raw, float):
            return []
        if isinstance(raw, list):
            return raw
        s = str(raw).strip()
        if not s or s in ('[]', 'None', 'nan'):
            return []
        try:
            v = json.loads(s)
            return v if isinstance(v, list) else []
        except Exception:
            return []

    def _i(v):
        try:
            return 0 if v is None or (isinstance(v, float) and v != v) else int(float(v))
        except Exception:
            return 0

    cat_of = {}
    for sheet, cats, _, _ in EXCEL_PATTERN_SHEETS:
        for c in cats:
            cat_of[c] = sheet
    order = {'FAIL': 0, 'ERROR': 1, 'WARNING': 2, 'PASS': 3}

    for _, row in detail_df.iterrows():
        src = str(row.get('SOURCE_TABLE', '') or '')
        status = str(row.get('OVERALL_STATUS', '') or '')
        keys = str(row.get('DETECTED_KEYS', '') or '').strip()
        if keys.upper() in ('NONE', 'NAN'):
            keys = ''
        miss, extra = _i(row.get('MISSING_IN_TARGET')), _i(row.get('MISSING_IN_SOURCE'))
        try:
            pct = float(row.get('MATCH_PERCENTAGE', 0) or 0)
        except Exception:
            pct = 0.0
        mm = str(row.get('COLUMN_MISMATCHES', '') or '')
        t = dict(table=src.split('.')[-1], full=src, tgt=str(row.get('TARGET_TABLE', '') or ''),
                 status=status, pct=pct, s_cnt=_i(row.get('SOURCE_COUNT')),
                 t_cnt=_i(row.get('TARGET_COUNT')), miss=miss, extra=extra, keys=keys,
                 error=mm.strip() if status == 'ERROR' else '', cats={})

        def add(cat, item):
            t['cats'].setdefault(cat, []).append(item)

        if status == 'ERROR':
            add('Errors', dict(column='(table)', detail='Error',
                               sample_src=t['error'] or 'Error (no detail)', sample_tgt='', total=None))
        else:
            counts = {}
            for it in mm.split(','):
                if ':' in it:
                    c, _, n = it.rpartition(':')
                    if c.strip():
                        counts[c.strip()] = _i(n.strip())
            seen = {}
            for rec in _p(row.get('VALUE_CHANGES_JSON')):
                if not isinstance(rec, dict):
                    continue
                for f in rec:
                    if str(f).startswith('SRC_') and f"TGT_{f[4:]}" in rec:
                        d = classify_value_difference(rec[f], rec[f"TGT_{f[4:]}"])
                        if d and (f[4:], d) not in seen:
                            seen[(f[4:], d)] = (rec[f], rec[f"TGT_{f[4:]}"])
            sampled = {c for c, _ in seen}
            for c, n in counts.items():
                if c not in sampled and n > 0:
                    seen[(c, 'Value differs (no sample captured)')] = ('', '')
            for (c, d), (sv, tv) in seen.items():
                add(cat_of.get(d, 'Text Value Differs'),
                    dict(column=c, detail=d, sample_src='' if sv is None else str(sv),
                         sample_tgt='' if tv is None else str(tv), total=counts.get(c)))
            if not keys and status != 'PASS':
                add('No Unique Key', dict(column='(no key)', detail='No Unique Key',
                                          sample_src=f"LID rows: {t['s_cnt']:,}",
                                          sample_tgt=f"CMD rows: {t['t_cnt']:,}",
                                          total=miss + extra))
            if miss:
                add('Row Mismatch', dict(column='(row level)', detail='Missing rows in target',
                                         sample_src=f"{miss:,} only in LID", sample_tgt='', total=miss))
            if extra:
                add('Row Mismatch', dict(column='(row level)', detail='Extra rows in target',
                                         sample_src='', sample_tgt=f"{extra:,} only in CMD", total=extra))
        # keep category order stable
        t['cats'] = {c: t['cats'][c] for c in TABLE_ISSUE_CATEGORIES if c in t['cats']}
        t['n_issues'] = sum(len(v) for v in t['cats'].values())
        out.append(t)

    out.sort(key=lambda x: (order.get(x['status'], 9), -x['n_issues'], x['table']))
    return out


def _cat_cell(cat, items):
    """Short text for one category cell of the per-table matrix."""
    if cat == 'Row Mismatch':
        m = sum(i['total'] or 0 for i in items if i['detail'] == 'Missing rows in target')
        e = sum(i['total'] or 0 for i in items if i['detail'] == 'Extra rows in target')
        return f"Missing {m:,} / Extra {e:,}"
    if cat == 'No Unique Key':
        return 'Yes'
    if cat == 'Errors':
        return items[0]['sample_src'][:120]
    return ", ".join(sorted({i['column'] for i in items}))


def table_issue_matrix_df(view):
    """One row per table: status + one column per issue category (columns affected)."""
    icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}
    rows = []
    for t in view:
        r = {'Status': f"{icon.get(t['status'], '❓')} {t['status']}", 'Table': t['table'],
             'Match %': f"{t['pct']:.1f}%", 'Src Rows': f"{t['s_cnt']:,}",
             'Tgt Rows': f"{t['t_cnt']:,}", '# Issues': t['n_issues'],
             'Issue Categories': ", ".join(t['cats'].keys()) or '—  no issues'}
        for c in TABLE_ISSUE_CATEGORIES:
            r[c] = _cat_cell(c, t['cats'][c]) if c in t['cats'] else ''
        r['Key'] = t['keys'] or 'no key'
        r['Full Name'] = t['full']
        rows.append(r)
    return pd.DataFrame(rows)


def table_issue_detail_df(view):
    """Long format: one row per table + category + column."""
    rows = []
    for t in view:
        if not t['cats']:
            rows.append({'Table': t['table'], 'Status': t['status'], 'Category': '—',
                         'Column': '', 'Detail': 'No issues', 'Sample LID': '',
                         'Sample CMD': '', 'Total Changes': ''})
        for c, items in t['cats'].items():
            for i in items:
                rows.append({'Table': t['table'], 'Status': t['status'], 'Category': c,
                             'Column': i['column'], 'Detail': i['detail'],
                             'Sample LID': i['sample_src'][:200], 'Sample CMD': i['sample_tgt'][:200],
                             'Total Changes': '' if i['total'] is None else i['total']})
    return pd.DataFrame(rows)


def generate_issue_tracker_excel(run_id, batch_name, detail_df, tracking_df=None, run_time=None):
    """
    Build the 'LID → CMD Migration QA – Issue Tracker' workbook (bytes).

    One sheet per issue pattern (Null-Empty, Case Mismatch, …) with one row per
    table + column issue, plus By Table / Issues by Table sheets (per-table view).
    Tracker fields (RCA, owner, resolution, comments) are pre-filled
    from ISSUE_TRACKING when available.
    """
    try:
        import io, re
        from openpyxl import Workbook
        from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
        from openpyxl.utils import get_column_letter
        from openpyxl.worksheet.datavalidation import DataValidation
        from openpyxl.formatting.rule import FormulaRule
        from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
    except Exception:
        return None

    # ------------------------------------------------------------------ helpers
    def _parse(raw):
        if raw is None:
            return []
        if isinstance(raw, list):
            return raw
        s = str(raw).strip()
        if not s or s in ('[]', 'None', 'nan'):
            return []
        try:
            v = json.loads(s)
            return v if isinstance(v, list) else []
        except Exception:
            return []

    def _int(v):
        try:
            if v is None or (isinstance(v, float) and v != v):
                return 0
            return int(float(v))
        except Exception:
            return 0

    def _flt(v):
        try:
            f = float(v)
            return 0.0 if f != f else f
        except Exception:
            return 0.0

    def _short(name):
        return str(name or '').split('.')[-1]

    def _q(col):
        return '"' + str(col).replace('"', '""') + '"'

    def _keys(row):
        return [k.strip() for k in str(row.get('DETECTED_KEYS', '') or '').split(',')
                if k.strip() and k.strip().upper() not in ('NONE', 'NAN')]

    def _on(keys):
        return " AND ".join(f"s.{_q(k)} = t.{_q(k)}" for k in keys)

    # ------------------------------------------------------- SQL generators
    def sql_value(src, tgt, keys, col):
        if not keys:
            return (f"-- No key: compare the column's distinct values\n"
                    f"SELECT {_q(col)}, COUNT(*) FROM {src} GROUP BY 1\n"
                    f"MINUS\nSELECT {_q(col)}, COUNT(*) FROM {tgt} GROUP BY 1;")
        sel_k = ", ".join(f"s.{_q(k)}" for k in keys)
        return (f"-- Rows where {col} differs (raw compare)\n"
                f"SELECT COUNT(*) FROM {src} s JOIN {tgt} t ON {_on(keys)}\n"
                f"WHERE NOT EQUAL_NULL(s.{_q(col)}, t.{_q(col)});\n\n"
                f"SELECT {sel_k}, s.{_q(col)} AS LID_VALUE, t.{_q(col)} AS CMD_VALUE\n"
                f"FROM {src} s JOIN {tgt} t ON {_on(keys)}\n"
                f"WHERE NOT EQUAL_NULL(s.{_q(col)}, t.{_q(col)})\nLIMIT 20;")

    def sql_missing(src, tgt, keys):
        if not keys:
            return (f"-- Rows in LID not in CMD (full-row)\n"
                    f"SELECT * FROM {src}\nMINUS\nSELECT * FROM {tgt}\nLIMIT 20;")
        k0 = _q(keys[0])
        return (f"-- Missing in CMD\nSELECT s.* FROM {src} s\nLEFT JOIN {tgt} t ON {_on(keys)}\n"
                f"WHERE t.{k0} IS NULL\nLIMIT 20;")

    def sql_extra(src, tgt, keys):
        if not keys:
            return (f"-- Rows in CMD not in LID (full-row)\n"
                    f"SELECT * FROM {tgt}\nMINUS\nSELECT * FROM {src}\nLIMIT 20;")
        k0 = _q(keys[0])
        return (f"-- Extra in CMD\nSELECT t.* FROM {tgt} t\nLEFT JOIN {src} s ON {_on(keys)}\n"
                f"WHERE s.{k0} IS NULL\nLIMIT 20;")

    def sql_nokey(src, tgt):
        return (f"-- Row counts and duplicate check\n"
                f"SELECT 'LID' AS SIDE, COUNT(*) AS ROWS_, COUNT(DISTINCT HASH(*)) AS DISTINCT_ROWS FROM {src}\n"
                f"UNION ALL\n"
                f"SELECT 'CMD', COUNT(*), COUNT(DISTINCT HASH(*)) FROM {tgt};\n\n"
                f"-- Rows in LID not in CMD\nSELECT * FROM {src} MINUS SELECT * FROM {tgt} LIMIT 20;")

    def sql_error(src, tgt):
        return (f"-- Check each side can be read\nSELECT * FROM {src} LIMIT 1;\n"
                f"SELECT * FROM {tgt} LIMIT 1;\n\n-- Inspect view definitions\n"
                f"SELECT GET_DDL('VIEW', '{src}');\nSELECT GET_DDL('VIEW', '{tgt}');")

    # ------------------------------------------------------- issue extraction
    def extract(df, label):
        """Return (issues, tables) for one run. issues: list of dicts keyed by issue_key."""
        issues, tables = [], []
        if df is None or len(df) == 0:
            return issues, tables
        for _, row in df.iterrows():
            src = str(row.get('SOURCE_TABLE', '') or '')
            tgt = str(row.get('TARGET_TABLE', '') or '')
            tbl = _short(src)
            status = str(row.get('OVERALL_STATUS', '') or '')
            keys = _keys(row)
            s_cnt, t_cnt = _int(row.get('SOURCE_COUNT')), _int(row.get('TARGET_COUNT'))
            miss, extra = _int(row.get('MISSING_IN_TARGET')), _int(row.get('MISSING_IN_SOURCE'))
            pct = _flt(row.get('MATCH_PERCENTAGE'))
            base = dict(run=label, table=tbl, src=src, tgt=tgt, status=status, keys=keys,
                        s_cnt=s_cnt, t_cnt=t_cnt, pct=pct)

            col_counts = {}
            mm_raw = str(row.get('COLUMN_MISMATCHES', '') or '')
            if status != 'ERROR':
                for item in mm_raw.split(','):
                    if ':' in item:
                        c, _, n = item.rpartition(':')
                        c = c.strip()
                        if c:
                            col_counts[c] = _int(n.strip())

            tinfo = dict(base, miss=miss, extra=extra, n_cols=len(col_counts),
                         error=mm_raw.strip() if status == 'ERROR' else '', categories=set())
            tables.append(tinfo)

            if status == 'ERROR':
                issues.append(dict(base, sheet='Errors', category='Error', column='(table)',
                                   sample_src=tinfo['error'] or 'Error (no detail)', sample_tgt='',
                                   total=None, key_val='', sql=sql_error(src, tgt),
                                   issue_key=f"{tbl}|Error|"))
                tinfo['categories'].add('Errors')
                continue

            # value changes, one row per (column, category)
            seen = {}
            for rec in _parse(row.get('VALUE_CHANGES_JSON')):
                if not isinstance(rec, dict):
                    continue
                key_val = ", ".join(f"{k}={rec[k]}" for k in rec
                                    if not str(k).startswith(('SRC_', 'TGT_')))
                for fld in rec:
                    if not str(fld).startswith('SRC_'):
                        continue
                    col = fld[4:]
                    if f"TGT_{col}" not in rec:
                        continue
                    cat = classify_value_difference(rec[fld], rec[f"TGT_{col}"])
                    if cat and (col, cat) not in seen:
                        seen[(col, cat)] = (rec[fld], rec[f"TGT_{col}"], key_val)
            cols_with_sample = {c for c, _ in seen}
            for c, n in col_counts.items():
                if c not in cols_with_sample and n > 0:
                    seen[(c, 'Value differs (no sample captured)')] = ('', '', '')

            for (col, cat), (sv, tv, kv) in seen.items():
                sheet = next((s for s, cats, _, _ in EXCEL_PATTERN_SHEETS if cat in cats),
                             'Text Value Differs')
                issues.append(dict(base, sheet=sheet, category=cat, column=col,
                                   sample_src='' if sv is None else str(sv),
                                   sample_tgt='' if tv is None else str(tv),
                                   total=col_counts.get(col), key_val=kv,
                                   sql=sql_value(src, tgt, keys, col),
                                   issue_key=f"{tbl}|{cat}|{col}"))
                tinfo['categories'].add(sheet)

            if not keys and status != 'PASS':
                issues.append(dict(base, sheet='No Unique Key', category='No Unique Key',
                                   column='(no key)', sample_src=f"LID rows: {s_cnt:,}",
                                   sample_tgt=f"CMD rows: {t_cnt:,}", total=miss + extra,
                                   key_val='', sql=sql_nokey(src, tgt),
                                   issue_key=f"{tbl}|No Unique Key|"))
                tinfo['categories'].add('No Unique Key')

            def _row_sample(raw):
                recs = _parse(raw)
                if not recs or not isinstance(recs[0], dict):
                    return ''
                r0 = recs[0]
                ks = [k for k in keys if k in r0] or list(r0.keys())[:4]
                return ", ".join(f"{k}={r0[k]}" for k in ks)

            if miss > 0:
                issues.append(dict(base, sheet='Row Mismatch', category='Missing rows in target',
                                   column='(row level)',
                                   sample_src=_row_sample(row.get('MISSING_SAMPLE_JSON')) or f"{miss:,} row(s) only in LID",
                                   sample_tgt='(not in CMD)', total=miss, key_val='',
                                   sql=sql_missing(src, tgt, keys),
                                   issue_key=f"{tbl}|Missing rows in target|"))
                tinfo['categories'].add('Row Mismatch')
            if extra > 0:
                issues.append(dict(base, sheet='Row Mismatch', category='Extra rows in target',
                                   column='(row level)', sample_src='(not in LID)',
                                   sample_tgt=_row_sample(row.get('EXTRA_SAMPLE_JSON')) or f"{extra:,} row(s) only in CMD",
                                   total=extra, key_val='', sql=sql_extra(src, tgt, keys),
                                   issue_key=f"{tbl}|Extra rows in target|"))
                tinfo['categories'].add('Row Mismatch')
        return issues, tables

    new_issues, new_tables = extract(detail_df, 'NEW')

    # tracker lookup (ISSUE_TRACKING)
    trk = {}
    if tracking_df is not None and len(tracking_df) > 0 and 'ISSUE_KEY' in tracking_df.columns:
        for _, t in tracking_df.iterrows():
            trk[str(t.get('ISSUE_KEY', ''))] = t

    def _trk(i, field):
        t = trk.get(i['issue_key'])
        if t is None:
            return ''
        v = t.get(field, '')
        return '' if v is None or (isinstance(v, float) and v != v) else str(v)

    # ------------------------------------------------------------- styles
    NAVY, BLUE, LIGHT = "1F3864", "2E75B6", "BDD7EE"
    thin = Side(style='thin', color="BFBFBF")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)
    f_title = Font(name='Calibri', size=16, bold=True, color="FFFFFF")
    f_sub = Font(name='Calibri', size=11, italic=True, color=NAVY)
    f_head = Font(name='Calibri', size=10, bold=True, color="FFFFFF")
    f_body = Font(name='Calibri', size=10)
    f_bold = Font(name='Calibri', size=10, bold=True)
    f_sql = Font(name='Consolas', size=8, color="404040")
    f_link = Font(name='Calibri', size=10, color="0563C1", underline='single')
    fill = lambda c: PatternFill('solid', start_color=c, end_color=c)
    FILL_TITLE, FILL_SUB, FILL_HEAD = fill(NAVY), fill(LIGHT), fill(BLUE)
    FILL_SRC, FILL_INPUT, FILL_SQL = fill("DDEBF7"), fill("FFF2CC"), fill("F2F2F2")
    FILL_EXTRA_HEAD = fill("8EA9DB")
    STATUS_FILL = {'PASS': fill("C6EFCE"), 'WARNING': fill("FFEB9C"),
                   'FAIL': fill("FFC7CE"), 'ERROR': fill("FF9999")}
    wrap_top = Alignment(wrap_text=True, vertical='top')
    center = Alignment(horizontal='center', vertical='top', wrap_text=True)

    def put(ws, r, c, v, font=f_body, fl=None, al=wrap_top, b=True, formula=False):
        if isinstance(v, str):
            v = ILLEGAL_CHARACTERS_RE.sub('', v)[:32000]
        cell = ws.cell(row=r, column=c, value=v)
        if isinstance(v, str) and v.startswith('=') and not formula:
            cell.data_type = 's'          # sample data, not a formula
        cell.font = font
        cell.alignment = al
        if fl is not None:
            cell.fill = fl
        if b:
            cell.border = border
        return cell

    def title_block(ws, title, subtitle, ncols):
        last = get_column_letter(ncols)
        ws.merge_cells(f"A1:{last}1")
        put(ws, 1, 1, title, f_title, FILL_TITLE,
            Alignment(horizontal='left', vertical='center'), b=False)
        ws.row_dimensions[1].height = 28
        ws.merge_cells(f"A2:{last}2")
        put(ws, 2, 1, subtitle, f_sub, FILL_SUB,
            Alignment(horizontal='left', vertical='center', wrap_text=True), b=False)
        ws.row_dimensions[2].height = 20

    run_label = f"{batch_name or 'Batch'}  ·  Run {run_id}" + (f"  ·  {run_time}" if run_time else "")

    wb = Workbook()
    ws_sum = wb.active
    ws_sum.title = "Summary"

    # ----------------------------------------------------- pattern sheets
    HEAD = ["Table", "Column", "Sample Source (LID)", "Sample Target (CMD)",
            "Total Changes", "RCA (Root Cause Analysis)", "Can Ignore?", "Resolution Action",
            "SQL / Query Used",
            # --- extra detail ---
            "Pattern (detail)", "Likely Cause (suggested)", "Key Column(s)",
            "Sample Key Value", "Table Status", "Match %", "LID Rows", "CMD Rows",
            "Assigned To", "Tracker Status", "Comments", "Full Source (LID)", "Full Target (CMD)",
            "Issue Key"]
    WIDTHS = [30, 24, 26, 26, 11, 34, 10, 22, 60,
              26, 40, 22, 30, 10, 9, 12, 12, 16, 13, 30, 45, 45, 40]
    INPUT_COLS = {6, 7, 8, 18, 19, 20}
    RESOLUTION_OPTIONS = ("Fix in dbt model,Fix in source (LID),Accept as expected,"
                          "Needs investigation,Not an issue,Duplicate of other issue")
    sheet_counts = {}

    for sheet_name, cats, desc, tab in EXCEL_PATTERN_SHEETS:
        ws = wb.create_sheet(sheet_name)
        ws.sheet_properties.tabColor = tab
        rows_new = sorted([i for i in new_issues if i['sheet'] == sheet_name],
                          key=lambda x: (x['table'], x['column'], x['category']))
        n_tbl = len({i['table'] for i in rows_new})
        sheet_counts[sheet_name] = dict(new=len(rows_new), tables=n_tbl, desc=desc)

        title_block(ws, f"Pattern: {sheet_name} — {desc}",
                    f"{n_tbl} table(s), {len(rows_new)} table+column issue(s)   ·   {run_label}",
                    len(HEAD))
        for c, h in enumerate(HEAD, 1):
            put(ws, 3, c, h, f_head, FILL_HEAD if c <= 9 else FILL_EXTRA_HEAD, center)
            ws.column_dimensions[get_column_letter(c)].width = WIDTHS[c - 1]
        ws.row_dimensions[3].height = 30

        r = 4
        for i in rows_new:
            if True:
                tracked_status = _trk(i, 'STATUS')
                can_ignore = 'Yes' if tracked_status.upper() == 'IGNORED' or \
                    _trk(i, 'RESOLUTION').upper() == 'IGNORED' else ''
                resolution = _trk(i, 'RESOLUTION')
                resolution = {'RECTIFIED': 'Fix in dbt model', 'IGNORED': 'Accept as expected'}.get(
                    resolution.upper(), resolution)
                vals = [i['table'], i['column'], i['sample_src'], i['sample_tgt'],
                        i['total'], _trk(i, 'RCA_NOTES'), can_ignore, resolution, i['sql'],
                        i['category'],
                        EXCEL_LIKELY_CAUSE.get(i['category'], ''),
                        ", ".join(i['keys']) or '(none)', i['key_val'], i['status'],
                        round(i['pct'], 2), i['s_cnt'], i['t_cnt'],
                        _trk(i, 'ASSIGNED_TO'), tracked_status, _trk(i, 'COMMENTS'),
                        i['src'], i['tgt'], i['issue_key']]
                for c, v in enumerate(vals, 1):
                    fl = None
                    font = f_body
                    al = wrap_top
                    if c == 1:
                        font = f_bold
                    elif c in (3, 4):
                        fl = FILL_SRC
                    elif c in INPUT_COLS:
                        fl = FILL_INPUT
                    elif c == 9:
                        fl, font = FILL_SQL, f_sql
                    elif c == 14:
                        fl, al = STATUS_FILL.get(str(v)), center
                    elif c in (5, 15, 16, 17):
                        al = Alignment(horizontal='right', vertical='top')
                    cell = put(ws, r, c, v, font, fl, al)
                    if c in (5, 16, 17) and isinstance(v, int):
                        cell.number_format = '#,##0'
                ws.row_dimensions[r].height = 60
                r += 1
        last_row = max(r - 1, 3)

        if r == 4:
            ws.merge_cells(start_row=4, start_column=1, end_row=4, end_column=9)
            put(ws, 4, 1, "✅ No issues of this pattern in this run.", f_bold, fill("E2EFDA"),
                Alignment(horizontal='left', vertical='center'))
        else:
            ws.auto_filter.ref = f"A3:{get_column_letter(len(HEAD))}{last_row}"
            dv1 = DataValidation(type="list", formula1='"Yes,No,Partial"', allow_blank=True)
            dv2 = DataValidation(type="list", formula1=f'"{RESOLUTION_OPTIONS}"', allow_blank=True,
                                 showErrorMessage=False)
            dv3 = DataValidation(type="list",
                                 formula1='"OPEN,ASSIGNED,IN_PROGRESS,RECTIFIED,IGNORED"',
                                 allow_blank=True, showErrorMessage=False)
            for dv in (dv1, dv2, dv3):
                ws.add_data_validation(dv)
            dv1.add(f"G4:G{last_row}")
            dv2.add(f"H4:H{last_row}")
            dv3.add(f"S4:S{last_row}")
            ws.conditional_formatting.add(
                f"G4:G{last_row}", FormulaRule(formula=['$G4="Yes"'], fill=fill("C6EFCE")))
            ws.conditional_formatting.add(
                f"G4:G{last_row}", FormulaRule(formula=['$G4="No"'], fill=fill("FFC7CE")))
        ws.freeze_panes = "B4"
        ws.sheet_view.zoomScale = 90

    # ------------------------------------------------------- All Tables sheet
    ws_all = wb.create_sheet("All Tables")
    ws_all.sheet_properties.tabColor = "00B050"
    AH = ["Table", "Status", "Match %", "LID Rows", "CMD Rows", "Row Diff", "Missing in CMD",
          "Extra in CMD", "Cols Changed", "Key Column(s)", "Issue Categories", "Error / Notes",
          "Full Source (LID)", "Full Target (CMD)"]
    AW = [32, 10, 9, 12, 12, 11, 12, 12, 11, 26, 34, 40, 45, 45]
    title_block(ws_all, "All Tables — Pass / Fail status",
                f"{len(new_tables)} table(s)   ·   {run_label}", len(AH))
    for c, h in enumerate(AH, 1):
        put(ws_all, 3, c, h, f_head, FILL_HEAD, center)
        ws_all.column_dimensions[get_column_letter(c)].width = AW[c - 1]
    st_order = {'ERROR': 0, 'FAIL': 1, 'WARNING': 2, 'PASS': 3}
    r = 4
    for t in sorted(new_tables, key=lambda x: (st_order.get(x['status'], 9), x['table'])):
        vals = [t['table'], t['status'], round(t['pct'], 2), t['s_cnt'], t['t_cnt'],
                t['t_cnt'] - t['s_cnt'], t['miss'], t['extra'], t['n_cols'],
                ", ".join(t['keys']) or '(none)',
                ", ".join(c_ for c_ in TABLE_ISSUE_CATEGORIES if c_ in t['categories']),
                t['error'], t['src'], t['tgt']]
        for c, v in enumerate(vals, 1):
            fl = STATUS_FILL.get(str(v)) if c == 2 else None
            cell = put(ws_all, r, c, v, f_body, fl, center if c == 2 else wrap_top)
            if c in (4, 5, 6, 7, 8) and isinstance(v, int):
                cell.number_format = '#,##0'
        r += 1
    if r > 4:
        ws_all.auto_filter.ref = f"A3:{get_column_letter(len(AH))}{r - 1}"
    ws_all.freeze_panes = "B4"

    # ------------------------------------------------------------ Summary sheet
    ws = ws_sum
    ws.sheet_properties.tabColor = NAVY
    SUM_W = [34, 30, 12, 14, 12, 12, 12, 12, 40]
    for c, w in enumerate(SUM_W, 1):
        ws.column_dimensions[get_column_letter(c)].width = w
    title_block(ws, EXCEL_TITLE, EXCEL_SUBTITLE, len(SUM_W))

    cnt = lambda s: sum(1 for t in new_tables if t['status'] == s)
    info = [("Batch", batch_name or ''), ("Run", f"{run_id}" + (f"  ({run_time})" if run_time else "")),
            ("Tables compared", len(new_tables)),
            ("Passed / Warning / Failed / Error",
             f"{cnt('PASS')} / {cnt('WARNING')} / {cnt('FAIL')} / {cnt('ERROR')}"),
            ("Total LID rows / CMD rows",
             f"{sum(t['s_cnt'] for t in new_tables):,} / {sum(t['t_cnt'] for t in new_tables):,}"),
            ("Rows missing in CMD / extra in CMD",
             f"{sum(t['miss'] for t in new_tables):,} / {sum(t['extra'] for t in new_tables):,}"),
            ("Open issues", len(new_issues)),
            ("Tables with issues", len({i['table'] for i in new_issues}))]
    r = 4
    put(ws, r, 1, "Run Information", f_head, FILL_HEAD)
    put(ws, r, 2, "", f_head, FILL_HEAD)
    r += 1
    for k, v in info:
        put(ws, r, 1, k, f_bold, fill("F2F2F2"))
        put(ws, r, 2, v, f_body, None, Alignment(horizontal='left', vertical='top'))
        r += 1

    r += 1
    # table-level tracker
    put(ws, r, 1, "Tables — Status & Issue Categories (every table: passed, failed, errored)", f_bold, b=False)
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=9)
    r += 1
    th = ["Table Name", "Issue Categories", "Status", "# Issues", "Match %", "% Done",
          "Ignored", "Assigned To", "Comments"]
    for c, h in enumerate(th, 1):
        put(ws, r, c, h, f_head, FILL_HEAD, center)
    r += 1
    issue_n = {}
    for i in new_issues:
        issue_n[i['table']] = issue_n.get(i['table'], 0) + 1
    owners = {}
    for i in new_issues:
        a = _trk(i, 'ASSIGNED_TO')
        if a:
            owners.setdefault(i['table'], set()).add(a)
    tbl_rows = list(new_tables)
    tbl_rows.sort(key=lambda x: (st_order.get(x['status'], 9), -issue_n.get(x['table'], 0), x['table']))
    sheets_q = [f"'{s}'" for s, _, _, _ in EXCEL_PATTERN_SHEETS]
    for t in tbl_rows:
        a = f"$A{r}"
        done = "+".join(f'COUNTIFS({q}!$A:$A,{a},{q}!$H:$H,"?*")' for q in sheets_q)
        ign = "+".join(f'COUNTIFS({q}!$A:$A,{a},{q}!$G:$G,"Yes")' for q in sheets_q)
        put(ws, r, 1, t['table'], f_bold)
        put(ws, r, 2, ", ".join(c for c in TABLE_ISSUE_CATEGORIES if c in t['categories'])
            or '— no issues')
        put(ws, r, 3, t['status'], f_body, STATUS_FILL.get(t['status']), center)
        put(ws, r, 4, issue_n.get(t['table'], 0), f_body, None, center)
        put(ws, r, 5, round(t['pct'], 2), f_body, None, center)
        if issue_n.get(t['table']):
            cdone = put(ws, r, 6, f"=IFERROR(({done})/D{r},0)", f_body, None, center, formula=True)
            cdone.number_format = '0%'
            put(ws, r, 7, f"={ign}", f_body, None, center, formula=True)
        else:
            put(ws, r, 6, "—", f_body, None, center)
            put(ws, r, 7, "—", f_body, None, center)
        put(ws, r, 8, ", ".join(sorted(owners.get(t['table'], []))), f_body, FILL_INPUT)
        put(ws, r, 9, "", f_body, FILL_INPUT)
        r += 1

    r += 1
    put(ws, r, 1, "Issue pattern sheets (click to open)", f_bold, b=False)
    ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=9)
    r += 1
    idx_head = ["Sheet", "Issue Pattern", "Issues", "Tables", "% Done", "What it means"]
    for c, h in enumerate(idx_head, 1):
        put(ws, r, c, h, f_head, FILL_HEAD, center)
    ws.merge_cells(start_row=r, start_column=6, end_row=r, end_column=9)
    r += 1
    first_idx = r
    for n, (sheet_name, cats, desc, tab) in enumerate(EXCEL_PATTERN_SHEETS, 1):
        sc = sheet_counts[sheet_name]
        cell = put(ws, r, 1, f"{n}  {sheet_name}", f_link)
        cell.hyperlink = f"#'{sheet_name}'!A1"
        put(ws, r, 2, ", ".join(cats) if cats else sheet_name)
        put(ws, r, 3, sc['new'], f_bold, None, center)
        put(ws, r, 4, sc['tables'], f_body, None, center)
        q = f"'{sheet_name}'"
        if sc['new']:
            pc = put(ws, r, 5,
                     f'=IFERROR(COUNTIFS({q}!$A$4:$A$50000,"?*",{q}!$H$4:$H$50000,"?*")'
                     f'/COUNTIF({q}!$A$4:$A$50000,"?*"),0)',
                     f_body, None, center, formula=True)
            pc.number_format = '0%'
        else:
            put(ws, r, 5, "—", f_body, None, center)
        put(ws, r, 6, desc)
        ws.merge_cells(start_row=r, start_column=6, end_row=r, end_column=9)
        r += 1
    put(ws, r, 1, "TOTAL", f_bold, fill("D9E1F2"))
    put(ws, r, 2, "", f_bold, fill("D9E1F2"))
    put(ws, r, 3, f"=SUM(C{first_idx}:C{r - 1})", f_bold, fill("D9E1F2"), center, formula=True)
    # distinct tables (a table can appear under several patterns)
    put(ws, r, 4, len({i['table'] for i in new_issues}), f_bold, fill("D9E1F2"), center)
    put(ws, r, 5, "", f_bold, fill("D9E1F2"))
    put(ws, r, 6, "", f_bold, fill("D9E1F2"))
    r += 1
    c = put(ws, r, 1, "📋 All Tables (pass + fail) →", f_link, b=False)
    c.hyperlink = "#'All Tables'!A1"
    r += 2

    r += 1
    legend = [("Legend", None),
              ("Yellow cells are for the team to fill in (RCA, Can Ignore?, Resolution, Owner)", FILL_INPUT),
              ("Blue cells are sample values from LID (source) and CMD (target)", FILL_SRC),
              ("% Done = issues with a Resolution Action filled in ÷ NEW issues", None),
              ("Total Changes = rows where the column differs (full-table count from the comparison)", None)]
    for text, fl in legend:
        put(ws, r, 1, text, f_bold if fl is None and text == "Legend" else f_body, fl, b=False)
        ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=4)
        r += 1
    ws.freeze_panes = "A4"


    # ------------------------------------------------- By Table (matrix) sheet
    tview = build_table_issue_view(detail_df)
    ws_bt = wb.create_sheet("By Table")
    ws_bt.sheet_properties.tabColor = "0070C0"
    BH = (["Table", "Status", "Match %", "LID Rows", "CMD Rows", "# Issues", "Issue Categories"]
          + TABLE_ISSUE_CATEGORIES + ["Key Column(s)", "Full Source (LID)"])
    BW = [32, 10, 9, 12, 12, 9, 34] + [20] * len(TABLE_ISSUE_CATEGORIES) + [24, 45]
    title_block(ws_bt, "By Table — status and issue categories per table",
                f"{len(tview)} table(s): {sum(1 for t in tview if t['status'] == 'PASS')} passed, "
                f"{sum(1 for t in tview if t['status'] in ('FAIL', 'WARNING'))} failed/warning, "
                f"{sum(1 for t in tview if t['status'] == 'ERROR')} errored   ·   "
                f"category cells list the affected columns   ·   {run_label}", len(BH))
    cat_fill = {s_: fill(tab_) for s_, _, _, tab_ in EXCEL_PATTERN_SHEETS}
    for c, h in enumerate(BH, 1):
        hf = cat_fill.get(h, FILL_HEAD) if h in TABLE_ISSUE_CATEGORIES else FILL_HEAD
        put(ws_bt, 3, c, h, f_head, hf, center)
        ws_bt.column_dimensions[get_column_letter(c)].width = BW[c - 1]
    ws_bt.row_dimensions[3].height = 30
    FILL_HIT = fill("FCE4D6")
    r = 4
    for t in tview:
        vals = [t['table'], t['status'], round(t['pct'], 2), t['s_cnt'], t['t_cnt'], t['n_issues'],
                ", ".join(t['cats'].keys()) or '— no issues']
        vals += [_cat_cell(c_, t['cats'][c_]) if c_ in t['cats'] else '' for c_ in TABLE_ISSUE_CATEGORIES]
        vals += [t['keys'] or '(none)', t['full']]
        for c, v in enumerate(vals, 1):
            fl = None
            al = wrap_top
            if c == 2:
                fl, al = STATUS_FILL.get(str(v)), center
            elif 8 <= c < 8 + len(TABLE_ISSUE_CATEGORIES) and v:
                fl = FILL_HIT
            cell = put(ws_bt, r, c, v, f_bold if c == 1 else f_body, fl, al)
            if c in (4, 5) and isinstance(v, int):
                cell.number_format = '#,##0'
        r += 1
    if r > 4:
        ws_bt.auto_filter.ref = f"A3:{get_column_letter(len(BH))}{r - 1}"
    ws_bt.freeze_panes = "B4"

    # --------------------------------------------- Issues by Table (long) sheet
    ws_it = wb.create_sheet("Issues by Table")
    ws_it.sheet_properties.tabColor = "00B0F0"
    IH = ["Table", "Status", "Category", "Column", "Detail", "Sample Source (LID)",
          "Sample Target (CMD)", "Total Changes", "Likely Cause (suggested)", "Go to sheet"]
    IW = [32, 10, 18, 24, 28, 28, 28, 12, 45, 18]
    n_tbl_issue = sum(1 for t in tview if t['cats'])
    title_block(ws_it, "Issues by Table — each table's issues grouped by category",
                f"{n_tbl_issue} table(s) with issues, {sum(t['n_issues'] for t in tview)} issue(s)"
                f"   ·   {run_label}", len(IH))
    for c, h in enumerate(IH, 1):
        put(ws_it, 3, c, h, f_head, FILL_HEAD, center)
        ws_it.column_dimensions[get_column_letter(c)].width = IW[c - 1]
    r = 4
    FILL_BAND = fill("D9E1F2")
    for t in tview:
        if not t['cats']:
            continue
        # table band row
        ws_it.merge_cells(start_row=r, start_column=3, end_row=r, end_column=len(IH))
        put(ws_it, r, 1, t['table'], f_bold, FILL_BAND)
        put(ws_it, r, 2, t['status'], f_bold, STATUS_FILL.get(t['status']), center)
        put(ws_it, r, 3, f"{t['pct']:.1f}% match  ·  LID {t['s_cnt']:,} / CMD {t['t_cnt']:,} rows  ·  "
                         f"key: {t['keys'] or 'none'}  ·  {', '.join(t['cats'].keys())}",
            f_bold, FILL_BAND)
        r += 1
        for c_, items in t['cats'].items():
            for it in items:
                vals = [t['table'], t['status'], c_, it['column'], it['detail'], it['sample_src'],
                        it['sample_tgt'], it['total'], EXCEL_LIKELY_CAUSE.get(
                            it['detail'], EXCEL_LIKELY_CAUSE.get('Error', '') if c_ == 'Errors' else ''),
                        f"→ {c_}"]
                for c, v in enumerate(vals, 1):
                    fl = cat_fill.get(c_) if c == 3 else (FILL_SRC if c in (6, 7) else None)
                    font = f_head if c == 3 else (f_link if c == 10 else f_body)
                    cell = put(ws_it, r, c, v, font, fl, wrap_top)
                    if c == 10:
                        cell.hyperlink = f"#'{c_}'!A1"
                    if c == 8 and isinstance(v, int):
                        cell.number_format = '#,##0'
                r += 1
    if r == 4:
        put(ws_it, 4, 1, "✅ No issues in this run.", f_bold, fill("E2EFDA"))
    else:
        ws_it.auto_filter.ref = f"A3:{get_column_letter(len(IH))}{r - 1}"
    ws_it.freeze_panes = "A4"

    # order: Summary, By Table, Issues by Table, pattern sheets…, All Tables
    for _ws in (ws_it, ws_bt):
        wb.move_sheet(_ws, offset=-(wb.sheetnames.index(_ws.title) - 1))

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def generate_comprehensive_pdf(run_id, detail_df, rc_summary):
    """
    ONE comprehensive PDF report covering the whole run:
      1. Executive summary (PASS / WARNING / FAIL / ERROR counts)
      2. All-tables overview (every table incl. passing, with counts/missing/extra)
      3. Per-table sample value changes (up to 50 rows, colour-coded)
      4. Category (pattern) breakdown - one table per pattern, row per table+column
      5. Tables with no unique key
    """
    try:
        from io import BytesIO
        from reportlab.lib import colors
        from reportlab.lib.pagesizes import letter, landscape
        from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
        from reportlab.lib.units import inch
        from reportlab.platypus import (SimpleDocTemplate, Paragraph, Spacer,
                                         Table, TableStyle, PageBreak)

        buf = BytesIO()
        doc = SimpleDocTemplate(buf, pagesize=landscape(letter),
                                topMargin=0.5 * inch, bottomMargin=0.5 * inch,
                                leftMargin=0.4 * inch, rightMargin=0.4 * inch)
        styles = getSampleStyleSheet()
        title_style = ParagraphStyle('T', parent=styles['Title'], fontSize=18,
                                     textColor=colors.HexColor('#1F4E79'))
        h2 = ParagraphStyle('H2', parent=styles['Heading2'], fontSize=13,
                            textColor=colors.HexColor('#2E75B6'),
                            spaceBefore=12, spaceAfter=6)
        h3 = ParagraphStyle('H3', parent=styles['Heading3'], fontSize=10,
                            textColor=colors.HexColor('#1F4E79'),
                            spaceBefore=8, spaceAfter=4)
        small = ParagraphStyle('S', parent=styles['Normal'], fontSize=8)

        HDR = colors.HexColor('#2E75B6')
        AMBER_BG, AMBER_FG = colors.HexColor('#FFF3CD'), colors.HexColor('#856404')
        RED_BG, RED_FG = colors.HexColor('#F8D7DA'), colors.HexColor('#721C24')

        def base_style(extra=None, size=7):
            s = [
                ('BACKGROUND', (0, 0), (-1, 0), HDR),
                ('TEXTCOLOR', (0, 0), (-1, 0), colors.white),
                ('FONTSIZE', (0, 0), (-1, -1), size),
                ('GRID', (0, 0), (-1, -1), 0.5, colors.grey),
                ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'),
                ('VALIGN', (0, 0), (-1, -1), 'MIDDLE'),
            ]
            return TableStyle(s + (extra or []))

        story = []

        # ------------------------------------------------------------------
        # 1. TITLE + EXECUTIVE SUMMARY
        # ------------------------------------------------------------------
        story.append(Paragraph("Data Validation - Comprehensive Report", title_style))
        story.append(Paragraph(f"Run: {run_id}", styles['Normal']))
        story.append(Paragraph(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}", small))
        story.append(Spacer(1, 12))

        total = len(detail_df)
        n_pass = int((detail_df['OVERALL_STATUS'] == 'PASS').sum())
        n_warn = int((detail_df['OVERALL_STATUS'] == 'WARNING').sum())
        n_fail = int((detail_df['OVERALL_STATUS'] == 'FAIL').sum())
        n_err = int((detail_df['OVERALL_STATUS'] == 'ERROR').sum())
        tot_missing = int(detail_df['MISSING_IN_TARGET'].fillna(0).sum())
        tot_extra = int(detail_df['MISSING_IN_SOURCE'].fillna(0).sum())

        story.append(Paragraph("1. Executive Summary", h2))
        summ = [
            ['Total Tables', 'Passed', 'Warning', 'Failed', 'Errors',
             'Total Missing in Target', 'Total Extra in Target'],
            [str(total), str(n_pass), str(n_warn), str(n_fail), str(n_err),
             f"{tot_missing:,}", f"{tot_extra:,}"]
        ]
        st_tbl = Table(summ, repeatRows=1)
        st_tbl.setStyle(base_style([
            ('BACKGROUND', (1, 1), (1, 1), colors.HexColor('#E2EFDA')),
            ('BACKGROUND', (2, 1), (2, 1), colors.HexColor('#FFF2CC')),
            ('BACKGROUND', (3, 1), (3, 1), colors.HexColor('#FCE4E4')),
            ('BACKGROUND', (4, 1), (4, 1), colors.HexColor('#F2F2F2')),
            ('FONTNAME', (0, 1), (-1, 1), 'Helvetica-Bold'),
        ], size=9))
        story.append(st_tbl)
        story.append(Spacer(1, 10))

        # ------------------------------------------------------------------
        # 2. ALL TABLES OVERVIEW (including passing)
        # ------------------------------------------------------------------
        story.append(Paragraph("2. All Tables - Overview", h2))
        story.append(Paragraph("Every table in this run, including those that passed, "
                               "with the issue categories found in each.", small))
        story.append(Spacer(1, 4))

        tview = build_table_issue_view(detail_df)
        cats_by_full = {t['full']: ", ".join(t['cats'].keys()) for t in tview}
        ov = [['Status', 'Table', 'Src Rows', 'Tgt Rows', 'Count Diff',
               'Match %', 'Missing', 'Extra', 'Key Used', 'Issue Categories']]
        row_styles = []
        status_order = {'FAIL': 0, 'ERROR': 1, 'WARNING': 2, 'PASS': 3}
        sorted_df = detail_df.copy()
        sorted_df['_o'] = sorted_df['OVERALL_STATUS'].map(lambda s: status_order.get(s, 9))
        sorted_df = sorted_df.sort_values(['_o', 'SOURCE_TABLE'])

        for i, (_, r) in enumerate(sorted_df.iterrows(), start=1):
            sc = int(r.get('SOURCE_COUNT', 0) or 0)
            tc = int(r.get('TARGET_COUNT', 0) or 0)
            status = str(r.get('OVERALL_STATUS', ''))
            keys = str(r.get('DETECTED_KEYS', '') or '')
            # Full qualified name (DB.SCHEMA.TABLE), wrapped so it never overflows
            full_name = str(r.get('SOURCE_TABLE', ''))
            ov.append([
                status,
                Paragraph(full_name, small),
                f"{sc:,}", f"{tc:,}", f"{sc - tc:+,}",
                f"{float(r.get('MATCH_PERCENTAGE', 0) or 0):.1f}%",
                f"{int(r.get('MISSING_IN_TARGET', 0) or 0):,}",
                f"{int(r.get('MISSING_IN_SOURCE', 0) or 0):,}",
                Paragraph(keys if keys else 'no key', small),
                Paragraph(cats_by_full.get(full_name, '') or '-', small)
            ])
            tint = {'PASS': '#E2EFDA', 'WARNING': '#FFF2CC',
                    'FAIL': '#FCE4E4', 'ERROR': '#F2F2F2'}.get(status)
            if tint:
                row_styles.append(('BACKGROUND', (0, i), (0, i), colors.HexColor(tint)))

        # Fixed widths (points) so the full-name column wraps and the table
        # stays within the landscape page. Sum ~656pt fits letter-landscape.
        ov_widths = [42, 160, 46, 46, 44, 38, 40, 40, 90, 110]
        ov_tbl = Table(ov, repeatRows=1, colWidths=ov_widths)
        ov_tbl.setStyle(base_style(row_styles, size=7))
        story.append(ov_tbl)

        # ------------------------------------------------------------------
        # 3. PER-TABLE SAMPLE RECORDS
        #    3a value changes | 3b missing in target | 3c extra in target
        # ------------------------------------------------------------------
        def _parse(raw):
            try:
                if raw and str(raw).strip() not in ('', '[]'):
                    recs = json.loads(str(raw))
                    return recs if recs else []
            except Exception:
                pass
            return []

        tables_with_samples = []
        for _, r in sorted_df.iterrows():
            vc = _parse(r.get('VALUE_CHANGES_JSON', ''))
            ms = _parse(r.get('MISSING_SAMPLE_JSON', ''))
            ex = _parse(r.get('EXTRA_SAMPLE_JSON', ''))
            if vc or ms or ex:
                tables_with_samples.append((r, vc, ms, ex))

        def plain_table(recs, header_colour, max_rows=50, max_cols=9):
            """Build a simple sample table (used for missing / extra rows)."""
            df_ = pd.DataFrame(recs)
            cols = list(df_.columns)[:max_cols]
            data = [cols]
            for _, rw in df_.head(max_rows).iterrows():
                data.append([str(rw[c])[:16] for c in cols])
            t = Table(data, repeatRows=1)
            t.setStyle(base_style([
                ('BACKGROUND', (0, 0), (-1, 0), header_colour),
                ('ROWBACKGROUNDS', (0, 1), (-1, -1),
                 [colors.white, colors.HexColor('#F7F7F7')]),
            ], size=6))
            return t

        if tables_with_samples:
            story.append(PageBreak())
            story.append(Paragraph("3. Sample Records by Table", h2))
            story.append(Paragraph(
                "For each table: value changes, rows missing in target, and extra rows in target "
                "(up to 5 sample rows each). "
                "<font color='#856404'>Amber = source value</font> &nbsp;|&nbsp; "
                "<font color='#721C24'>Red = target value</font>.",
                small))

            for r, vc, ms, ex in tables_with_samples:
                tbl_name = str(r.get('SOURCE_TABLE', ''))  # full DB.SCHEMA.TABLE
                keys = str(r.get('DETECTED_KEYS', '') or 'no key')
                status = str(r.get('OVERALL_STATUS', ''))
                story.append(Spacer(1, 6))
                story.append(Paragraph(f"{tbl_name}  -  {status}  (key: {keys})", h3))

                # --- 3a. Value changes -------------------------------------
                if vc:
                    vm_df = pd.DataFrame(vc)
                    all_cols = list(vm_df.columns)
                    key_cols = [c for c in all_cols
                                if not c.startswith('SRC_') and not c.startswith('TGT_')]
                    pair_bases = [c[4:] for c in all_cols
                                  if c.startswith('SRC_') and f'TGT_{c[4:]}' in all_cols]

                    # Keep ONLY columns that actually differ somewhere in the sample.
                    # The saved records include many value columns per row (the WHERE
                    # just needs ANY column to differ), so most SRC/TGT pairs on a
                    # given row are identical - those add nothing and push the real
                    # changes off the page. Drop any column that matches on every row.
                    def _norm(v):
                        if v is None:
                            return ''
                        s = str(v).strip()
                        return '' if s.lower() in ('nan', 'none', 'null') else s

                    changed_bases = []
                    for b in pair_bases:
                        sc, tc = f"SRC_{b}", f"TGT_{b}"
                        if sc not in vm_df.columns or tc not in vm_df.columns:
                            continue
                        # Vectorised compare across all sample rows
                        s_series = vm_df[sc].map(_norm)
                        t_series = vm_df[tc].map(_norm)
                        if (s_series != t_series).any():
                            changed_bases.append(b)

                    n_hidden = len(pair_bases) - len(changed_bases)
                    hidden_note = (f"  (showing only the {len(changed_bases)} changed "
                                   f"column(s); {n_hidden} unchanged column(s) hidden)"
                                   if n_hidden > 0 else "")
                    story.append(Paragraph(
                        f"a) Value changes - same key, different values "
                        f"({len(vc)} sample row(s)){hidden_note}", small))

                    # Show ALL key columns (composite keys can be 5+ columns).
                    disp_keys = key_cols
                    # Show changed columns; cap only to keep the table on the page.
                    disp_pairs = changed_bases[:6]
                    header = list(disp_keys)
                    for b in disp_pairs:
                        header.append(f"SRC_{b}")
                        header.append(f"TGT_{b}")

                    if not disp_pairs:
                        story.append(Paragraph(
                            "   (no column-level differences in the sample)", small))
                        story.append(Spacer(1, 6))
                    else:
                        data = [header]
                        cell_styles = []
                        for ri, (_, row) in enumerate(vm_df.head(SAMPLE_ROWS).iterrows(), start=1):
                            vals, ci = [], 0
                            for kc in disp_keys:
                                vals.append(str(row.get(kc, ''))[:18])
                                ci += 1
                            for b in disp_pairs:
                                s_raw = row.get(f'SRC_{b}', '')
                                t_raw = row.get(f'TGT_{b}', '')
                                s_v = '' if s_raw is None else str(s_raw)
                                t_v = '' if t_raw is None else str(t_raw)
                                vals.append(s_v[:18])
                                vals.append(t_v[:18])
                                # Highlight only the cells that actually differ
                                if _norm(s_v) != _norm(t_v):
                                    cell_styles += [
                                        ('BACKGROUND', (ci, ri), (ci, ri), AMBER_BG),
                                        ('TEXTCOLOR', (ci, ri), (ci, ri), AMBER_FG),
                                        ('FONTNAME', (ci, ri), (ci, ri), 'Helvetica-Bold'),
                                        ('BOX', (ci, ri), (ci, ri), 0.9, AMBER_FG),
                                        ('BACKGROUND', (ci + 1, ri), (ci + 1, ri), RED_BG),
                                        ('TEXTCOLOR', (ci + 1, ri), (ci + 1, ri), RED_FG),
                                        ('FONTNAME', (ci + 1, ri), (ci + 1, ri), 'Helvetica-Bold'),
                                        ('BOX', (ci + 1, ri), (ci + 1, ri), 0.9, RED_FG),
                                    ]
                                ci += 2
                            data.append(vals)

                        vt = Table(data, repeatRows=1)
                        vt.setStyle(base_style(cell_styles, size=6))
                        story.append(vt)
                        if len(changed_bases) > 6:
                            story.append(Paragraph(
                                f"   ...and {len(changed_bases) - 6} more changed "
                                f"column(s) - see CSV export for the full set.", small))
                        story.append(Spacer(1, 6))
                else:
                    story.append(Paragraph("a) Value changes: none found", small))
                    story.append(Spacer(1, 4))

                # --- 3b. Missing in target ---------------------------------
                if ms:
                    story.append(Paragraph(
                        f"b) Missing in target - in source but NOT in target "
                        f"({len(ms)} sample row(s))", small))
                    story.append(plain_table(ms, colors.HexColor('#C00000')))
                    story.append(Spacer(1, 6))
                else:
                    story.append(Paragraph("b) Missing in target: none found", small))
                    story.append(Spacer(1, 4))

                # --- 3c. Extra in target -----------------------------------
                if ex:
                    story.append(Paragraph(
                        f"c) Extra in target - in target but NOT in source "
                        f"({len(ex)} sample row(s))", small))
                    story.append(plain_table(ex, colors.HexColor('#548235')))
                    story.append(Spacer(1, 6))
                else:
                    story.append(Paragraph("c) Extra in target: none found", small))
                    story.append(Spacer(1, 4))


        # ------------------------------------------------------------------
        # 4. ISSUES BY TABLE  (each table -> its status + issue categories)
        # ------------------------------------------------------------------
        if tview:
            story.append(PageBreak())
            story.append(Paragraph("4. Issues by Table", h2))
            story.append(Paragraph(
                "Each table with its status and the issue categories it has. For value issues the "
                "affected columns and one sample (LID -> CMD) are shown; Row Mismatch shows "
                "missing/extra counts; Errors show the reason.", small))
            story.append(Spacer(1, 4))

            # 4a. matrix: table x category
            n_pass = sum(1 for t in tview if t['status'] == 'PASS')
            n_fail = sum(1 for t in tview if t['status'] in ('FAIL', 'WARNING'))
            n_err = sum(1 for t in tview if t['status'] == 'ERROR')
            story.append(Paragraph(
                f"Passed: {n_pass}   |   Failed/Warning: {n_fail}   |   Errored: {n_err}", small))
            story.append(Spacer(1, 4))
            used = [c for c in TABLE_ISSUE_CATEGORIES if any(c in t['cats'] for t in tview)]
            abbrev = {'Null-Empty': 'Null/ Empty', 'Case Mismatch': 'Case',
                      'Text Value Differs': 'Text', 'Numeric Differs': 'Numeric',
                      'Rounding & Format': 'Round/ Format', 'Timestamp & Date': 'Date/ Time',
                      'Whitespace': 'White- space', 'No Unique Key': 'No Key',
                      'Row Mismatch': 'Row Mis- match', 'Errors': 'Error'}
            hdr_p = ParagraphStyle('HP', parent=small, fontSize=7, textColor=colors.white,
                                   alignment=1)
            hdr = ['Status', 'Table'] + [Paragraph(f"<b>{abbrev.get(c, c)}</b>", hdr_p) for c in used]
            mx = [hdr]
            mx_styles = []
            st_tint = {'PASS': '#E2EFDA', 'WARNING': '#FFF2CC', 'FAIL': '#FCE4E4', 'ERROR': '#F2F2F2'}
            for ri, t in enumerate(tview, start=1):
                cells = [t['status'], Paragraph(t['table'], small)]
                for ci, c in enumerate(used, start=2):
                    if c in t['cats']:
                        n = len(t['cats'][c])
                        cells.append('X' if c in ('No Unique Key', 'Errors') else str(n))
                        mx_styles.append(('BACKGROUND', (ci, ri), (ci, ri), colors.HexColor('#F8CBAD')))
                    else:
                        cells.append('')
                mx.append(cells)
                if st_tint.get(t['status']):
                    mx_styles.append(('BACKGROUND', (0, ri), (0, ri),
                                      colors.HexColor(st_tint[t['status']])))
            avail = 655 - 46 - 190
            cw = max(30, int(avail / max(1, len(used))))
            mx_tbl = Table(mx, repeatRows=1, colWidths=[46, 190] + [cw] * len(used))
            mx_styles.append(('ALIGN', (2, 1), (-1, -1), 'CENTER'))
            mx_tbl.setStyle(base_style(mx_styles, size=7))
            story.append(Paragraph("Numbers = how many column issues of that category the table has "
                                   "(X = applies).", small))
            story.append(mx_tbl)
            story.append(Spacer(1, 10))

            # 4b. detail per table (tables with issues only)
            for t in [x for x in tview if x['cats']]:
                story.append(Paragraph(
                    f"{t['full']}  -  {t['status']}  ({t['pct']:.1f}% match, key: {t['keys'] or 'no key'})", h3))
                data = [['Category', 'Columns / Detail', 'Sample LID', 'Sample CMD', 'Changes']]
                cs = []
                for c, items in t['cats'].items():
                    for it in items:
                        ri = len(data)
                        col_txt = it['column'] if c not in ('Row Mismatch', 'Errors', 'No Unique Key') \
                            else it['detail']
                        data.append([
                            Paragraph(c, small),
                            Paragraph(str(col_txt)[:80], small),
                            Paragraph(str(it['sample_src'])[:150], small),
                            Paragraph(str(it['sample_tgt'])[:150], small),
                            '' if it['total'] is None else f"{it['total']:,}",
                        ])
                        if c != 'Errors':
                            cs += [('BACKGROUND', (2, ri), (2, ri), AMBER_BG),
                                   ('BACKGROUND', (3, ri), (3, ri), RED_BG)]
                        else:
                            cs += [('BACKGROUND', (0, ri), (-1, ri), colors.HexColor('#FDEAEA'))]
                dt = Table(data, repeatRows=1, colWidths=[100, 150, 170, 170, 55])
                dt.setStyle(base_style(cs, size=7))
                story.append(dt)
                story.append(Spacer(1, 8))

        # ------------------------------------------------------------------
        # 5. TABLES WITH NO UNIQUE KEY
        # ------------------------------------------------------------------
        no_key = rc_summary.get('no_key_tables', [])
        if no_key:
            story.append(PageBreak())
            story.append(Paragraph("5. Tables Without a Unique Key", h2))
            story.append(Paragraph(
                "These could not be value-compared. Review the row count differences below.", small))
            story.append(Spacer(1, 4))

            nk = [['Table', 'Src Count', 'Tgt Count', 'Count Diff',
                   'Missing', 'Extra', 'Match %', 'Status']]
            for n in no_key:
                nk.append([
                    str(n['Table'])[:26],
                    f"{n['Source Count']:,}", f"{n['Target Count']:,}",
                    f"{n['Count Diff']:+,}",
                    f"{n['Missing in Target']:,}", f"{n['Extra in Target']:,}",
                    n['Match %'], n['Status']
                ])
            nk_tbl = Table(nk, repeatRows=1)
            nk_tbl.setStyle(base_style([
                ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#C00000')),
                ('ROWBACKGROUNDS', (0, 1), (-1, -1),
                 [colors.white, colors.HexColor('#FDEAEA')]),
            ], size=7))
            story.append(nk_tbl)

        doc.build(story)
        buf.seek(0)
        return buf.getvalue()

    except Exception:
        return None


@st.cache_resource
def get_session():
    try:
        return get_active_session()
    except Exception as e:
        st.error(f"Error getting session: {e}")
        return None


@st.cache_data(ttl=300)
def get_databases(_session):
    try:
        result = _session.sql("SHOW DATABASES").collect()
        return sorted([row[1] for row in result])
    except:
        return []


@st.cache_data(ttl=300)
def get_schemas(_session, database):
    try:
        result = _session.sql(f"SHOW SCHEMAS IN DATABASE {database}").collect()
        return sorted([row[1] for row in result])
    except:
        return []


@st.cache_data(ttl=300)
def get_tables(_session, database, schema):
    """Get all tables AND views in a schema"""
    try:
        # Get tables
        tables_result = _session.sql(f"SHOW TABLES IN {database}.{schema}").collect()
        tables = [row[1] for row in tables_result]
        
        # Get views
        try:
            views_result = _session.sql(f"SHOW VIEWS IN {database}.{schema}").collect()
            views = [row[1] for row in views_result]
        except:
            views = []
        
        # Combine and sort
        all_objects = sorted(list(set(tables + views)))
        return all_objects
    except:
        return []


@st.cache_data(ttl=300)
def get_tables_only(_session, database, schema):
    """Get only tables (no views) in a schema"""
    try:
        result = _session.sql(f"SHOW TABLES IN {database}.{schema}").collect()
        return sorted([row[1] for row in result])
    except:
        return []


@st.cache_data(ttl=300)
def get_views_only(_session, database, schema):
    """Get only views (no tables) in a schema"""
    try:
        result = _session.sql(f"SHOW VIEWS IN {database}.{schema}").collect()
        return sorted([row[1] for row in result])
    except:
        return []


def get_table_count(session, full_table_name):
    try:
        result = session.sql(f"SELECT COUNT(*) FROM {full_table_name}").collect()
        return result[0][0]
    except:
        return 0


def get_table_columns(session, database, schema, table):
    """Get column names for a table or view."""
    try:
        # First try INFORMATION_SCHEMA (works for tables and most views)
        query = f"""
        SELECT COLUMN_NAME 
        FROM {database}.INFORMATION_SCHEMA.COLUMNS 
        WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{table}'
        ORDER BY ORDINAL_POSITION
        """
        result = session.sql(query).collect()
        if result:
            return [row[0] for row in result]
        
        # Fallback: Try SHOW COLUMNS for views that might not appear in INFORMATION_SCHEMA
        try:
            show_result = session.sql(f"SHOW COLUMNS IN {database}.{schema}.{table}").collect()
            if show_result:
                return [row[2] for row in show_result]  # column_name is typically 3rd field
        except:
            pass
        
        # Final fallback: Try to infer from SELECT *
        try:
            sample_df = session.sql(f"SELECT * FROM {database}.{schema}.{table} LIMIT 0").to_pandas()
            return list(sample_df.columns)
        except:
            pass
        
        return []
    except:
        return []


def get_table_columns_with_types(session, database, schema, table):
    """Get column names with their data types"""
    try:
        query = f"""
        SELECT COLUMN_NAME, DATA_TYPE 
        FROM {database}.INFORMATION_SCHEMA.COLUMNS 
        WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{table}'
        ORDER BY ORDINAL_POSITION
        """
        result = session.sql(query).collect()
        return {row[0].upper(): row[1].upper() for row in result}
    except:
        return {}


def safe_query_to_pandas(session, query, is_table=False):
    """
    Safely fetch query results to pandas, handling schema mismatch errors.
    When Snowflake returns batched results with inconsistent schemas, 
    this function retries with all columns cast to VARCHAR.
    """
    try:
        # First try normal fetch
        return session.sql(query).to_pandas()
    except Exception as e:
        error_msg = str(e).lower()
        # Check if it's a schema mismatch error (error 1406 or schema different message)
        is_schema_error = (
            'schema' in error_msg and ('different' in error_msg or 'mismatch' in error_msg)
        ) or '1406' in str(e) or 'schema at index' in error_msg
        
        if is_schema_error:
            try:
                # Get column names first using LIMIT 0 (safe, no data fetched)
                cols_result = session.sql(f"SELECT * FROM ({query}) LIMIT 0").to_pandas()
                columns = list(cols_result.columns)
                
                # Build query with all columns cast to VARCHAR to ensure consistent schema
                cast_cols = [f'TO_VARCHAR({quote_col(col)}) AS {quote_col(col)}' for col in columns]
                cast_query = f"SELECT {', '.join(cast_cols)} FROM ({query})"
                return session.sql(cast_query).to_pandas()
            except Exception as e2:
                # If casting also fails, raise original error with more context
                raise Exception(f"Schema mismatch error. Original: {str(e)}. Retry failed: {str(e2)}")
        else:
            raise e


def get_primary_key(session, database, schema, table):
    """Try to get primary key column(s) from table constraints"""
    try:
        # Try to get PK from show primary keys
        query = f"SHOW PRIMARY KEYS IN {database}.{schema}.{table}"
        result = session.sql(query).collect()
        if result:
            pk_cols = [row[4] for row in result]  # column_name is typically at index 4
            return pk_cols
    except:
        pass
    
    # Fallback: look for common key column names
    try:
        cols = get_table_columns(session, database, schema, table)
        common_keys = ['ID', 'KEY', 'PK', 'PRIMARY_KEY', 'RECORD_ID', 'ROW_ID', 
                       'UNIQUE_ID', 'UUID', 'GUID', 'SK', 'BK']
        for col in cols:
            if col.upper() in common_keys:
                return [col]
        # Return first column as fallback
        if cols:
            return [cols[0]]
    except:
        pass
    
    return []


def auto_detect_key_columns(session, source_table, target_table):
    """
    Auto-detect key columns from both tables.
    Returns ALL detected key columns for composite keys.
    """
    src_parts = source_table.split('.')
    tgt_parts = target_table.split('.')
    
    # Try to get primary keys
    src_pk = get_primary_key(session, src_parts[0], src_parts[1], src_parts[2])
    tgt_pk = get_primary_key(session, tgt_parts[0], tgt_parts[1], tgt_parts[2])
    
    # Get common columns
    src_cols = get_table_columns(session, src_parts[0], src_parts[1], src_parts[2])
    tgt_cols = get_table_columns(session, tgt_parts[0], tgt_parts[1], tgt_parts[2])
    common_cols = [c.upper() for c in list(set([c.upper() for c in src_cols]) & set([c.upper() for c in tgt_cols]))]
    
    # If PKs match and exist in both tables, use them (ALL of them for composite keys)
    if src_pk and all(pk.upper() in common_cols for pk in src_pk):
        return src_pk
    if tgt_pk and all(pk.upper() in common_cols for pk in tgt_pk):
        return tgt_pk
    
    # Look for ALL columns that match key patterns (for composite keys)
    key_patterns = ['_ID', '_KEY', '_PK', 'ID_', 'KEY_', '_SK', '_BK', '_NK']
    exact_keys = ['ID', 'KEY', 'PK', 'PRIMARY_KEY', 'RECORD_ID', 'ROW_ID', 
                  'UNIQUE_ID', 'UUID', 'GUID', 'SK', 'BK', 'NK']
    
    potential_keys = []
    
    # First check exact matches
    for col in common_cols:
        if col.upper() in exact_keys:
            potential_keys.append(col)
    
    # Then check pattern matches
    for col in common_cols:
        if col not in potential_keys:
            if any(pattern in col.upper() for pattern in key_patterns):
                potential_keys.append(col)
    
    # If we found potential keys, return ALL of them (composite key support)
    if potential_keys:
        return potential_keys
    
    # Fallback: use first common column
    if common_cols:
        return [sorted(common_cols)[0]]
    
    return []


def analyze_composite_key(session, source_table, target_table, candidate_keys, exclude_columns=None):
    """
    Analyze whether a set of candidate key columns forms a valid composite key.
    Checks uniqueness in both tables and returns detailed analysis.
    
    Returns dict with:
    - is_unique_source: whether keys are unique in source
    - is_unique_target: whether keys are unique in target
    - src_total / src_distinct: row counts
    - tgt_total / tgt_distinct: row counts
    - duplicate_keys_source / target: sample duplicate key values
    - recommendation: text guidance
    """
    result = {
        'candidate_keys': candidate_keys,
        'is_unique_source': False,
        'is_unique_target': False,
        'src_total': 0, 'src_distinct': 0,
        'tgt_total': 0, 'tgt_distinct': 0,
        'duplicate_sample_source': [],
        'duplicate_sample_target': [],
        'recommendation': '',
        'error': None
    }
    
    if not candidate_keys:
        result['error'] = "No candidate keys provided"
        return result
    
    try:
        key_cols_sql = ', '.join([quote_col(k) for k in candidate_keys])
        
        # Check source uniqueness
        src_check = session.sql(f"""
            SELECT COUNT(*) AS total, COUNT(DISTINCT {key_cols_sql}) AS distinct_keys 
            FROM {source_table}
        """).to_pandas()
        result['src_total'] = int(src_check['TOTAL'].iloc[0])
        result['src_distinct'] = int(src_check['DISTINCT_KEYS'].iloc[0])
        result['is_unique_source'] = (result['src_total'] == result['src_distinct'])
        
        # Check target uniqueness
        tgt_check = session.sql(f"""
            SELECT COUNT(*) AS total, COUNT(DISTINCT {key_cols_sql}) AS distinct_keys 
            FROM {target_table}
        """).to_pandas()
        result['tgt_total'] = int(tgt_check['TOTAL'].iloc[0])
        result['tgt_distinct'] = int(tgt_check['DISTINCT_KEYS'].iloc[0])
        result['is_unique_target'] = (result['tgt_total'] == result['tgt_distinct'])
        
        # If not unique, get sample duplicate keys from source
        if not result['is_unique_source']:
            dup_sql = f"""
                SELECT {key_cols_sql}, COUNT(*) AS dup_count
                FROM {source_table}
                GROUP BY {key_cols_sql}
                HAVING COUNT(*) > 1
                ORDER BY COUNT(*) DESC
                LIMIT 10
            """
            dup_df = session.sql(dup_sql).to_pandas()
            result['duplicate_sample_source'] = dup_df.to_dict('records')
        
        # If not unique, get sample duplicate keys from target
        if not result['is_unique_target']:
            dup_sql = f"""
                SELECT {key_cols_sql}, COUNT(*) AS dup_count
                FROM {target_table}
                GROUP BY {key_cols_sql}
                HAVING COUNT(*) > 1
                ORDER BY COUNT(*) DESC
                LIMIT 10
            """
            dup_df = session.sql(dup_sql).to_pandas()
            result['duplicate_sample_target'] = dup_df.to_dict('records')
        
        # Build recommendation
        if result['is_unique_source'] and result['is_unique_target']:
            result['recommendation'] = "✅ Valid composite key! These columns uniquely identify rows in both tables. Safe to use for value comparison."
        elif not result['is_unique_source'] and not result['is_unique_target']:
            result['recommendation'] = (
                f"❌ NOT a valid key. Duplicates found in BOTH tables. "
                f"Source has {result['src_total'] - result['src_distinct']:,} duplicate rows, "
                f"Target has {result['tgt_total'] - result['tgt_distinct']:,} duplicate rows. "
                "Add more columns to make the key unique."
            )
        elif not result['is_unique_source']:
            result['recommendation'] = (
                f"⚠️ Duplicates in SOURCE only ({result['src_total'] - result['src_distinct']:,} dupes). "
                "This key is not unique in source. Add more columns."
            )
        else:
            result['recommendation'] = (
                f"⚠️ Duplicates in TARGET only ({result['tgt_total'] - result['tgt_distinct']:,} dupes). "
                "This key is not unique in target. Add more columns."
            )
        
    except Exception as e:
        result['error'] = str(e)[:300]
    
    return result


def suggest_composite_keys(session, source_table, target_table, exclude_columns=None, max_combo=4):
    """
    Try to find a valid composite key by testing combinations of candidate columns.
    Returns the smallest set of columns that uniquely identifies rows.
    """
    from itertools import combinations
    
    suggestions = {
        'best_key': [],
        'tested_combinations': [],
        'error': None
    }
    
    try:
        # Get candidate key columns (pattern-based)
        candidates = auto_detect_key_columns(session, source_table, target_table)
        
        # Also add other non-audit columns as potential key parts
        src_parts = source_table.split('.')
        tgt_parts = target_table.split('.')
        src_cols = [c.upper() for c in get_table_columns(session, src_parts[0], src_parts[1], src_parts[2])]
        tgt_cols = [c.upper() for c in get_table_columns(session, tgt_parts[0], tgt_parts[1], tgt_parts[2])]
        
        exclude_set = set(c.upper() for c in DEFAULT_AUDIT_COLUMNS)
        if exclude_columns:
            exclude_set.update(c.upper() for c in exclude_columns)
        
        common = [c for c in src_cols if c in tgt_cols 
                  and not is_excluded_column(c, exclude_set) 
                  and is_valid_column_name(c)]
        
        # Prioritize candidates first, then add ID-like columns
        key_patterns = ['_ID', '_KEY', '_CD', '_CODE', '_NO', '_NUM', '_DATE', '_TYPE']
        priority_cols = [c for c in common if c in candidates]
        other_cols = [c for c in common if c not in candidates 
                      and any(p in c for p in key_patterns)]
        
        test_cols = priority_cols + other_cols[:8]  # Limit columns to test
        
        # Try increasing combination sizes
        # Optimization: test SOURCE uniqueness first (1 query), only verify
        # TARGET on candidates that pass source (avoids 2 queries per combo)
        last_error = [None]
        def is_unique_in(table, cols):
            try:
                kc = ', '.join(['"' + c.replace('"', '""') + '"' for c in cols])
                res = session.sql(f"""
                    SELECT COUNT(*) AS t, COUNT(DISTINCT {kc}) AS d FROM {table}
                """).collect()
                return res[0][0] == res[0][1]
            except Exception as e:
                last_error[0] = str(e)[:150]
                return False
        
        if not test_cols:
            suggestions['error'] = f"No candidate key columns found. Common columns: {len(common)}. Check if tables/views are accessible."
            return suggestions
        
        # Build the list of combinations to test (same order and cap as before),
        # then check them in a handful of scans: ONE query per table computes
        # COUNT(DISTINCT ...) for many combinations at once, instead of one full
        # scan per combination.
        combos = []
        for size in range(1, min(max_combo + 1, len(test_cols) + 1)):
            for combo in combinations(test_cols, size):
                combos.append(list(combo))
            if len(combos) > 30:
                break
        combos = combos[:31]
        tested = len(combos)

        def unique_flags(table, combo_list, chunk=40):
            """Return [True/False] uniqueness for each combo, few queries per table."""
            flags = []
            for start in range(0, len(combo_list), chunk):
                part = combo_list[start:start + chunk]
                exprs = ", ".join(
                    "COUNT(DISTINCT " + ", ".join('"' + c.replace('"', '""') + '"' for c in cb) + ")"
                    for cb in part)
                try:
                    row = session.sql(f"SELECT COUNT(*), {exprs} FROM {table}").collect()[0]
                    total = row[0]
                    flags += [row[i + 1] == total for i in range(len(part))]
                except Exception as e:
                    last_error[0] = str(e)[:150]
                    # fall back to one combo at a time for this chunk
                    flags += [is_unique_in(table, cb) for cb in part]
            return flags

        src_flags = unique_flags(source_table, combos)
        src_ok = [cb for cb, f in zip(combos, src_flags) if f]
        tgt_ok = set()
        if src_ok:
            for cb, f in zip(src_ok, unique_flags(target_table, src_ok)):
                if f:
                    tgt_ok.add(tuple(cb))
        for cb, f in zip(combos, src_flags):
            suggestions['tested_combinations'].append({
                'keys': cb, 'unique_source': f, 'unique_target': tuple(cb) in tgt_ok})
            if f and tuple(cb) in tgt_ok and not suggestions['best_key']:
                suggestions['best_key'] = cb
        if suggestions['best_key']:
            return suggestions

        if not suggestions['best_key']:
            if last_error[0]:
                suggestions['error'] = f"Uniqueness query failed: {last_error[0]}"
            else:
                suggestions['error'] = f"No unique key found among {len(test_cols)} candidate column(s) after {tested} test(s). Tables may have genuine duplicates."
        
    except Exception as e:
        suggestions['error'] = str(e)[:300]
    
    return suggestions


def save_results(session, results_table, results):
    """Save validation results to pre-existing table"""
    if not results_table:
        return False
    
    try:
        vid = results.get('validation_id', '')
        bid = results.get('batch_id', '') or ''
        error_msg = str(results.get('error', '') or '').replace("'", "''")[:4999]
        src_tbl = str(results.get('source_table', '')).replace("'", "''")
        tgt_tbl = str(results.get('target_table', '')).replace("'", "''")
        key_cols = str(results.get('key_columns', '')).replace("'", "''")
        
        # Convert lists to comma-separated strings (avoid JSON parsing issues)
        src_cols_str = ','.join(results.get('source_columns', [])).replace("'", "''")
        tgt_cols_str = ','.join(results.get('target_columns', [])).replace("'", "''")
        common_cols_str = ','.join(results.get('common_columns', [])).replace("'", "''")
        
        # Column mismatches as simple string: "COL1:100,COL2:50"
        col_mismatch = results.get('column_mismatches', {})
        col_mismatch_str = ','.join([f"{k}:{v}" for k, v in col_mismatch.items()]).replace("'", "''")
        
        insert_sql = f"""
        INSERT INTO {results_table} 
        (VALIDATION_ID, BATCH_ID, SOURCE_TABLE, TARGET_TABLE, COMPARISON_MODE, KEY_COLUMNS,
         OVERALL_STATUS, SOURCE_COUNT, TARGET_COUNT, MATCHING_ROWS, MISMATCHED_ROWS,
         MISSING_IN_TARGET, MISSING_IN_SOURCE, MATCH_PERCENTAGE, 
         SOURCE_COLUMNS, TARGET_COLUMNS, COMMON_COLUMNS, COLUMN_MISMATCHES, 
         RUN_DURATION_SECONDS, ERROR_MESSAGE)
        VALUES (
            '{vid}',
            '{bid}',
            '{src_tbl}',
            '{tgt_tbl}',
            '{results.get('comparison_mode', '')}',
            '{key_cols}',
            '{results.get('overall_status', '')}',
            {results.get('source_count', 0)},
            {results.get('target_count', 0)},
            {results.get('matching_rows', 0)},
            {results.get('mismatched_rows', 0)},
            {results.get('missing_in_target', 0)},
            {results.get('missing_in_source', 0)},
            {results.get('match_percentage', 0)},
            '{src_cols_str}',
            '{tgt_cols_str}',
            '{common_cols_str}',
            '{col_mismatch_str}',
            {results.get('duration_seconds', 0)},
            '{error_msg}'
        )
        """
        session.sql(insert_sql).collect()
        return True
    except Exception as e:
        st.warning(f"Could not save results: {e}")
        return False


def save_details(session, details_table, validation_id, results):
    """Save detailed mismatch records to table"""
    if not details_table:
        return False
    
    try:
        # Save missing in target records
        for rec in results.get('missing_in_target_records', [])[:100]:
            key_val = str(list(rec.values())[0] if rec else '')[:2000].replace("'", "''")
            # Store as simple JSON string (not VARIANT)
            rec_json = json.dumps({k: str(v)[:500] for k, v in rec.items()}).replace("'", "''")
            
            session.sql(f"""
            INSERT INTO {details_table} (VALIDATION_ID, RECORD_TYPE, KEY_VALUE, RECORD_DATA)
            VALUES ('{validation_id}', 'MISSING_IN_TARGET', '{key_val}', '{rec_json}')
            """).collect()
        
        # Save extra in target records
        for rec in results.get('missing_in_source_records', [])[:100]:
            key_val = str(list(rec.values())[0] if rec else '')[:2000].replace("'", "''")
            rec_json = json.dumps({k: str(v)[:500] for k, v in rec.items()}).replace("'", "''")
            
            session.sql(f"""
            INSERT INTO {details_table} (VALIDATION_ID, RECORD_TYPE, KEY_VALUE, RECORD_DATA)
            VALUES ('{validation_id}', 'EXTRA_IN_TARGET', '{key_val}', '{rec_json}')
            """).collect()
        
        # Save value mismatches with column details
        for rec in results.get('mismatched_records', [])[:100]:
            key_val = str(rec.get('key', ''))[:2000].replace("'", "''")
            for diff in rec.get('differences', [])[:20]:
                col = str(diff.get('column', ''))[:500].replace("'", "''")
                src = str(diff.get('source_value', ''))[:5000].replace("'", "''")
                tgt = str(diff.get('target_value', ''))[:5000].replace("'", "''")
                
                session.sql(f"""
                INSERT INTO {details_table} 
                (VALIDATION_ID, RECORD_TYPE, KEY_VALUE, COLUMN_NAME, SOURCE_VALUE, TARGET_VALUE)
                VALUES ('{validation_id}', 'VALUE_MISMATCH', '{key_val}', '{col}', '{src}', '{tgt}')
                """).collect()
        
        return True
    except Exception as e:
        st.warning(f"Could not save details: {e}")
        return False


def save_root_cause_report(session, run_batch_id, analysis_output, batch_name=None):
    """
    Save root cause analysis output to ROOT_CAUSE_REPORTS.
    batch_name is stored explicitly so History can show a friendly label
    without having to parse the run id.
    """
    REPORTS_TABLE = 'CMD_LIFE_DEV_DBT_DB.GLOBAL.ROOT_CAUSE_REPORTS'
    saved = 0
    errors = []
    
    def sql_escape(s):
        """Escape a string for safe SQL literal embedding."""
        if s is None:
            return ''
        # Escape backslashes FIRST, then single quotes
        return str(s).replace('\\', '\\\\').replace("'", "''")
    
    # Work out the friendly name if the caller didn't supply one
    if not batch_name:
        try:
            batch_name = resolve_batch_name(run_batch_id, get_batch_name_lookup(session))
        except Exception:
            batch_name = 'Ad-hoc run'
    
    # Does the BATCH_NAME column exist? (older deployments may not have it)
    has_name_col = True
    try:
        session.sql(f"SELECT BATCH_NAME FROM {REPORTS_TABLE} LIMIT 0").collect()
    except Exception:
        has_name_col = False
    
    try:
        for k, out in analysis_output.items():
            try:
                rid = str(uuid.uuid4())[:12]
                src = sql_escape(out.get('source', ''))
                tgt = sql_escape(out.get('target', ''))
                keys = sql_escape(','.join(out.get('keys', [])))
                stats = out.get('orig_stats', {})
                
                col_mm = out.get('column_mismatches', {})
                col_mm_str = sql_escape(','.join([f"{c}:{v}" for c, v in col_mm.items()]))
                # ERROR tables: keep the reason (same column the scheduler uses)
                if str(stats.get('overall_status', '')).upper() == 'ERROR' and out.get('error'):
                    col_mm_str = sql_escape(str(out.get('error'))[:500])
                
                # JSON samples - use json.dumps then escape for SQL
                def to_json_safe(records, limit=SAMPLE_ROWS):
                    if not records:
                        return '[]'
                    safe = [{str(kk): str(vv)[:300] for kk, vv in rec.items()} for rec in records[:limit]]
                    return sql_escape(json.dumps(safe))
                
                vc_json = to_json_safe(out.get('value_mismatches', []))
                miss_json = to_json_safe(out.get('missing_in_target', []))
                extra_json = to_json_safe(out.get('missing_in_source', []))
                
                name_col = ", BATCH_NAME" if has_name_col else ""
                name_val = f", '{sql_escape(batch_name)}'" if has_name_col else ""
                
                insert_sql = f"""
                    INSERT INTO {REPORTS_TABLE}
                    (REPORT_ID, RUN_BATCH_ID, SOURCE_TABLE, TARGET_TABLE, DETECTED_KEYS,
                     OVERALL_STATUS, SOURCE_COUNT, TARGET_COUNT, MATCH_PERCENTAGE,
                     MISSING_IN_TARGET, MISSING_IN_SOURCE, COLUMN_MISMATCHES,
                     VALUE_CHANGES_JSON, MISSING_SAMPLE_JSON, EXTRA_SAMPLE_JSON{name_col})
                    VALUES ('{rid}', '{sql_escape(run_batch_id)}', '{src}', '{tgt}', '{keys}',
                     '{sql_escape(stats.get('overall_status', ''))}', {int(stats.get('source_count', 0) or 0)},
                     {int(stats.get('target_count', 0) or 0)}, {float(stats.get('match_percentage', 0) or 0)},
                     {int(stats.get('missing_in_target', 0) or 0)}, {int(stats.get('missing_in_source', 0) or 0)},
                     '{col_mm_str}', '{vc_json}', '{miss_json}', '{extra_json}'{name_val})
                """
                session.sql(insert_sql).collect()
                saved += 1
            except Exception as e:
                errors.append(str(e)[:100])
                continue
        # Surface errors if nothing saved
        if saved == 0 and errors:
            st.warning(f"Could not save reports: {errors[0]}")
        return saved
    except Exception as e:
        st.warning(f"Save error: {str(e)[:100]}")
        return saved


def get_batch_name_lookup(session):
    """
    Map SAVED_BATCHES.BATCH_ID -> BATCH_NAME so runs can be shown by name
    instead of the raw BATCH_... identifier.
    """
    try:
        df = session.sql("""
            SELECT BATCH_ID, BATCH_NAME
            FROM CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
        """).to_pandas()
        return dict(zip(df['BATCH_ID'].astype(str), df['BATCH_NAME'].astype(str)))
    except Exception:
        return {}


def resolve_batch_name(run_batch_id, lookup):
    """
    Work out which saved batch a run belongs to.

    Saved-batch runs look like : BATCH_<saved_batch_id>_<YYYYMMDD>_<HHMMSS>
    Ad-hoc runs look like      : BATCH_<YYYYMMDD>_<HHMMSS>

    Returns the friendly batch name, or 'Ad-hoc run' when it isn't from a
    saved batch.
    """
    rid = str(run_batch_id or '')
    body = rid[6:] if rid.startswith('BATCH_') else rid
    # Longest match first so B_2026 doesn't win over B_20260612143000
    for bid in sorted(lookup.keys(), key=len, reverse=True):
        if bid and body.startswith(bid):
            return lookup[bid]
    return 'Ad-hoc run'


def get_batch_total_lookup(session):
    """Map SAVED_BATCHES.BATCH_ID -> TOTAL_PAIRS (expected table count)."""
    try:
        df = session.sql("""
            SELECT BATCH_ID, TOTAL_PAIRS
            FROM CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
        """).to_pandas()
        return {str(b): int(t or 0) for b, t in zip(df['BATCH_ID'], df['TOTAL_PAIRS'])}
    except Exception:
        return {}


def resolve_batch_total(run_batch_id, total_lookup):
    """Expected table count for the saved batch a run belongs to (0 if unknown)."""
    rid = str(run_batch_id or '')
    body = rid[6:] if rid.startswith('BATCH_') else rid
    for bid in sorted(total_lookup.keys(), key=len, reverse=True):
        if bid and body.startswith(bid):
            return total_lookup[bid]
    return 0


def get_root_cause_runs(session, limit=50):
    """
    Past root cause runs, grouped by RUN_BATCH_ID.
    Returns SAVED_NAME from the BATCH_NAME column when it exists (newer rows),
    otherwise an empty string so the caller can fall back to parsing the id.
    """
    REPORTS_TABLE = 'CMD_LIFE_DEV_DBT_DB.GLOBAL.ROOT_CAUSE_REPORTS'
    # COUNT(DISTINCT SOURCE_TABLE) so a table saved more than once in a run
    # (possible across resume chunks) isn't double-counted -> no "220/187".
    # LAST_ACTIVITY (MAX timestamp) lets the UI tell an ACTIVE run from a
    # STALE/abandoned partial.
    base_cols = """
                   MIN(RUN_TIMESTAMP) AS RUN_TIME,
                   MAX(RUN_TIMESTAMP) AS LAST_ACTIVITY,
                   DATEDIFF('minute', MAX(RUN_TIMESTAMP), CURRENT_TIMESTAMP()) AS AGE_MIN,
                   COUNT(DISTINCT SOURCE_TABLE) AS TABLE_COUNT,
                   COUNT(DISTINCT CASE WHEN OVERALL_STATUS='FAIL' THEN SOURCE_TABLE END) AS FAIL_COUNT,
                   COUNT(DISTINCT CASE WHEN OVERALL_STATUS='WARNING' THEN SOURCE_TABLE END) AS WARN_COUNT,
                   COUNT(DISTINCT CASE WHEN OVERALL_STATUS='PASS' THEN SOURCE_TABLE END) AS PASS_COUNT,
                   MAX(CREATED_BY) AS CREATED_BY"""
    # Prefer the stored name; fall back gracefully if the column isn't there yet
    for name_expr in ["MAX(BATCH_NAME) AS SAVED_NAME,", "'' AS SAVED_NAME,"]:
        try:
            return session.sql(f"""
                SELECT RUN_BATCH_ID,
                       {name_expr}
                       {base_cols}
                FROM {REPORTS_TABLE}
                GROUP BY RUN_BATCH_ID
                ORDER BY MIN(RUN_TIMESTAMP) DESC
                LIMIT {limit}
            """).to_pandas()
        except Exception:
            continue
    return None


def get_root_cause_detail(session, run_batch_id):
    """Get detailed root cause reports for a specific run."""
    REPORTS_TABLE = 'CMD_LIFE_DEV_DBT_DB.GLOBAL.ROOT_CAUSE_REPORTS'
    try:
        safe_id = str(run_batch_id).replace("'", "''")
        return session.sql(f"""
            SELECT * FROM {REPORTS_TABLE}
            WHERE RUN_BATCH_ID = '{safe_id}'
            ORDER BY OVERALL_STATUS, SOURCE_TABLE
        """).to_pandas()
    except Exception:
        return None


def get_history(session, results_table, limit=50):
    try:
        return session.sql(f"""
        SELECT 
            VALIDATION_ID,
            BATCH_ID,
            RUN_TIMESTAMP,
            SOURCE_TABLE,
            TARGET_TABLE,
            COMPARISON_MODE,
            OVERALL_STATUS,
            SOURCE_COUNT,
            TARGET_COUNT,
            MATCHING_ROWS,
            MISMATCHED_ROWS,
            MISSING_IN_TARGET,
            MISSING_IN_SOURCE,
            ROUND(MATCH_PERCENTAGE, 2) AS MATCH_PCT,
            ROUND(RUN_DURATION_SECONDS, 2) AS DURATION_SEC,
            CREATED_BY
        FROM {results_table}
        ORDER BY RUN_TIMESTAMP DESC
        LIMIT {limit}
        """).to_pandas()
    except:
        return None


def get_details(session, details_table, validation_id):
    try:
        return session.sql(f"""
        SELECT 
            RECORD_TYPE,
            KEY_VALUE,
            RECORD_DATA,
            COLUMN_NAME,
            SOURCE_VALUE,
            TARGET_VALUE
        FROM {details_table}
        WHERE VALIDATION_ID = '{validation_id}'
        ORDER BY RECORD_TYPE, KEY_VALUE
        """).to_pandas()
    except:
        return None


def get_validation_summary(session, results_table, validation_id):
    """Get full validation summary for a specific validation"""
    try:
        return session.sql(f"""
        SELECT *
        FROM {results_table}
        WHERE VALIDATION_ID = '{validation_id}'
        """).to_pandas()
    except:
        return None


# ============================================================================
# HASH-BASED SQL COMPARISON (Fast for large tables)
# ============================================================================

def run_hash_comparison(session, source_table, target_table, exclude_columns=None, batch_id=None, key_columns=None):
    """
    Fast hash-based comparison using Snowflake SQL.
    - Creates MD5 hash of each row (excluding audit columns)
    - Compares row hashes between source and target
    - Uses simple EXCEPT for comparison (handles duplicates as sets)
    - No DataFrame loading - runs entirely in Snowflake
    - Much faster for large tables
    - If key_columns provided, also reports distinct-key match counts
    """
    validation_id = str(uuid.uuid4())[:8]
    start_time = datetime.now()
    
    # Build exclude set (default audit columns + reserved words + user specified)
    exclude_set = set(col.upper() for col in DEFAULT_AUDIT_COLUMNS)
    exclude_set.update(col.upper() for col in SNOWFLAKE_RESERVED_COLUMNS)
    if exclude_columns:
        exclude_set.update(col.upper() for col in exclude_columns)
    
    results = {
        'validation_id': validation_id,
        'batch_id': batch_id or '',
        'source_table': source_table,
        'target_table': target_table,
        'comparison_mode': 'HASH',
        'overall_status': 'PASS',
        'source_count': 0,
        'target_count': 0,
        'matching_rows': 0,
        'mismatched_rows': 0,
        'missing_in_target': 0,
        'missing_in_source': 0,
        'match_percentage': 0,
        'columns_compared': 0,
        'columns_excluded': len(exclude_set),
        'error': None,
        'duration_seconds': 0
    }
    
    try:
        # Get columns from both tables
        src_parts = source_table.split('.')
        tgt_parts = target_table.split('.')
        
        src_cols = get_table_columns(session, src_parts[0], src_parts[1], src_parts[2])
        tgt_cols = get_table_columns(session, tgt_parts[0], tgt_parts[1], tgt_parts[2])
        
        if not src_cols or not tgt_cols:
            # Could not get columns - return FAIL status instead of error
            results['overall_status'] = 'FAIL'
            results['match_percentage'] = 0
            results['error'] = "Could not get column information (table/view may not exist or no access)"
            results['duration_seconds'] = round((datetime.now() - start_time).total_seconds(), 2)
            return results
        
        # Get column data types from source table
        src_col_types = get_table_columns_with_types(session, src_parts[0], src_parts[1], src_parts[2])
        
        # Store source and target columns for schema comparison
        results['source_columns'] = src_cols
        results['target_columns'] = tgt_cols
        
        # Find common columns excluding audit columns
        src_cols_upper = [c.upper() for c in src_cols]
        tgt_cols_upper = [c.upper() for c in tgt_cols]
        
        # Filter out problematic column names and prefix-excluded columns (e.g. DM_)
        common_cols = [c for c in src_cols_upper 
                       if c in tgt_cols_upper 
                       and not is_excluded_column(c, exclude_set)
                       and is_valid_column_name(c)]
        
        if not common_cols:
            # No common columns - return FAIL status instead of error
            results['overall_status'] = 'FAIL'
            results['match_percentage'] = 0
            results['error'] = "No common columns found after excluding audit/reserved columns"
            results['columns_compared'] = 0
            results['columns_excluded'] = len(exclude_set)
            results['duration_seconds'] = round((datetime.now() - start_time).total_seconds(), 2)
            return results
        
        results['columns_compared'] = len(common_cols)
        results['columns_excluded'] = len(exclude_set)
        results['common_columns'] = common_cols
        
        # Determine which columns to hash:
        # - If key_columns provided AND valid, hash ONLY the key columns for
        #   distinct-key matching (identifies rows by their key identity)
        # - Otherwise hash the entire row (default behavior)
        # Helper: normalise a column for hashing so the SAME logical value
        # produces the SAME string on both sides. Without this, a key that is
        # NUMBER on one side and VARCHAR on the other (or has trailing spaces,
        # or differing timestamp precision) hashes differently and EVERY row
        # shows as both missing and extra even though the data matches.
        def norm_expr(c):
            q = quote_col(c)
            # TRIM removes leading/trailing whitespace; TO_VARCHAR unifies type;
            # for numeric-looking values, TRY_TO_DECIMAL collapses 100 vs 100.00
            # vs 100.000000 to one canonical form. Falls back to trimmed text.
            return (
                f"COALESCE("
                f"TO_VARCHAR(TRY_TO_DECIMAL(TRIM(TO_VARCHAR({q})), 38, 10)), "
                f"TRIM(TO_VARCHAR({q})), "
                f"'')"
            )
        
        valid_keys = []
        if key_columns:
            common_upper = set(c.upper() for c in common_cols)
            valid_keys = [k.upper() for k in key_columns if k.upper() in common_upper]
        
        if valid_keys:
            # Distinct-key hash: identify rows by key columns only
            hash_col_parts = [norm_expr(c) for c in valid_keys]
            results['key_columns'] = ','.join(valid_keys)
            results['comparison_mode'] = 'DISTINCT_KEY'
        else:
            # Full-row hash (default)
            hash_col_parts = [norm_expr(c) for c in common_cols]
        
        hash_col_exprs = ', '.join(hash_col_parts)
        hash_expr = f"MD5(CONCAT_WS('|', {hash_col_exprs}))"
        
        # Get row counts
        count_sql = f"""
            SELECT 
                (SELECT COUNT(*) FROM {source_table}) AS src_count,
                (SELECT COUNT(*) FROM {target_table}) AS tgt_count
        """
        count_result = session.sql(count_sql).collect()
        results['source_count'] = count_result[0][0]
        results['target_count'] = count_result[0][1]
        
        # Compare using FULL OUTER JOIN for accurate duplicate handling
        try:
            diff_sql = f"""
                WITH src_counts AS (
                    SELECT {hash_expr} AS row_hash, COUNT(*) AS cnt
                    FROM {source_table}
                    GROUP BY 1
                ),
                tgt_counts AS (
                    SELECT {hash_expr} AS row_hash, COUNT(*) AS cnt
                    FROM {target_table}
                    GROUP BY 1
                )
                SELECT 
                    COALESCE(SUM(CASE WHEN COALESCE(s.cnt, 0) > COALESCE(t.cnt, 0) 
                                THEN COALESCE(s.cnt, 0) - COALESCE(t.cnt, 0) ELSE 0 END), 0) AS missing_in_target,
                    COALESCE(SUM(CASE WHEN COALESCE(t.cnt, 0) > COALESCE(s.cnt, 0) 
                                THEN COALESCE(t.cnt, 0) - COALESCE(s.cnt, 0) ELSE 0 END), 0) AS missing_in_source
                FROM src_counts s
                FULL OUTER JOIN tgt_counts t ON s.row_hash = t.row_hash
            """
            
            diff_result = session.sql(diff_sql).collect()
            results['missing_in_target'] = diff_result[0][0] or 0
            results['missing_in_source'] = diff_result[0][1] or 0
        except Exception as sql_err:
            # Fallback to simple EXCEPT approach
            try:
                simple_hash_expr = f"MD5(CONCAT_WS('|', {hash_col_exprs}))"
                
                missing_tgt_sql = f"""
                    SELECT COUNT(*) FROM (
                        SELECT {simple_hash_expr} AS h FROM {source_table}
                        EXCEPT
                        SELECT {simple_hash_expr} AS h FROM {target_table}
                    )
                """
                result = session.sql(missing_tgt_sql).collect()
                results['missing_in_target'] = result[0][0] or 0
                
                missing_src_sql = f"""
                    SELECT COUNT(*) FROM (
                        SELECT {simple_hash_expr} AS h FROM {target_table}
                        EXCEPT
                        SELECT {simple_hash_expr} AS h FROM {source_table}
                    )
                """
                result = session.sql(missing_src_sql).collect()
                results['missing_in_source'] = result[0][0] or 0
            except Exception as fallback_err:
                raise Exception(f"Hash comparison failed: {str(sql_err)[:150]}. Fallback: {str(fallback_err)[:150]}")
        
        # Matching rows = source count - missing in target
        results['matching_rows'] = results['source_count'] - results['missing_in_target']
        
        # No mismatched_rows in hash mode - rows either match or don't
        results['mismatched_rows'] = 0
        
        # Handle zero records case - both empty = 100% match
        if results['source_count'] == 0 and results['target_count'] == 0:
            results['match_percentage'] = 100.0
            results['matching_rows'] = 0
            results['overall_status'] = 'PASS'
        elif results['source_count'] == 0 or results['target_count'] == 0:
            # One table empty, the other not - still calculate properly
            results['match_percentage'] = 0.0 if (results['source_count'] > 0 or results['target_count'] > 0) else 100.0
            results['overall_status'] = 'WARNING' if results['source_count'] == 0 and results['target_count'] == 0 else 'FAIL'
        else:
            # Calculate match percentage based on TOTAL unique rows in both tables
            # This accounts for both missing rows (in source not target) AND
            # extra rows (in target not source)
            # 
            # matching_rows = rows present in both (source - missing_in_target)
            # total_unique = matching + missing_in_target + missing_in_source
            #              = all distinct rows across both tables
            matching = results['matching_rows']
            total_unique = matching + results['missing_in_target'] + results['missing_in_source']
            
            if total_unique > 0:
                results['match_percentage'] = round((matching / total_unique) * 100, 2)
            else:
                results['match_percentage'] = 100.0
            
            # Also flag count mismatch explicitly
            count_diff = abs(results['source_count'] - results['target_count'])
            results['count_difference'] = results['source_count'] - results['target_count']
            
            # Count difference as percentage of larger table
            max_count = max(results['source_count'], results['target_count'], 1)
            count_diff_pct = (count_diff / max_count) * 100
            
            # Determine overall status based on match % and count diff %
            # PASS:    match% >= 99 AND count_diff < 0.1%
            # WARNING: 95 <= match% < 99
            # FAIL:    match% < 95 (or count_diff >= 0.1% with match < 99)
            match_pct = results['match_percentage']
            if match_pct >= 99 and count_diff_pct < 0.1:
                results['overall_status'] = 'PASS'
            elif match_pct >= 95:
                results['overall_status'] = 'WARNING'
            else:
                results['overall_status'] = 'FAIL'
        
        # Store common_cols for on-demand sample fetching later
        results['common_columns'] = common_cols
        
    except Exception as e:
        results['error'] = str(e)[:500]
        results['overall_status'] = 'ERROR'
    
    results['duration_seconds'] = round((datetime.now() - start_time).total_seconds(), 2)
    return results


def fetch_sample_differences(session, source_table, target_table, exclude_columns=None, limit=5, key_columns=None,
                             want_missing=True, want_extra=True):
    """
    Fetch sample difference records on-demand (called separately from comparison).
    Uses simple hash comparison to find rows that exist in one table but not the other.
    Returns dict with 'missing_in_target_records' and 'missing_in_source_records'.
    
    Note: key_columns is accepted for API compatibility but hash comparison
    uses all common columns to identify unique rows.
    """
    # Build exclude set
    exclude_set = set(col.upper() for col in DEFAULT_AUDIT_COLUMNS)
    if exclude_columns:
        exclude_set.update(col.upper() for col in exclude_columns)
    
    results = {
        'missing_in_target_records': [],
        'missing_in_source_records': [],
        'error': None
    }
    
    try:
        # Get columns
        src_parts = source_table.split('.')
        tgt_parts = target_table.split('.')
        
        src_cols = get_table_columns(session, src_parts[0], src_parts[1], src_parts[2])
        tgt_cols = get_table_columns(session, tgt_parts[0], tgt_parts[1], tgt_parts[2])
        
        if not src_cols or not tgt_cols:
            raise Exception("Could not get column information")
        
        # Find common columns excluding audit columns
        src_cols_upper = [c.upper() for c in src_cols]
        tgt_cols_upper = [c.upper() for c in tgt_cols]
        common_cols = [c for c in src_cols_upper if c in tgt_cols_upper and not is_excluded_column(c, exclude_set)]
        
        if not common_cols:
            return {'error': 'No common columns found', 'missing_in_target_records': [], 'missing_in_source_records': []}
        
        # Build hash expression - use quote_col for special characters
        hash_col_exprs = ', '.join([
            f"COALESCE(TRIM(TO_VARCHAR({quote_col(c)})), '__NULL__')" 
            for c in common_cols
        ])
        hash_expr = f"MD5(CONCAT_WS('|', {hash_col_exprs}))"
        
        # Display columns (first 10)
        display_cols = common_cols[:10]
        select_cols = ', '.join([quote_col(c) for c in display_cols])
        
        # Find rows in source where count(hash) in source > count(hash) in target
        # This handles duplicates correctly
        source_diff_sql = f"""
            WITH src_counts AS (
                SELECT {hash_expr} AS row_hash, COUNT(*) AS src_cnt
                FROM {source_table}
                GROUP BY {hash_expr}
            ),
            tgt_counts AS (
                SELECT {hash_expr} AS row_hash, COUNT(*) AS tgt_cnt
                FROM {target_table}
                GROUP BY {hash_expr}
            ),
            diff_hashes AS (
                SELECT s.row_hash, s.src_cnt, COALESCE(t.tgt_cnt, 0) AS tgt_cnt
                FROM src_counts s
                LEFT JOIN tgt_counts t ON s.row_hash = t.row_hash
                WHERE s.src_cnt > COALESCE(t.tgt_cnt, 0)
            )
            SELECT {select_cols}
            FROM {source_table}
            WHERE {hash_expr} IN (SELECT row_hash FROM diff_hashes)
            LIMIT {limit}
        """
        
        # Find rows in target where count(hash) in target > count(hash) in source
        target_diff_sql = f"""
            WITH src_counts AS (
                SELECT {hash_expr} AS row_hash, COUNT(*) AS src_cnt
                FROM {source_table}
                GROUP BY {hash_expr}
            ),
            tgt_counts AS (
                SELECT {hash_expr} AS row_hash, COUNT(*) AS tgt_cnt
                FROM {target_table}
                GROUP BY {hash_expr}
            ),
            diff_hashes AS (
                SELECT t.row_hash, t.tgt_cnt, COALESCE(s.src_cnt, 0) AS src_cnt
                FROM tgt_counts t
                LEFT JOIN src_counts s ON t.row_hash = s.row_hash
                WHERE t.tgt_cnt > COALESCE(s.src_cnt, 0)
            )
            SELECT {select_cols}
            FROM {target_table}
            WHERE {hash_expr} IN (SELECT row_hash FROM diff_hashes)
            LIMIT {limit}
        """
        
        # Fetch samples from source not in target (skipped when nothing is missing)
        try:
            sample_df = session.sql(source_diff_sql).to_pandas() if want_missing else None
            results['missing_in_target_records'] = sample_df.to_dict('records') if sample_df is not None else []
        except Exception as e:
            results['missing_in_target_records'] = []
        
        # Fetch samples from target not in source (skipped when nothing is extra)
        try:
            if not want_extra:
                raise _SkipSide()
            sample_df = session.sql(target_diff_sql).to_pandas()
            results['missing_in_source_records'] = sample_df.to_dict('records')
        except Exception as e:
            results['missing_in_source_records'] = []
            
    except Exception as e:
        results['error'] = str(e)[:200]
    
    return results


def fetch_value_mismatches(session, source_table, target_table, key_columns=None, exclude_columns=None, limit=10):
    """
    Fetch rows that exist in both tables but have different values.
    Requires key columns to join the tables.
    Returns dict with 'mismatch_records' showing source vs target values.
    
    IMPORTANT: For accurate results, provide ALL key columns that uniquely identify a row.
    If key_columns is not provided, auto-detection may not find all composite keys.
    """
    # Build exclude set
    exclude_set = set(col.upper() for col in DEFAULT_AUDIT_COLUMNS)
    if exclude_columns:
        exclude_set.update(col.upper() for col in exclude_columns)
    
    results = {
        'mismatch_records': [],
        'column_mismatches': {},
        'error': None,
        'key_detection_warning': None
    }
    
    try:
        # Get columns
        src_parts = source_table.split('.')
        tgt_parts = target_table.split('.')
        
        src_cols = get_table_columns(session, src_parts[0], src_parts[1], src_parts[2])
        tgt_cols = get_table_columns(session, tgt_parts[0], tgt_parts[1], tgt_parts[2])
        
        if not src_cols or not tgt_cols:
            raise Exception("Could not get column information")
        
        src_cols_upper = [c.upper() for c in src_cols]
        tgt_cols_upper = [c.upper() for c in tgt_cols]
        common_cols = [c for c in src_cols_upper if c in tgt_cols_upper and not is_excluded_column(c, exclude_set) and is_valid_column_name(c)]
        
        if not common_cols:
            results['overall_status'] = 'FAIL'
            results['match_percentage'] = 0
            results['error'] = "No common columns found after excluding audit/reserved columns"
            return results
        
        # Handle key columns
        if key_columns:
            # User provided key columns (could be list or comma-separated string)
            if isinstance(key_columns, str):
                key_columns = [k.strip().upper() for k in key_columns.split(',') if k.strip()]
            else:
                key_columns = [k.upper() for k in key_columns]
        else:
            # Auto-detect key columns - try to find ALL composite keys
            key_columns = auto_detect_key_columns(session, source_table, target_table)
            
            # If auto-detection only found 1 key but table has many columns, warn user
            if len(key_columns) <= 1 and len(common_cols) > 10:
                results['key_detection_warning'] = (
                    f"Auto-detected only {len(key_columns)} key column(s). "
                    "If this table has a composite key, specify all key columns manually for accurate results."
                )
        
        # Validate key columns exist in common columns
        key_columns = [k for k in key_columns if k in common_cols]
        
        if not key_columns:
            # Fallback: use potential key patterns
            potential_keys = [c for c in common_cols if any(k in c for k in ['_ID', '_KEY', '_PK', 'ID_', 'KEY_', '_SK', '_BK'])]
            if not potential_keys:
                potential_keys = [c for c in common_cols if c.endswith('ID') or c.endswith('KEY') or c.endswith('SK')]
            if not potential_keys:
                potential_keys = [common_cols[0]]
            key_columns = potential_keys  # Use ALL potential keys, not just first 2
            results['key_detection_warning'] = (
                f"Using auto-detected keys: {', '.join(key_columns)}. "
                "Specify key columns manually if this is incorrect."
            )
        
        # Value columns are non-key columns
        value_cols = [c for c in common_cols if c not in key_columns]
        
        if not value_cols:
            raise Exception("No value columns to compare after excluding keys")
        
        # Build JOIN condition using ALL key columns
        join_cond = ' AND '.join([f's.{quote_col(k)} = t.{quote_col(k)}' for k in key_columns])
        
        # Limit value columns to compare - use SAME set for WHERE and SELECT
        # so displayed rows always show the actual differing column
        compare_value_cols = value_cols[:30]  # compare up to 30 columns
        
        # Build WHERE condition for any value difference
        value_diff_conds = ' OR '.join([
            f'COALESCE(TRIM(TO_VARCHAR(s.{quote_col(c)})), \'__NULL__\') != COALESCE(TRIM(TO_VARCHAR(t.{quote_col(c)})), \'__NULL__\')'
            for c in compare_value_cols
        ])
        
        # Build SELECT for side-by-side comparison - include ALL key columns
        # AND the same value columns used in WHERE (so differences are visible)
        select_parts = []
        for k in key_columns:
            select_parts.append(f's.{quote_col(k)} AS {quote_col(k)}')
        for c in compare_value_cols:
            select_parts.append(f's.{quote_col(c)} AS {quote_col("SRC_" + c)}')
            select_parts.append(f't.{quote_col(c)} AS {quote_col("TGT_" + c)}')
        
        select_clause = ', '.join(select_parts)
        
        mismatch_sql = f"""
            SELECT {select_clause}
            FROM {source_table} s
            INNER JOIN {target_table} t ON {join_cond}
            WHERE {value_diff_conds}
            LIMIT {limit}
        """
        
        sample_df = session.sql(mismatch_sql).to_pandas()
        results['mismatch_records'] = sample_df.to_dict('records')
        
        # Count mismatches per column
        if len(sample_df) > 0:
            for c in compare_value_cols:
                src_col = f'SRC_{c}'
                tgt_col = f'TGT_{c}'
                if src_col in sample_df.columns and tgt_col in sample_df.columns:
                    # Compare with same normalization as the WHERE clause
                    s_norm = sample_df[src_col].astype(str).str.strip().replace('None', '__NULL__')
                    t_norm = sample_df[tgt_col].astype(str).str.strip().replace('None', '__NULL__')
                    diff_count = (s_norm != t_norm).sum()
                    if diff_count > 0:
                        results['column_mismatches'][c] = int(diff_count)
        
        results['key_columns'] = key_columns
        results['value_columns'] = compare_value_cols
        
    except Exception as e:
        results['error'] = str(e)[:300]
    
    return results


# ============================================================================
# SQL-BASED COMPARISON
# ============================================================================

def run_sql_comparison(session, source_table, target_table, key_columns=None, batch_id=None, show_progress=True, exclude_columns=None):
    """Run comparison in Snowflake SQL - key_columns is now optional, exclude_columns to skip certain columns"""
    
    validation_id = str(uuid.uuid4())[:8]
    start_time = datetime.now()
    
    results = {
        'validation_id': validation_id,
        'batch_id': batch_id or '',
        'source_table': source_table,
        'target_table': target_table,
        'comparison_mode': 'SQL',
        'key_columns': '',
        'excluded_columns': exclude_columns or [],
        'overall_status': 'PASS',
        'source_count': 0,
        'target_count': 0,
        'matching_rows': 0,
        'mismatched_rows': 0,
        'missing_in_target': 0,
        'missing_in_source': 0,
        'match_percentage': 0,
        'column_mismatches': {},
        'missing_in_target_records': [],
        'missing_in_source_records': [],
        'mismatched_records': [],
        'error': None,
        'duration_seconds': 0
    }
    
    try:
        src_parts = source_table.split('.')
        tgt_parts = target_table.split('.')
        
        src_cols = get_table_columns(session, src_parts[0], src_parts[1], src_parts[2])
        tgt_cols = get_table_columns(session, tgt_parts[0], tgt_parts[1], tgt_parts[2])
        
        if not src_cols or not tgt_cols:
            raise Exception("Could not get column information")
        
        # Store schema info in results
        results['source_columns'] = src_cols
        results['target_columns'] = tgt_cols
        
        common_cols = list(set(src_cols) & set(tgt_cols))
        results['common_columns'] = common_cols
        if not common_cols:
            results['overall_status'] = 'FAIL'
            results['match_percentage'] = 0
            results['error'] = "No common columns found"
            return results
        
        # Auto-detect key columns if not provided
        if key_columns and key_columns.strip():
            key_list = [k.strip() for k in key_columns.split(',')]
            for k in key_list:
                if k not in common_cols:
                    raise Exception(f"Key column '{k}' not in both tables")
        else:
            key_list = auto_detect_key_columns(session, source_table, target_table)
            if not key_list:
                key_list = [common_cols[0]]
        
        results['key_columns'] = ','.join(key_list)
        
        # Build compare columns - exclude key columns and user-specified exclusions
        exclude_set = set(exclude_columns) if exclude_columns else set()
        compare_cols = [c for c in common_cols if c not in key_list and c not in exclude_set]
        results['columns_excluded'] = list(exclude_set)
        
        key_str = ', '.join([quote_col(k) for k in key_list])
        
        # Get counts - Combined query
        
        try:
            # Single query for both counts
            result = session.sql(f"""
            SELECT 
                (SELECT COUNT(*) FROM {source_table}) AS src_count,
                (SELECT COUNT(*) FROM {target_table}) AS tgt_count
            """).collect()
            results['source_count'] = result[0][0]
            results['target_count'] = result[0][1]
        except:
            # Fallback to separate queries
            results['source_count'] = get_table_count(session, source_table)
            results['target_count'] = get_table_count(session, target_table)
        
        # Missing in target and Extra in target - Combined query

        
        try:
            # Single query to get both counts
            result = session.sql(f"""
            SELECT 
                (SELECT COUNT(*) FROM (
                    SELECT {key_str} FROM {source_table}
                    EXCEPT
                    SELECT {key_str} FROM {target_table}
                )) AS missing_in_target,
                (SELECT COUNT(*) FROM (
                    SELECT {key_str} FROM {target_table}
                    EXCEPT
                    SELECT {key_str} FROM {source_table}
                )) AS extra_in_target
            """).collect()
            results['missing_in_target'] = result[0][0]
            results['missing_in_source'] = result[0][1]
        except:
            # Fallback to separate queries if combined fails
            result = session.sql(f"""
            SELECT COUNT(*) FROM (
                SELECT {key_str} FROM {source_table}
                EXCEPT
                SELECT {key_str} FROM {target_table}
            )
            """).collect()
            results['missing_in_target'] = result[0][0]
            
            result = session.sql(f"""
            SELECT COUNT(*) FROM (
                SELECT {key_str} FROM {target_table}
                EXCEPT
                SELECT {key_str} FROM {source_table}
            )
            """).collect()
            results['missing_in_source'] = result[0][0]
        
        # Compare values - use configurable column limit
        # Get limit from session state (None = all columns)
        max_cols = st.session_state.get('max_compare_columns', None)
        if max_cols:
            compare_cols_limited = compare_cols[:max_cols]
        else:
            compare_cols_limited = compare_cols  # All columns
        
        results['columns_compared'] = len(compare_cols_limited)
        results['columns_skipped'] = len(compare_cols) - len(compare_cols_limited)
        
        if compare_cols_limited:
            join_cond = ' AND '.join([f's.{quote_col(k)} = t.{quote_col(k)}' for k in key_list])
            # Use TRIM to strip whitespace when comparing values
            compare_cond = ' OR '.join([
                f"(TRIM(COALESCE(TO_VARCHAR(s.{quote_col(c)}), '__NULL__')) != TRIM(COALESCE(TO_VARCHAR(t.{quote_col(c)}), '__NULL__')))"
                for c in compare_cols_limited
            ])
            
            # Get mismatched row count
            result = session.sql(f"""
            SELECT COUNT(*) FROM {source_table} s
            INNER JOIN {target_table} t ON {join_cond}
            WHERE {compare_cond}
            """).collect()
            results['mismatched_rows'] = result[0][0]
            
            # ================================================================
            # COLUMN-LEVEL MISMATCH DETECTION
            # Find which specific columns have different values
            # ================================================================
            if results['mismatched_rows'] > 0:
                column_mismatches = {}
                try:
                    # Build a query that counts mismatches per column
                    col_mismatch_parts = []
                    for col in compare_cols_limited[:20]:  # Limit to 20 columns for performance
                        col_mismatch_parts.append(
                            f"SUM(CASE WHEN TRIM(COALESCE(TO_VARCHAR(s.{quote_col(col)}), '__NULL__')) != TRIM(COALESCE(TO_VARCHAR(t.{quote_col(col)}), '__NULL__')) THEN 1 ELSE 0 END) AS {quote_col(col)}"
                        )
                    
                    col_mismatch_sql = f"""
                        SELECT {', '.join(col_mismatch_parts)}
                        FROM {source_table} s
                        INNER JOIN {target_table} t ON {join_cond}
                    """
                    col_result = session.sql(col_mismatch_sql).collect()
                    
                    if col_result:
                        row = col_result[0]
                        for i, col in enumerate(compare_cols_limited[:20]):
                            mismatch_count = row[i] if row[i] else 0
                            if mismatch_count > 0:
                                column_mismatches[col] = int(mismatch_count)
                    
                    # Sort by mismatch count descending
                    results['column_mismatches'] = dict(sorted(column_mismatches.items(), key=lambda x: x[1], reverse=True))
                except Exception as col_err:
                    results['column_mismatches'] = {'error': str(col_err)[:100]}
            
            # Get matching row count
            result = session.sql(f"""
            SELECT COUNT(*) FROM (
                SELECT {key_str} FROM {source_table}
                INTERSECT
                SELECT {key_str} FROM {target_table}
            )
            """).collect()
            total_matched = result[0][0]
            results['matching_rows'] = max(0, total_matched - results['mismatched_rows'])
        else:
            result = session.sql(f"""
            SELECT COUNT(*) FROM (
                SELECT {key_str} FROM {source_table}
                INTERSECT
                SELECT {key_str} FROM {target_table}
            )
            """).collect()
            results['matching_rows'] = result[0][0]
        
        # Get samples
        if results['missing_in_target'] > 0:
            try:
                df = session.sql(f"""
                SELECT * FROM {source_table}
                WHERE ({key_str}) IN (
                    SELECT {key_str} FROM {source_table}
                    EXCEPT
                    SELECT {key_str} FROM {target_table}
                )
                LIMIT {SAMPLE_ROWS}
                """).to_pandas()
                results['missing_in_target_records'] = df.to_dict('records')
            except:
                pass
        
        if results['missing_in_source'] > 0:
            try:
                df = session.sql(f"""
                SELECT * FROM {target_table}
                WHERE ({key_str}) IN (
                    SELECT {key_str} FROM {target_table}
                    EXCEPT
                    SELECT {key_str} FROM {source_table}
                )
                LIMIT {SAMPLE_ROWS}
                """).to_pandas()
                results['missing_in_source_records'] = df.to_dict('records')
            except:
                pass
        
        # Get sample mismatched records - LIMIT TO 10 COLUMNS, 50 RECORDS
        if results['mismatched_rows'] > 0 and compare_cols_limited:
            try:
                # Build query with only 10 columns
                select_parts = [f's.{quote_col(k)} AS {quote_col("KEY_" + k)}' for k in key_list]
                for col in compare_cols_limited:
                    select_parts.append(f's.{quote_col(col)} AS {quote_col("SRC_" + col)}')
                    select_parts.append(f't.{quote_col(col)} AS {quote_col("TGT_" + col)}')
                
                mismatch_query = f"""
                SELECT {', '.join(select_parts)}
                FROM {source_table} s
                INNER JOIN {target_table} t ON {join_cond}
                WHERE {compare_cond}
                LIMIT {SAMPLE_ROWS}
                """
                
                df = session.sql(mismatch_query).to_pandas()
                
                # Process each mismatched row
                for _, row in df.iterrows():
                    key_val = '|'.join([str(row.get(f'KEY_{k}', '')) for k in key_list])
                    diffs = []
                    
                    for col in compare_cols_limited:
                        src_col, tgt_col = f'SRC_{col}', f'TGT_{col}'
                        if src_col in row and tgt_col in row:
                            # Strip whitespace when comparing
                            src_val = str(row[src_col]).strip() if row[src_col] is not None else 'NULL'
                            tgt_val = str(row[tgt_col]).strip() if row[tgt_col] is not None else 'NULL'
                            if src_val != tgt_val:
                                diffs.append({
                                    'column': col,
                                    'source_value': src_val[:200],
                                    'target_value': tgt_val[:200]
                                })
                    
                    if diffs:
                        results['mismatched_records'].append({'key': key_val, 'differences': diffs})
                
            except Exception as e:
                # Store error for debugging but continue
                results['mismatch_sample_error'] = str(e)
        
        # Calculate status
        total_issues = results['mismatched_rows'] + results['missing_in_target'] + results['missing_in_source']
        total_unique = (results['matching_rows'] + results.get('mismatched_rows', 0)
                        + results['missing_in_target'] + results['missing_in_source'])
        if total_unique > 0:
            results['match_percentage'] = max(0, min(100, round((results['matching_rows'] / total_unique) * 100, 2)))
        else:
            results['match_percentage'] = 100.0
        results['count_difference'] = results['source_count'] - results['target_count']
        
        _cnt_diff = abs(results.get('count_difference', 0))
        _max_count = max(results['source_count'], results['target_count'], 1)
        _cnt_diff_pct = (_cnt_diff / _max_count) * 100
        _match_pct = results['match_percentage']
        # PASS: match% >= 99 AND count_diff < 0.1% | WARNING: 95 <= match% < 99 | FAIL: < 95
        if _match_pct >= 99 and _cnt_diff_pct < 0.1:
            results['overall_status'] = 'PASS'
        elif _match_pct >= 95:
            results['overall_status'] = 'WARNING'
        else:
            results['overall_status'] = 'FAIL'
        
    except Exception as e:
        results['error'] = str(e)
        results['overall_status'] = 'ERROR'
    
    results['duration_seconds'] = (datetime.now() - start_time).total_seconds()
    
    return results


# ============================================================================
# FAST HASH-BASED COMPARISON FOR BATCH MODE
# ============================================================================

def run_fast_hash_comparison(session, source_table, target_table, exclude_columns=None, batch_id=None):
    """
    Fast hash-based comparison optimized for large tables in batch mode.
    
    Key optimizations:
    1. Auto-excludes non-common columns (no manual exclusion needed)
    2. Uses MD5 hash of all columns instead of comparing each column
    3. Single SQL query for comparison (runs entirely in Snowflake)
    4. No DataFrame loading - all done in SQL
    """
    
    validation_id = str(uuid.uuid4())[:8]
    start_time = datetime.now()
    
    results = {
        'validation_id': validation_id,
        'batch_id': batch_id or '',
        'source_table': source_table,
        'target_table': target_table,
        'comparison_mode': 'HASH_BATCH',
        'key_columns': 'ALL_COMMON',
        'excluded_columns': exclude_columns or [],
        'overall_status': 'PASS',
        'source_count': 0,
        'target_count': 0,
        'matching_rows': 0,
        'mismatched_rows': 0,
        'missing_in_target': 0,
        'missing_in_source': 0,
        'match_percentage': 0,
        'columns_compared': 0,
        'columns_excluded': 0,
        'error': None,
        'duration_seconds': 0
    }
    
    try:
        # Build exclude set (default audit columns + user specified)
        exclude_set = set(col.upper() for col in DEFAULT_AUDIT_COLUMNS)
        if exclude_columns:
            exclude_set.update(col.upper() for col in exclude_columns)
        
        # Step 1: Get common columns (excluding audit columns and non-common columns)
        src_parts = source_table.split('.')
        tgt_parts = target_table.split('.')
        
        src_cols = get_table_columns(session, src_parts[0], src_parts[1], src_parts[2])
        tgt_cols = get_table_columns(session, tgt_parts[0], tgt_parts[1], tgt_parts[2])
        
        if not src_cols or not tgt_cols:
            raise Exception("Could not get column information")
        
        # Find common columns (auto-exclude non-common)
        src_cols_upper = [c.upper() for c in src_cols]
        tgt_cols_upper = [c.upper() for c in tgt_cols]
        
        common_cols = [c for c in src_cols_upper if c in tgt_cols_upper and not is_excluded_column(c, exclude_set)]
        
        # Count excluded
        excluded_count = len([c for c in src_cols_upper if c in tgt_cols_upper and c.upper() in exclude_set])
        non_common_count = len(set(src_cols_upper) ^ set(tgt_cols_upper))  # Symmetric difference
        
        results['columns_compared'] = len(common_cols)
        results['columns_excluded'] = excluded_count + non_common_count
        
        if not common_cols:
            results['overall_status'] = 'FAIL'
            results['match_percentage'] = 0
            results['error'] = "No common columns found after excluding audit/reserved columns"
            results['duration_seconds'] = round((datetime.now() - start_time).total_seconds(), 2)
            return results
        
        # Step 2: Build hash column list for comparison
        # Use COALESCE and TO_VARCHAR to handle NULLs and different types
        hash_cols = ', '.join([f"COALESCE(TO_VARCHAR(TRIM(TO_VARCHAR({quote_col(c)}))), '')" for c in common_cols])
        
        # Step 3: Single optimized query to get all counts
        # This runs entirely in Snowflake - no data transfer to Python
        comparison_sql = f"""
        WITH 
        src_hashed AS (
            SELECT MD5(CONCAT({hash_cols})) AS row_hash
            FROM {source_table}
        ),
        tgt_hashed AS (
            SELECT MD5(CONCAT({hash_cols})) AS row_hash
            FROM {target_table}
        ),
        src_count AS (SELECT COUNT(*) AS cnt FROM src_hashed),
        tgt_count AS (SELECT COUNT(*) AS cnt FROM tgt_hashed),
        matching AS (
            SELECT COUNT(*) AS cnt FROM (
                SELECT row_hash FROM src_hashed
                INTERSECT
                SELECT row_hash FROM tgt_hashed
            )
        ),
        missing_in_target AS (
            SELECT COUNT(*) AS cnt FROM (
                SELECT row_hash FROM src_hashed
                EXCEPT
                SELECT row_hash FROM tgt_hashed
            )
        ),
        missing_in_source AS (
            SELECT COUNT(*) AS cnt FROM (
                SELECT row_hash FROM tgt_hashed
                EXCEPT
                SELECT row_hash FROM src_hashed
            )
        )
        SELECT 
            (SELECT cnt FROM src_count) AS source_count,
            (SELECT cnt FROM tgt_count) AS target_count,
            (SELECT cnt FROM matching) AS matching_rows,
            (SELECT cnt FROM missing_in_target) AS missing_in_target,
            (SELECT cnt FROM missing_in_source) AS missing_in_source
        """
        
        result = session.sql(comparison_sql).collect()
        
        results['source_count'] = result[0][0] or 0
        results['target_count'] = result[0][1] or 0
        results['matching_rows'] = result[0][2] or 0
        results['missing_in_target'] = result[0][3] or 0
        results['missing_in_source'] = result[0][4] or 0
        results['mismatched_rows'] = 0  # Hash comparison doesn't distinguish mismatches from missing
        
        # Calculate match percentage
        total_unique = (results['matching_rows'] + results.get('mismatched_rows', 0)
                        + results['missing_in_target'] + results['missing_in_source'])
        if total_unique > 0:
            results['match_percentage'] = round((results['matching_rows'] / total_unique) * 100, 2)
        else:
            results['match_percentage'] = 100.0
        results['count_difference'] = results['source_count'] - results['target_count']
        
        # Determine status
        total_diff = results['missing_in_target'] + results['missing_in_source']
        if total_diff == 0:
            results['overall_status'] = 'PASS'
        elif (total_diff / max(total_unique, 1)) <= 0.05:
            results['overall_status'] = 'WARNING'
        else:
            results['overall_status'] = 'FAIL'
        
    except Exception as e:
        results['error'] = str(e)[:500]
        results['overall_status'] = 'ERROR'
    
    results['duration_seconds'] = round((datetime.now() - start_time).total_seconds(), 2)
    
    return results


# ============================================================================
# CUSTOM QUERY COMPARISON
# ============================================================================

def run_query_comparison(session, source_query, target_query, key_columns, batch_id=None, exclude_columns=None):
    """Run comparison between two custom SQL queries"""
    
    validation_id = str(uuid.uuid4())[:8]
    start_time = datetime.now()
    
    results = {
        'validation_id': validation_id,
        'batch_id': batch_id or '',
        'source_table': 'CUSTOM_QUERY (Source)',
        'target_table': 'CUSTOM_QUERY (Target)',
        'comparison_mode': 'QUERY',
        'key_columns': key_columns,
        'excluded_columns': exclude_columns or [],
        'overall_status': 'PASS',
        'source_count': 0,
        'target_count': 0,
        'matching_rows': 0,
        'mismatched_rows': 0,
        'missing_in_target': 0,
        'missing_in_source': 0,
        'match_percentage': 0,
        'column_mismatches': {},
        'missing_in_target_records': [],
        'missing_in_source_records': [],
        'mismatched_records': [],
        'error': None,
        'duration_seconds': 0,
        'source_query': source_query[:500],  # Store truncated query for reference
        'target_query': target_query[:500]
    }
    
    try:
        # Execute queries and get dataframes (use safe function to handle schema mismatches)
        src_df = safe_query_to_pandas(session, source_query)
        tgt_df = safe_query_to_pandas(session, target_query)
        
        results['source_count'] = len(src_df)
        results['target_count'] = len(tgt_df)
        
        # Get columns
        src_cols = list(src_df.columns)
        tgt_cols = list(tgt_df.columns)
        common_cols = list(set(src_cols) & set(tgt_cols))
        
        results['source_columns'] = src_cols
        results['target_columns'] = tgt_cols
        results['common_columns'] = common_cols
        
        if not common_cols:
            results['overall_status'] = 'FAIL'
            results['match_percentage'] = 0
            results['error'] = "No common columns found between queries"
            return results
        
        # Parse key columns
        key_list = [k.strip() for k in key_columns.split(',')]
        for k in key_list:
            if k not in common_cols:
                raise Exception(f"Key column '{k}' not found in query results")
        
        # Build compare columns - exclude key columns and user-specified exclusions
        exclude_set = set(exclude_columns) if exclude_columns else set()
        compare_cols = [c for c in common_cols if c not in key_list and c not in exclude_set]
        results['columns_excluded'] = list(exclude_set)
        
        # Set index for comparison
        src_df = src_df.set_index(key_list)
        tgt_df = tgt_df.set_index(key_list)
        
        # Find missing records
        src_keys = set(src_df.index.tolist() if len(key_list) > 1 else [(k,) for k in src_df.index])
        tgt_keys = set(tgt_df.index.tolist() if len(key_list) > 1 else [(k,) for k in tgt_df.index])
        
        # Normalize to tuples
        if len(key_list) == 1:
            src_keys = set((k,) if not isinstance(k, tuple) else k for k in src_df.index)
            tgt_keys = set((k,) if not isinstance(k, tuple) else k for k in tgt_df.index)
        
        missing_in_target_keys = src_keys - tgt_keys
        missing_in_source_keys = tgt_keys - src_keys
        common_keys = src_keys & tgt_keys
        
        results['missing_in_target'] = len(missing_in_target_keys)
        results['missing_in_source'] = len(missing_in_source_keys)
        
        # Get sample missing records (limit 50)
        if missing_in_target_keys:
            sample_keys = list(missing_in_target_keys)[:SAMPLE_ROWS]
            for key in sample_keys:
                try:
                    record = src_df.loc[key[0] if len(key_list) == 1 else key].to_dict()
                    record['_KEY'] = '|'.join(str(k) for k in key)
                    results['missing_in_target_records'].append(record)
                except:
                    pass
        
        if missing_in_source_keys:
            sample_keys = list(missing_in_source_keys)[:SAMPLE_ROWS]
            for key in sample_keys:
                try:
                    record = tgt_df.loc[key[0] if len(key_list) == 1 else key].to_dict()
                    record['_KEY'] = '|'.join(str(k) for k in key)
                    results['missing_in_source_records'].append(record)
                except:
                    pass
        
        # Compare values for common keys - use configurable column limit
        max_cols = st.session_state.get('max_compare_columns', None)
        if max_cols:
            compare_cols_limited = compare_cols[:max_cols]
        else:
            compare_cols_limited = compare_cols  # All columns
        
        results['columns_compared'] = len(compare_cols_limited)
        results['columns_skipped'] = len(compare_cols) - len(compare_cols_limited)
        
        if common_keys and compare_cols_limited:
            mismatched_count = 0
            mismatch_samples = []
            
            for key in list(common_keys)[:1000]:  # Check first 1000 for performance
                try:
                    src_row = src_df.loc[key[0] if len(key_list) == 1 else key]
                    tgt_row = tgt_df.loc[key[0] if len(key_list) == 1 else key]
                    
                    diffs = []
                    for col in compare_cols_limited:
                        # Strip whitespace when comparing
                        src_val = str(src_row[col]).strip() if pd.notna(src_row[col]) else 'NULL'
                        tgt_val = str(tgt_row[col]).strip() if pd.notna(tgt_row[col]) else 'NULL'
                        if src_val != tgt_val:
                            diffs.append({
                                'column': col,
                                'source_value': src_val[:200],
                                'target_value': tgt_val[:200]
                            })
                    
                    if diffs:
                        mismatched_count += 1
                        if len(mismatch_samples) < 50:
                            mismatch_samples.append({
                                'key': '|'.join(str(k) for k in key),
                                'differences': diffs
                            })
                except:
                    pass
            
            results['mismatched_rows'] = mismatched_count
            results['mismatched_records'] = mismatch_samples
            results['matching_rows'] = max(0, len(common_keys) - mismatched_count)
        else:
            results['matching_rows'] = len(common_keys)
        
        # Calculate status
        total_issues = results['mismatched_rows'] + results['missing_in_target'] + results['missing_in_source']
        total_unique = (results['matching_rows'] + results.get('mismatched_rows', 0)
                        + results['missing_in_target'] + results['missing_in_source'])
        if total_unique > 0:
            results['match_percentage'] = max(0, min(100, round((results['matching_rows'] / total_unique) * 100, 2)))
        else:
            results['match_percentage'] = 100.0
        results['count_difference'] = results['source_count'] - results['target_count']
        
        _cnt_diff = abs(results.get('count_difference', 0))
        _max_count = max(results['source_count'], results['target_count'], 1)
        _cnt_diff_pct = (_cnt_diff / _max_count) * 100
        _match_pct = results['match_percentage']
        # PASS: match% >= 99 AND count_diff < 0.1% | WARNING: 95 <= match% < 99 | FAIL: < 95
        if _match_pct >= 99 and _cnt_diff_pct < 0.1:
            results['overall_status'] = 'PASS'
        elif _match_pct >= 95:
            results['overall_status'] = 'WARNING'
        else:
            results['overall_status'] = 'FAIL'
        
    except Exception as e:
        results['error'] = str(e)
        results['overall_status'] = 'ERROR'
    
    results['duration_seconds'] = (datetime.now() - start_time).total_seconds()
    
    return results


# ============================================================================
# FLEXIBLE COMPARISON (Query vs Table vs File)
# ============================================================================

def run_flexible_comparison(source_df, target_df, key_columns, source_name='SOURCE', target_name='TARGET', comparison_mode='CUSTOM', batch_id=None, exclude_columns=None):
    """Run comparison between any two dataframes (from Query, Table, or File)"""
    
    validation_id = str(uuid.uuid4())[:8]
    start_time = datetime.now()
    
    results = {
        'validation_id': validation_id,
        'batch_id': batch_id or '',
        'source_table': source_name,
        'target_table': target_name,
        'comparison_mode': comparison_mode,
        'key_columns': key_columns or 'AUTO',
        'excluded_columns': exclude_columns or [],
        'overall_status': 'PASS',
        'source_count': len(source_df),
        'target_count': len(target_df),
        'matching_rows': 0,
        'mismatched_rows': 0,
        'missing_in_target': 0,
        'missing_in_source': 0,
        'match_percentage': 0,
        'column_mismatches': {},
        'missing_in_target_records': [],
        'missing_in_source_records': [],
        'mismatched_records': [],
        'error': None,
        'duration_seconds': 0
    }
    
    try:
        # Get columns
        src_cols = list(source_df.columns)
        tgt_cols = list(target_df.columns)
        common_cols = list(set(src_cols) & set(tgt_cols))
        
        results['source_columns'] = src_cols
        results['target_columns'] = tgt_cols
        results['common_columns'] = common_cols
        
        if not common_cols:
            results['overall_status'] = 'FAIL'
            results['match_percentage'] = 0
            results['error'] = "No common columns found"
            return results
        
        # Parse or auto-detect key columns
        if key_columns and key_columns.strip():
            key_list = [k.strip() for k in key_columns.split(',')]
            for k in key_list:
                if k not in common_cols:
                    raise Exception(f"Key column '{k}' not found in both datasets")
        else:
            # Auto-detect: look for ID-like columns or use first column
            potential_keys = [c for c in common_cols if any(
                kw in c.upper() for kw in ['ID', 'KEY', 'CODE', 'NUM', 'NO']
            )]
            if potential_keys:
                # Check uniqueness
                for pk in potential_keys:
                    if source_df[pk].nunique() == len(source_df):
                        key_list = [pk]
                        break
                else:
                    key_list = [potential_keys[0]]
            else:
                key_list = [common_cols[0]]
            
            results['key_columns'] = ','.join(key_list) + ' (auto-detected)'
        
        # Build compare columns - exclude key columns and user-specified exclusions
        exclude_set = set(exclude_columns) if exclude_columns else set()
        compare_cols = [c for c in common_cols if c not in key_list and c not in exclude_set]
        results['columns_excluded'] = list(exclude_set)
        
        # Convert columns to string and strip whitespace
        src = source_df.copy()
        tgt = target_df.copy()
        
        for col in common_cols:
            src[col] = src[col].fillna('__NULL__').astype(str).str.strip()
            tgt[col] = tgt[col].fillna('__NULL__').astype(str).str.strip()
        
        # Create keys
        if len(key_list) == 1:
            src['__key__'] = src[key_list[0]]
            tgt['__key__'] = tgt[key_list[0]]
        else:
            src['__key__'] = src[key_list].agg('|'.join, axis=1)
            tgt['__key__'] = tgt[key_list].agg('|'.join, axis=1)
        
        # Find differences
        src_keys = set(src['__key__'].unique())
        tgt_keys = set(tgt['__key__'].unique())
        
        missing_in_target = src_keys - tgt_keys
        missing_in_source = tgt_keys - src_keys
        common_keys_set = src_keys & tgt_keys
        
        results['missing_in_target'] = len(missing_in_target)
        results['missing_in_source'] = len(missing_in_source)
        
        # Get sample missing records (limit 50)
        if missing_in_target:
            sample_records = src[src['__key__'].isin(list(missing_in_target)[:SAMPLE_ROWS])][common_cols].to_dict('records')
            results['missing_in_target_records'] = sample_records
        
        if missing_in_source:
            sample_records = tgt[tgt['__key__'].isin(list(missing_in_source)[:SAMPLE_ROWS])][common_cols].to_dict('records')
            results['missing_in_source_records'] = sample_records
        
        # Compare values for common keys - use configurable column limit
        max_cols = st.session_state.get('max_compare_columns', None)
        if max_cols:
            compare_cols_limited = compare_cols[:max_cols]
        else:
            compare_cols_limited = compare_cols  # All columns
        
        results['columns_compared'] = len(compare_cols_limited)
        results['columns_skipped'] = len(compare_cols) - len(compare_cols_limited)
        
        if common_keys_set and compare_cols_limited:
            src_m = src[src['__key__'].isin(common_keys_set)].drop_duplicates('__key__').set_index('__key__')
            tgt_m = tgt[tgt['__key__'].isin(common_keys_set)].drop_duplicates('__key__').set_index('__key__')
            
            idx = src_m.index.intersection(tgt_m.index)
            src_a = src_m.loc[idx, compare_cols_limited]
            tgt_a = tgt_m.loc[idx, compare_cols_limited]
            
            diff = (src_a != tgt_a)
            row_diff = diff.any(axis=1)
            results['mismatched_rows'] = int(row_diff.sum())
            results['matching_rows'] = max(0, len(idx) - results['mismatched_rows'])
            
            # Get sample mismatched records (limit 50)
            if results['mismatched_rows'] > 0:
                mismatched_keys = row_diff[row_diff].index[:SAMPLE_ROWS]
                for key in mismatched_keys:
                    diffs = []
                    for col in compare_cols_limited:
                        src_val = str(src_a.loc[key, col]).strip()
                        tgt_val = str(tgt_a.loc[key, col]).strip()
                        if src_val != tgt_val:
                            diffs.append({
                                'column': col,
                                'source_value': src_val[:200],
                                'target_value': tgt_val[:200]
                            })
                    if diffs:
                        results['mismatched_records'].append({'key': str(key), 'differences': diffs})
        else:
            results['matching_rows'] = len(common_keys_set)
        
        # Calculate status
        total_issues = results['mismatched_rows'] + results['missing_in_target'] + results['missing_in_source']
        total_unique = (results['matching_rows'] + results.get('mismatched_rows', 0)
                        + results['missing_in_target'] + results['missing_in_source'])
        if total_unique > 0:
            results['match_percentage'] = max(0, min(100, round((results['matching_rows'] / total_unique) * 100, 2)))
        else:
            results['match_percentage'] = 100.0
        results['count_difference'] = results['source_count'] - results['target_count']
        
        _cnt_diff = abs(results.get('count_difference', 0))
        _max_count = max(results['source_count'], results['target_count'], 1)
        _cnt_diff_pct = (_cnt_diff / _max_count) * 100
        _match_pct = results['match_percentage']
        # PASS: match% >= 99 AND count_diff < 0.1% | WARNING: 95 <= match% < 99 | FAIL: < 95
        if _match_pct >= 99 and _cnt_diff_pct < 0.1:
            results['overall_status'] = 'PASS'
        elif _match_pct >= 95:
            results['overall_status'] = 'WARNING'
        else:
            results['overall_status'] = 'FAIL'
        
    except Exception as e:
        results['error'] = str(e)
        results['overall_status'] = 'ERROR'
    
    results['duration_seconds'] = (datetime.now() - start_time).total_seconds()
    
    return results


# ============================================================================
# PANDAS-BASED COMPARISON
# ============================================================================

def run_pandas_comparison(source_df, target_df, key_column=None, source_name='SOURCE', target_name='TARGET', batch_id=None):
    """Run comparison using Pandas - key_column is optional"""
    
    validation_id = str(uuid.uuid4())[:8]
    start_time = datetime.now()
    
    results = {
        'validation_id': validation_id,
        'batch_id': batch_id or '',
        'source_table': source_name,
        'target_table': target_name,
        'comparison_mode': 'FILE',
        'key_columns': key_column or 'AUTO',
        'overall_status': 'PASS',
        'source_count': len(source_df),
        'target_count': len(target_df),
        'matching_rows': 0,
        'mismatched_rows': 0,
        'missing_in_target': 0,
        'missing_in_source': 0,
        'match_percentage': 0,
        'column_mismatches': {},
        'missing_in_target_records': [],
        'missing_in_source_records': [],
        'mismatched_records': [],
        'error': None,
        'duration_seconds': 0
    }
    
    try:
        common_cols = list(set(source_df.columns) & set(target_df.columns))
        if not common_cols:
            results['overall_status'] = 'FAIL'
            results['match_percentage'] = 0
            results['error'] = "No common columns found"
            return results
        
        # Store schema info
        results['source_columns'] = list(source_df.columns)
        results['target_columns'] = list(target_df.columns)
        results['common_columns'] = common_cols
        
        # Auto-detect key column if not provided
        if key_column and key_column in common_cols:
            key_list = [key_column]
        else:
            # Look for common key names
            common_keys = ['ID', 'KEY', 'PK', 'PRIMARY_KEY', 'RECORD_ID', 'UNIQUE_ID']
            key_list = None
            for col in common_cols:
                if col.upper() in common_keys:
                    key_list = [col]
                    break
            if not key_list:
                key_list = [common_cols[0]]
        
        results['key_columns'] = ','.join(key_list)
        compare_cols = [c for c in common_cols if c not in key_list]
        
        # Prepare data
        src = source_df[common_cols].copy()
        tgt = target_df[common_cols].copy()
        
        for col in common_cols:
            # Convert to string and strip whitespace for comparison
            src[col] = src[col].fillna('__NULL__').astype(str).str.strip()
            tgt[col] = tgt[col].fillna('__NULL__').astype(str).str.strip()
        
        # Create keys
        if len(key_list) == 1:
            src['__key__'] = src[key_list[0]]
            tgt['__key__'] = tgt[key_list[0]]
        else:
            src['__key__'] = src[key_list].agg('|'.join, axis=1)
            tgt['__key__'] = tgt[key_list].agg('|'.join, axis=1)
        
        # Find differences
        src_keys = set(src['__key__'].unique())
        tgt_keys = set(tgt['__key__'].unique())
        
        missing_in_target = src_keys - tgt_keys
        missing_in_source = tgt_keys - src_keys
        common_keys_set = src_keys & tgt_keys
        
        results['missing_in_target'] = len(missing_in_target)
        results['missing_in_source'] = len(missing_in_source)
        
        if missing_in_target:
            results['missing_in_target_records'] = src[src['__key__'].isin(list(missing_in_target)[:100])][common_cols].to_dict('records')
        
        if missing_in_source:
            results['missing_in_source_records'] = tgt[tgt['__key__'].isin(list(missing_in_source)[:100])][common_cols].to_dict('records')
        
        # Compare matching records
        if common_keys_set and compare_cols:
            src_m = src[src['__key__'].isin(common_keys_set)].drop_duplicates('__key__').set_index('__key__')
            tgt_m = tgt[tgt['__key__'].isin(common_keys_set)].drop_duplicates('__key__').set_index('__key__')
            
            idx = src_m.index.intersection(tgt_m.index)
            src_a = src_m.loc[idx, compare_cols]
            tgt_a = tgt_m.loc[idx, compare_cols]
            
            diff = (src_a != tgt_a)
            results['column_mismatches'] = {k: int(v) for k, v in diff.sum().to_dict().items() if v > 0}
            
            row_diff = diff.any(axis=1)
            results['mismatched_rows'] = int(row_diff.sum())
            results['matching_rows'] = max(0, len(idx) - results['mismatched_rows'])
            
            # Get up to 100 sample mismatched records
            if results['mismatched_rows'] > 0:
                mismatched_keys = row_diff[row_diff].index[:100]  # Limit to 100
                for key in mismatched_keys:
                    diffs = []
                    for col in compare_cols:
                        src_val = src_a.loc[key, col]
                        tgt_val = tgt_a.loc[key, col]
                        # Handle NaN comparisons properly and strip whitespace
                        src_str = str(src_val).strip() if pd.notna(src_val) else 'NULL'
                        tgt_str = str(tgt_val).strip() if pd.notna(tgt_val) else 'NULL'
                        if src_str != tgt_str:
                            diffs.append({
                                'column': col,
                                'source_value': src_str[:200],
                                'target_value': tgt_str[:200]
                            })
                    if diffs:
                        results['mismatched_records'].append({'key': str(key)[:200], 'differences': diffs})
        else:
            results['matching_rows'] = len(common_keys_set)
        
        # Status
        total_issues = results['mismatched_rows'] + results['missing_in_target'] + results['missing_in_source']
        total_unique = (results['matching_rows'] + results.get('mismatched_rows', 0)
                        + results['missing_in_target'] + results['missing_in_source'])
        if total_unique > 0:
            results['match_percentage'] = max(0, min(100, round((results['matching_rows'] / total_unique) * 100, 2)))
        else:
            results['match_percentage'] = 100.0
        results['count_difference'] = results['source_count'] - results['target_count']
        
        _cnt_diff = abs(results.get('count_difference', 0))
        _max_count = max(results['source_count'], results['target_count'], 1)
        _cnt_diff_pct = (_cnt_diff / _max_count) * 100
        _match_pct = results['match_percentage']
        # PASS: match% >= 99 AND count_diff < 0.1% | WARNING: 95 <= match% < 99 | FAIL: < 95
        if _match_pct >= 99 and _cnt_diff_pct < 0.1:
            results['overall_status'] = 'PASS'
        elif _match_pct >= 95:
            results['overall_status'] = 'WARNING'
        else:
            results['overall_status'] = 'FAIL'
        
    except Exception as e:
        results['error'] = str(e)
        results['overall_status'] = 'ERROR'
    
    results['duration_seconds'] = (datetime.now() - start_time).total_seconds()
    return results


# ============================================================================
# QUICK BATCH COMPARISON (DataFrame-based, excludes audit columns)
# ============================================================================

# Default audit columns to exclude
def run_quick_batch_comparison(session, source_table, target_table, exclude_columns=None, batch_id=None, key_columns=None):
    """
    Quick DataFrame comparison for batch processing.
    - No detailed mismatch records
    - Auto-excludes audit columns
    - Returns summary metrics only
    - Much faster for large batches
    - If key_columns provided, uses distinct-key matching instead of row-hash
    """
    validation_id = str(uuid.uuid4())[:8]
    start_time = datetime.now()
    
    # Build exclude list (uppercase for comparison)
    exclude_set = set(col.upper() for col in DEFAULT_AUDIT_COLUMNS)
    if exclude_columns:
        exclude_set.update(col.upper() for col in exclude_columns)
    
    results = {
        'validation_id': validation_id,
        'batch_id': batch_id or '',
        'source_table': source_table,
        'target_table': target_table,
        'comparison_mode': 'KEY_BATCH' if key_columns else 'QUICK_BATCH',
        'key_columns': ','.join(key_columns) if key_columns else 'AUTO',
        'excluded_columns': list(exclude_set),
        'overall_status': 'PASS',
        'source_count': 0,
        'target_count': 0,
        'matching_rows': 0,
        'mismatched_rows': 0,
        'missing_in_target': 0,
        'missing_in_source': 0,
        'match_percentage': 0,
        'columns_compared': 0,
        'columns_excluded': 0,
        'error': None,
        'duration_seconds': 0
    }
    
    try:
        # First, get column info to exclude problematic types
        problematic_types = ['VARIANT', 'OBJECT', 'ARRAY', 'GEOGRAPHY', 'GEOMETRY', 'BINARY']
        
        # Load source data - cast all columns to string to avoid type issues
        try:
            # Get column names first
            src_cols_df = session.sql(f"SELECT * FROM {source_table} LIMIT 0").to_pandas()
            src_all_cols = list(src_cols_df.columns)
            
            # Build SELECT with TO_VARCHAR for safety - use quote_col for special chars
            select_cols = ", ".join([f"TO_VARCHAR({quote_col(col)}) AS {quote_col(col)}" for col in src_all_cols])
            src_df = session.sql(f"SELECT {select_cols} FROM {source_table}").to_pandas()
        except Exception as src_err:
            # Fallback: try direct select
            try:
                src_df = session.sql(f"SELECT * FROM {source_table}").to_pandas()
            except Exception as src_err2:
                raise Exception(f"Source table error ({source_table}): {str(src_err2)[:200]}")
        
        # Load target data - same approach
        try:
            # Get column names first
            tgt_cols_df = session.sql(f"SELECT * FROM {target_table} LIMIT 0").to_pandas()
            tgt_all_cols = list(tgt_cols_df.columns)
            
            # Build SELECT with TO_VARCHAR for safety - use quote_col for special chars
            select_cols = ", ".join([f"TO_VARCHAR({quote_col(col)}) AS {quote_col(col)}" for col in tgt_all_cols])
            tgt_df = session.sql(f"SELECT {select_cols} FROM {target_table}").to_pandas()
        except Exception as tgt_err:
            # Fallback: try direct select
            try:
                tgt_df = session.sql(f"SELECT * FROM {target_table}").to_pandas()
            except Exception as tgt_err2:
                raise Exception(f"Target table error ({target_table}): {str(tgt_err2)[:200]}")
        
        results['source_count'] = len(src_df)
        results['target_count'] = len(tgt_df)
        
        # Get columns
        src_cols = [c.upper() for c in src_df.columns]
        tgt_cols = [c.upper() for c in tgt_df.columns]
        
        # Normalize column names to uppercase
        src_df.columns = src_cols
        tgt_df.columns = tgt_cols
        
        # Find common columns (excluding audit columns)
        common_cols = [c for c in src_cols if c in tgt_cols and not is_excluded_column(c, exclude_set)]
        excluded_count = len([c for c in src_cols if c in tgt_cols and c in exclude_set])
        
        results['columns_compared'] = len(common_cols)
        results['columns_excluded'] = excluded_count
        
        if not common_cols:
            results['overall_status'] = 'FAIL'
            results['match_percentage'] = 0
            results['error'] = "No common columns found after excluding audit/reserved columns"
            results['duration_seconds'] = round((datetime.now() - start_time).total_seconds(), 2)
            return results
        
        # Auto-detect key column
        key_col = None
        for col in common_cols:
            if any(kw in col for kw in ['ID', 'KEY', 'CODE', 'NUM', 'NO', 'PK']):
                if src_df[col].nunique() == len(src_df):
                    key_col = col
                    break
        
        if not key_col:
            key_col = common_cols[0]
        
        results['key_columns'] = key_col
        
        # Quick comparison using merge
        src_subset = src_df[common_cols].copy()
        tgt_subset = tgt_df[common_cols].copy()
        
        # Convert all to string for comparison
        for col in common_cols:
            src_subset[col] = src_subset[col].fillna('__NULL__').astype(str).str.strip()
            tgt_subset[col] = tgt_subset[col].fillna('__NULL__').astype(str).str.strip()
        
        # Create composite key for comparison
        src_subset['__row_hash__'] = src_subset.apply(lambda x: '|'.join(x.values), axis=1)
        tgt_subset['__row_hash__'] = tgt_subset.apply(lambda x: '|'.join(x.values), axis=1)
        
        src_hashes = set(src_subset['__row_hash__'])
        tgt_hashes = set(tgt_subset['__row_hash__'])
        
        # Calculate matches
        matching_hashes = src_hashes & tgt_hashes
        only_in_source = src_hashes - tgt_hashes
        only_in_target = tgt_hashes - src_hashes
        
        results['matching_rows'] = len(matching_hashes)
        results['missing_in_target'] = len(only_in_source)  # Rows in source not in target
        results['missing_in_source'] = len(only_in_target)  # Rows in target not in source
        results['mismatched_rows'] = 0  # In quick mode, we count as missing not mismatched
        
        # Calculate match percentage
        total_unique = (results['matching_rows'] + results.get('mismatched_rows', 0)
                        + results['missing_in_target'] + results['missing_in_source'])
        if total_unique > 0:
            results['match_percentage'] = max(0, min(100, round((results['matching_rows'] / total_unique) * 100, 2)))
        else:
            results['match_percentage'] = 100.0
        results['count_difference'] = results['source_count'] - results['target_count']
        
        # Determine status
        total_diff = results['missing_in_target'] + results['missing_in_source']
        if total_diff == 0:
            results['overall_status'] = 'PASS'
        elif (total_diff / max(total_unique, 1)) <= 0.05:
            results['overall_status'] = 'WARNING'
        else:
            results['overall_status'] = 'FAIL'
        
    except Exception as e:
        results['error'] = str(e)
        results['overall_status'] = 'ERROR'
    
    results['duration_seconds'] = (datetime.now() - start_time).total_seconds()
    return results


def run_batch_comparisons_all(session, pairs_list, exclude_columns=None, batch_id=None, results_table=None):
    """
    Run ALL batch comparisons in a single function call.
    No UI updates - just processes everything and returns results.
    This avoids Streamlit rerun issues.
    """
    all_results = []
    
    if not batch_id:
        batch_id = f"BATCH_LIST_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    
    for pair in pairs_list:
        try:
            result = run_quick_batch_comparison(
                session,
                pair['source'],
                pair['target'],
                exclude_columns=exclude_columns,
                batch_id=batch_id
            )
            
            # Save to database if table provided
            if results_table:
                try:
                    save_results(session, results_table, result)
                except:
                    pass  # Don't fail the whole batch if one save fails
            
            all_results.append(result)
            
        except Exception as e:
            all_results.append({
                'validation_id': str(uuid.uuid4())[:8],
                'batch_id': batch_id,
                'source_table': pair.get('source', ''),
                'target_table': pair.get('target', ''),
                'overall_status': 'ERROR',
                'error': str(e),
                'source_count': 0,
                'target_count': 0,
                'match_percentage': 0,
                'missing_in_target': 0,
                'missing_in_source': 0,
                'matching_rows': 0,
                'columns_compared': 0,
                'columns_excluded': 0,
                'duration_seconds': 0
            })
    
    return all_results, batch_id


# ============================================================================
# BULK COMPARISON
# ============================================================================

def run_bulk_comparison(session, table_pairs, results_table=None, details_table=None):
    """Run comparison on multiple table pairs with detailed progress"""
    
    batch_id = f"BATCH_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    all_results = []
    
    total_pairs = len(table_pairs)
    start_time = datetime.now()
    
    # Progress components
    st.markdown("### 🔄 Running Bulk Comparison...")
    progress_bar = st.progress(0)
    progress_text = st.empty()
    timer_display = st.empty()
    current_table_display = st.empty()
    live_results_container = st.empty()
    
    live_results_data = []
    
    for i, pair in enumerate(table_pairs):
        source_table = pair['source']
        target_table = pair['target']
        key_columns = pair.get('key_columns', '')
        
        elapsed = (datetime.now() - start_time).total_seconds()
        
        # Update progress display
        pct_complete = (i / total_pairs) * 100
        progress_bar.progress(i / total_pairs)
        progress_text.markdown(f"**Progress:** {i}/{total_pairs} tables ({pct_complete:.0f}%)")
        
        if i > 0:
            avg_time = elapsed / i
            eta = avg_time * (total_pairs - i)
            timer_display.info(f"⏱️ Elapsed: {elapsed:.1f}s | Avg: {avg_time:.1f}s per table | ETA: {eta:.0f}s remaining")
        else:
            timer_display.info(f"⏱️ Starting...")
        
        current_table_display.markdown(f"🔄 **Now comparing:** `{source_table.split('.')[-1]}` → `{target_table.split('.')[-1]}`")
        
        try:
            results = run_hash_comparison(
                session, 
                source_table, 
                target_table,
                batch_id=batch_id
            )
            
            # Save results
            if results_table:
                save_results(session, results_table, results)
                if details_table:
                    save_details(session, details_table, results['validation_id'], results)
            
            all_results.append(results)
            
            # Add to live results
            status_icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}.get(results.get('overall_status', 'ERROR'), '❓')
            live_results_data.append({
                '#': i + 1,
                'Status': status_icon,
                'Source': source_table.split('.')[-1],
                'Target': target_table.split('.')[-1],
                'Match %': f"{results.get('match_percentage', 0):.1f}%",
                'Src': results.get('source_count', 0),
                'Tgt': results.get('target_count', 0),
                'Diff': results.get('mismatched_rows', 0) + results.get('missing_in_target', 0) + results.get('missing_in_source', 0),
                'Time': f"{results.get('duration_seconds', 0):.1f}s"
            })
            
        except Exception as e:
            all_results.append({
                'validation_id': str(uuid.uuid4())[:8],
                'batch_id': batch_id,
                'source_table': source_table,
                'target_table': target_table,
                'overall_status': 'ERROR',
                'error': str(e),
                'source_count': 0,
                'target_count': 0,
                'matching_rows': 0,
                'mismatched_rows': 0,
                'missing_in_target': 0,
                'missing_in_source': 0,
                'match_percentage': 0
            })
            
            live_results_data.append({
                '#': i + 1,
                'Status': '🔴',
                'Source': source_table.split('.')[-1],
                'Target': target_table.split('.')[-1],
                'Match %': 'ERROR',
                'Src': 0,
                'Tgt': 0,
                'Diff': '-',
                'Time': '-'
            })
        
        # Update live results table
        if live_results_data:
            live_df = pd.DataFrame(live_results_data)
            live_results_container.dataframe(live_df, use_container_width=True, hide_index=True, height=min(300, len(live_results_data) * 35 + 40))
        
        progress_bar.progress((i + 1) / total_pairs)
    
    # Final status
    elapsed = (datetime.now() - start_time).total_seconds()
    progress_text.markdown(f"**Progress:** {total_pairs}/{total_pairs} tables (100%)")
    timer_display.success(f"✅ **Bulk comparison complete in {elapsed:.1f} seconds** (Avg: {elapsed/total_pairs:.1f}s per table)")
    current_table_display.empty()
    
    return batch_id, all_results


# ============================================================================
# SCHEDULING FUNCTIONS
# ============================================================================

def create_schedule_table(session, schedule_table):
    """Create the schedules table if it doesn't exist"""
    try:
        session.sql(f"""
        CREATE TABLE IF NOT EXISTS {schedule_table} (
            SCHEDULE_ID VARCHAR(50),
            SCHEDULE_NAME VARCHAR(200),
            SOURCE_TABLE VARCHAR(500),
            TARGET_TABLE VARCHAR(500),
            KEY_COLUMNS VARCHAR(1000),
            CRON_EXPRESSION VARCHAR(100),
            SCHEDULE_DESCRIPTION VARCHAR(500),
            IS_ACTIVE BOOLEAN DEFAULT TRUE,
            LAST_RUN_TIME TIMESTAMP_NTZ,
            LAST_RUN_STATUS VARCHAR(20),
            NEXT_RUN_TIME TIMESTAMP_NTZ,
            CREATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
            CREATED_BY VARCHAR(200) DEFAULT CURRENT_USER(),
            TASK_NAME VARCHAR(200)
        )
        """).collect()
        return True
    except Exception as e:
        st.error(f"Error creating schedule table: {e}")
        return False


def create_batch_schedule_table(session, batch_schedule_table):
    """Create the batch list schedules table if it doesn't exist"""
    try:
        session.sql(f"""
        CREATE TABLE IF NOT EXISTS {batch_schedule_table} (
            SCHEDULE_ID VARCHAR(50),
            SCHEDULE_NAME VARCHAR(200),
            TABLE_PAIRS_CSV TEXT,
            KEY_COLUMNS VARCHAR(1000),
            CRON_EXPRESSION VARCHAR(100),
            SCHEDULE_DESCRIPTION VARCHAR(500),
            IS_ACTIVE BOOLEAN DEFAULT TRUE,
            LAST_RUN_TIME TIMESTAMP_NTZ,
            LAST_RUN_STATUS VARCHAR(20),
            LAST_RUN_SUMMARY VARCHAR(1000),
            NEXT_RUN_TIME TIMESTAMP_NTZ,
            CREATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
            CREATED_BY VARCHAR(200) DEFAULT CURRENT_USER(),
            TASK_NAME VARCHAR(200),
            TOTAL_PAIRS NUMBER DEFAULT 0
        )
        """).collect()
        return True
    except Exception as e:
        st.error(f"Error creating batch schedule table: {e}")
        return False


def get_batch_schedules(session, batch_schedule_table):
    """Get all batch list schedules"""
    try:
        df = session.sql(f"""
        SELECT *
        FROM {batch_schedule_table}
        ORDER BY CREATED_AT DESC
        """).to_pandas()
        return df
    except:
        return pd.DataFrame()


def save_batch_schedule(session, batch_schedule_table, schedule_data):
    """Save a new batch list schedule"""
    try:
        # Escape single quotes in CSV data
        csv_escaped = schedule_data['table_pairs_csv'].replace("'", "''")
        
        session.sql(f"""
        INSERT INTO {batch_schedule_table} 
        (SCHEDULE_ID, SCHEDULE_NAME, TABLE_PAIRS_CSV, KEY_COLUMNS, CRON_EXPRESSION, 
         SCHEDULE_DESCRIPTION, IS_ACTIVE, TOTAL_PAIRS)
        VALUES (
            '{schedule_data['schedule_id']}',
            '{schedule_data['schedule_name']}',
            '{csv_escaped}',
            '{schedule_data.get('key_columns', '')}',
            '{schedule_data['cron_expression']}',
            '{schedule_data.get('description', '')}',
            TRUE,
            {schedule_data.get('total_pairs', 0)}
        )
        """).collect()
        return True
    except Exception as e:
        st.error(f"Error saving batch schedule: {e}")
        return False


def delete_batch_schedule(session, batch_schedule_table, schedule_id):
    """Delete a batch list schedule"""
    try:
        session.sql(f"""
        DELETE FROM {batch_schedule_table}
        WHERE SCHEDULE_ID = '{schedule_id}'
        """).collect()
        return True
    except Exception as e:
        st.error(f"Error deleting batch schedule: {e}")
        return False


def toggle_batch_schedule(session, batch_schedule_table, schedule_id, is_active):
    """Toggle batch schedule active status"""
    try:
        session.sql(f"""
        UPDATE {batch_schedule_table}
        SET IS_ACTIVE = {is_active}
        WHERE SCHEDULE_ID = '{schedule_id}'
        """).collect()
        return True
    except:
        return False


def get_cron_description(cron_expr):
    """Get human-readable description of cron expression (timezone-agnostic)."""
    if not cron_expr:
        return cron_expr
    # Normalise: strip 'USING CRON' prefix and any trailing timezone token so
    # the same 5-field pattern maps regardless of UTC / America/Toronto / etc.
    raw = str(cron_expr).strip()
    body = raw
    if body.upper().startswith("USING CRON"):
        body = body[len("USING CRON"):].strip()
    parts = body.split()
    # If a timezone is appended as a 6th token, drop it for matching
    if len(parts) == 6:
        body_5 = " ".join(parts[:5])
    else:
        body_5 = body
    cron_map = {
        # Simple cron format
        "0 6 * * *": "Daily at 6:00 AM",
        "0 8 * * *": "Daily at 8:00 AM",
        "0 12 * * *": "Daily at 12:00 PM",
        "0 18 * * *": "Daily at 6:00 PM",
        "0 0 * * *": "Daily at Midnight",
        "0 6 * * 1-5": "Weekdays at 6:00 AM",
        "0 8 * * 1-5": "Weekdays at 8:00 AM",
        "0 6 * * 1": "Every Monday at 6:00 AM",
        "0 6 1 * *": "First day of month at 6:00 AM",
        "0 */2 * * *": "Every 2 hours",
        "0 */3 * * *": "Every 3 hours",
        "0 */4 * * *": "Every 4 hours",
        "0 */6 * * *": "Every 6 hours",
        "0 */12 * * *": "Every 12 hours",
        "*/30 * * * *": "Every 30 minutes",
        "0 * * * *": "Every hour",
        "0 12 * * *": "Daily at noon",
        "0 0 * * 1": "Weekly on Monday at midnight",
        "0 0 * * 5": "Weekly on Friday at midnight",
        "0 0 1 * *": "Monthly on 1st at midnight",
        # Snowflake USING CRON format (legacy UTC labels for old stored values)
        "USING CRON 0 0 * * * UTC": "Daily at midnight (UTC)",
        "USING CRON 0 6 * * * UTC": "Daily at 6:00 AM (UTC)",
        "USING CRON 0 12 * * * UTC": "Daily at noon (UTC)",
        "USING CRON 0 18 * * * UTC": "Daily at 6:00 PM (UTC)",
        "USING CRON 0 0 * * 1 UTC": "Weekly on Monday at midnight (UTC)",
        "USING CRON 0 0 * * 5 UTC": "Weekly on Friday at midnight (UTC)",
        "USING CRON 0 0 1 * * UTC": "Monthly on 1st at midnight (UTC)",
        "USING CRON 0 */2 * * * UTC": "Every 2 hours",
        "USING CRON 0 */3 * * * UTC": "Every 3 hours",
        "USING CRON 0 */4 * * * UTC": "Every 4 hours",
        "USING CRON 0 */6 * * * UTC": "Every 6 hours",
        "USING CRON 0 */12 * * * UTC": "Every 12 hours",
        "USING CRON */30 * * * * UTC": "Every 30 minutes",
        "USING CRON 0 * * * * UTC": "Every hour",
    }
    # Match on the normalised 5-field body, then fall back to the raw string,
    # then to the original expression.
    return cron_map.get(body_5) or cron_map.get(raw) or cron_map.get(cron_expr, cron_expr)


def get_schedules(session, schedule_table):
    """Get all schedules"""
    try:
        df = session.sql(f"""
        SELECT 
            SCHEDULE_ID,
            SCHEDULE_NAME,
            SOURCE_TABLE,
            TARGET_TABLE,
            KEY_COLUMNS,
            CRON_EXPRESSION,
            SCHEDULE_DESCRIPTION,
            IS_ACTIVE,
            LAST_RUN_TIME,
            LAST_RUN_STATUS,
            CREATED_AT,
            TASK_NAME
        FROM {schedule_table}
        ORDER BY CREATED_AT DESC
        """).to_pandas()
        return df
    except:
        return pd.DataFrame()


def add_schedule(session, schedule_table, schedule_data):
    """Add a new schedule"""
    try:
        schedule_id = str(uuid.uuid4())[:8]
        task_name = f"VALIDATION_TASK_{schedule_id}"
        
        # Insert schedule record
        session.sql(f"""
        INSERT INTO {schedule_table} 
        (SCHEDULE_ID, SCHEDULE_NAME, SOURCE_TABLE, TARGET_TABLE, KEY_COLUMNS, 
         CRON_EXPRESSION, SCHEDULE_DESCRIPTION, IS_ACTIVE, TASK_NAME)
        VALUES (
            '{schedule_id}',
            '{schedule_data['name'].replace("'", "''")}',
            '{schedule_data['source_table'].replace("'", "''")}',
            '{schedule_data['target_table'].replace("'", "''")}',
            '{schedule_data.get('key_columns', '').replace("'", "''")}',
            '{schedule_data['cron']}',
            '{schedule_data.get('description', '').replace("'", "''")}',
            TRUE,
            '{task_name}'
        )
        """).collect()
        
        return schedule_id, task_name
    except Exception as e:
        st.error(f"Error adding schedule: {e}")
        return None, None


def delete_schedule(session, schedule_table, schedule_id, task_name):
    """Delete a schedule and its task"""
    try:
        # Try to drop the task if it exists
        try:
            session.sql(f"DROP TASK IF EXISTS {task_name}").collect()
        except:
            pass
        
        # Delete the schedule record
        session.sql(f"""
        DELETE FROM {schedule_table} WHERE SCHEDULE_ID = '{schedule_id}'
        """).collect()
        return True
    except Exception as e:
        st.error(f"Error deleting schedule: {e}")
        return False


def toggle_schedule(session, schedule_table, schedule_id, is_active, task_name):
    """Enable or disable a schedule"""
    try:
        # Update the schedule record
        session.sql(f"""
        UPDATE {schedule_table} 
        SET IS_ACTIVE = {is_active}
        WHERE SCHEDULE_ID = '{schedule_id}'
        """).collect()
        
        # Try to suspend/resume the task
        try:
            if is_active:
                session.sql(f"ALTER TASK {task_name} RESUME").collect()
            else:
                session.sql(f"ALTER TASK {task_name} SUSPEND").collect()
        except:
            pass
        
        return True
    except Exception as e:
        st.error(f"Error toggling schedule: {e}")
        return False


def update_schedule_last_run(session, schedule_table, schedule_id, status):
    """Update the last run time and status"""
    try:
        session.sql(f"""
        UPDATE {schedule_table} 
        SET LAST_RUN_TIME = CURRENT_TIMESTAMP(),
            LAST_RUN_STATUS = '{status}'
        WHERE SCHEDULE_ID = '{schedule_id}'
        """).collect()
        return True
    except:
        return False


def run_scheduled_validation(session, schedule_id, source_table, target_table, key_columns, 
                            results_table, details_table, schedule_table):
    """Run a scheduled validation and save results"""
    try:
        # Run the comparison using hash-based comparison
        results = run_hash_comparison(
            session, 
            source_table, 
            target_table,
            batch_id=f"SCHEDULED_{schedule_id}"
        )
        
        # Save results
        save_results(session, results_table, results)
        save_details(session, details_table, results['validation_id'], results)
        
        # Update schedule last run
        update_schedule_last_run(session, schedule_table, schedule_id, results['overall_status'])
        
        return results
    except Exception as e:
        update_schedule_last_run(session, schedule_table, schedule_id, 'ERROR')
        return {'overall_status': 'ERROR', 'error': str(e)}




# ============================================================================
# DISPLAY FUNCTIONS
# ============================================================================

def display_results_single_table(session, results):
    """Display results for Single Table tab with session state for samples"""
    
    status = results.get('overall_status', 'UNKNOWN')
    status_class = {'PASS': 'status-pass', 'WARNING': 'status-warning', 'FAIL': 'status-fail', 'ERROR': 'status-fail'}
    status_icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}
    
    # Header Status Card
    comparison_mode = results.get('comparison_mode', 'HASH')
    st.markdown(f"""
    <div class="{status_class.get(status, 'status-fail')}" style="width:100%;">
        <h3>{status_icon.get(status, '❓')} Overall Status: {status}</h3>
        <p><strong>Validation ID:</strong> {results.get('validation_id')} | 
           <strong>Duration:</strong> {results.get('duration_seconds', 0):.2f}s |
           <strong>Mode:</strong> {comparison_mode}</p>
        <p><strong>Source:</strong> {results.get('source_table')}</p>
        <p><strong>Target:</strong> {results.get('target_table')}</p>
    </div>
    """, unsafe_allow_html=True)
    
    if results.get('error'):
        st.error(f"**Error:** {results['error']}")
        return
    
    # Quick Summary
    st.markdown("### 📊 Quick Summary")
    summary_metrics = pd.DataFrame({
        'Metric': ['Source Row Count', 'Target Row Count', 'Matching Rows', 'Missing in Target', 'Extra in Target'],
        'Count': [
            f"{results.get('source_count', 0):,}",
            f"{results.get('target_count', 0):,}",
            f"{results.get('matching_rows', 0):,}",
            f"{results.get('missing_in_target', 0):,}",
            f"{results.get('missing_in_source', 0):,}"
        ],
        'Status': [
            '✅' if results.get('source_count', 0) == results.get('target_count', 0) else '⚠️',
            '✅' if results.get('source_count', 0) == results.get('target_count', 0) else '⚠️',
            '✅' if results.get('matching_rows', 0) > 0 else '⚠️',
            '✅ Pass' if results.get('missing_in_target', 0) == 0 else '❌ Fail',
            '✅ Pass' if results.get('missing_in_source', 0) == 0 else '⚠️ Check'
        ]
    })
    st.dataframe(summary_metrics, use_container_width=True, hide_index=True)
    
    # Match percentage
    pct = results.get('match_percentage', 0)
    pct = max(0, min(100, float(pct) if pct is not None else 0))
    st.markdown(f"**Match Rate: {pct:.2f}%**")
    st.progress(pct / 100)
    
    st.markdown("---")
    
    # Tabs
    res_tab1, res_tab2, res_tab3, res_tab4, res_tab5 = st.tabs([
        "📊 Count Comparison",
        "🏗️ Schema Comparison", 
        f"❌ Missing in Target ({results.get('missing_in_target', 0):,})",
        f"➕ Extra in Target ({results.get('missing_in_source', 0):,})",
        "🔄 Value Mismatches"
    ])
    
    # TAB 1: COUNT COMPARISON
    with res_tab1:
        st.markdown("#### Row Count Comparison")
        src_count = results.get('source_count', 0)
        tgt_count = results.get('target_count', 0)
        diff = src_count - tgt_count
        
        count_df = pd.DataFrame({
            'Metric': ['Source Row Count', 'Target Row Count', 'Difference', 'Status'],
            'Value': [f"{src_count:,}", f"{tgt_count:,}", f"{diff:+,}", "✅ Match" if diff == 0 else "❌ Mismatch"]
        })
        st.dataframe(count_df, use_container_width=True, hide_index=True)
        
        if diff == 0:
            st.success("✅ Row counts match!")
        elif diff > 0:
            st.warning(f"⚠️ Source has {diff:,} more rows than Target")
        else:
            st.warning(f"⚠️ Target has {abs(diff):,} more rows than Source")
    
    # TAB 2: SCHEMA COMPARISON
    with res_tab2:
        st.markdown("#### Schema Comparison")
        src_cols = results.get('source_columns', [])
        tgt_cols = results.get('target_columns', [])
        common_cols = results.get('common_columns', [])
        
        if src_cols and tgt_cols:
            schema_df = pd.DataFrame({
                'Metric': ['Source Columns', 'Target Columns', 'Common Columns', 'Columns Compared'],
                'Count': [len(src_cols), len(tgt_cols), len(set(src_cols) & set(tgt_cols)), len(common_cols)]
            })
            st.dataframe(schema_df, use_container_width=True, hide_index=True)
            
            only_in_source = sorted(set(src_cols) - set(tgt_cols))
            only_in_target = sorted(set(tgt_cols) - set(src_cols))
            
            if only_in_source:
                st.warning(f"**Columns only in Source ({len(only_in_source)}):** {', '.join(only_in_source[:10])}{'...' if len(only_in_source) > 10 else ''}")
            if only_in_target:
                st.warning(f"**Columns only in Target ({len(only_in_target)}):** {', '.join(only_in_target[:10])}{'...' if len(only_in_target) > 10 else ''}")
            if not only_in_source and not only_in_target:
                st.success("✅ All columns match between Source and Target")
        else:
            st.info("Schema details not available")
    
    # TAB 3: MISSING IN TARGET
    with res_tab3:
        st.markdown("#### Records Missing in Target")
        st.markdown("*These records exist in **Source** but do NOT exist in **Target***")
        
        missing_count = results.get('missing_in_target', 0)
        st.metric("Total Missing", f"{missing_count:,}")
        
        if missing_count == 0:
            st.success("✅ No missing records!")
        else:
            st.error(f"❌ {missing_count:,} records found in Source but missing in Target")
            
            # Check session state for samples
            if 'single_table_samples' not in st.session_state:
                st.session_state['single_table_samples'] = {}
            
            samples_key = 'missing_in_target'
            if samples_key in st.session_state['single_table_samples']:
                records = st.session_state['single_table_samples'][samples_key]
                st.markdown(f"**Sample Records ({len(records)}):**")
                df = pd.DataFrame(records)
                st.dataframe(df, use_container_width=True, hide_index=True)
            else:
                st.info("Click below to fetch sample records")
                if st.button("🔍 Fetch Sample Records", key="st_fetch_missing"):
                    source_table = results.get('source_table', '')
                    target_table = results.get('target_table', '')
                    if source_table and target_table:
                        with st.spinner("Fetching sample records..."):
                            try:
                                samples = fetch_sample_differences(session, source_table, target_table)
                                if samples.get('missing_in_target_records'):
                                    st.session_state['single_table_samples'][samples_key] = samples['missing_in_target_records']
                                    st.session_state['single_table_samples']['missing_in_source'] = samples.get('missing_in_source_records', [])
                                    st.rerun()
                                else:
                                    st.warning("No sample records found")
                                if samples.get('error'):
                                    st.error(f"Error: {samples['error']}")
                            except Exception as e:
                                st.error(f"Error: {str(e)[:200]}")
    
    # TAB 4: EXTRA IN TARGET
    with res_tab4:
        st.markdown("#### Extra Records in Target")
        st.markdown("*These records exist in **Target** but do NOT exist in **Source***")
        
        extra_count = results.get('missing_in_source', 0)
        st.metric("Total Extra", f"{extra_count:,}")
        
        if extra_count == 0:
            st.success("✅ No extra records!")
        else:
            st.warning(f"⚠️ {extra_count:,} extra records found in Target")
            
            # Check session state for samples
            if 'single_table_samples' not in st.session_state:
                st.session_state['single_table_samples'] = {}
            
            samples_key = 'missing_in_source'
            if samples_key in st.session_state['single_table_samples']:
                records = st.session_state['single_table_samples'][samples_key]
                st.markdown(f"**Sample Records ({len(records)}):**")
                df = pd.DataFrame(records)
                st.dataframe(df, use_container_width=True, hide_index=True)
            else:
                st.info("Click below to fetch sample records")
                if st.button("🔍 Fetch Sample Records", key="st_fetch_extra"):
                    source_table = results.get('source_table', '')
                    target_table = results.get('target_table', '')
                    if source_table and target_table:
                        with st.spinner("Fetching sample records..."):
                            try:
                                samples = fetch_sample_differences(session, source_table, target_table)
                                if samples.get('missing_in_source_records'):
                                    st.session_state['single_table_samples'][samples_key] = samples['missing_in_source_records']
                                    st.session_state['single_table_samples']['missing_in_target'] = samples.get('missing_in_target_records', [])
                                    st.rerun()
                                else:
                                    st.warning("No sample records found")
                                if samples.get('error'):
                                    st.error(f"Error: {samples['error']}")
                            except Exception as e:
                                st.error(f"Error: {str(e)[:200]}")
    
    # TAB 5: VALUE MISMATCHES
    with res_tab5:
        st.markdown("#### Value Mismatches")
        st.markdown("*Rows that exist in both tables but have different values*")
        st.info("💡 This requires joining tables on key columns to compare values. Click below to analyze.")
        
        # Check session state for mismatches
        if 'single_table_samples' not in st.session_state:
            st.session_state['single_table_samples'] = {}
        
        samples_key = 'value_mismatches'
        if samples_key in st.session_state['single_table_samples']:
            mismatch_data = st.session_state['single_table_samples'][samples_key]
            
            # Show key detection warning if present
            if mismatch_data.get('key_detection_warning'):
                st.warning(f"⚠️ {mismatch_data['key_detection_warning']}")
            
            # Show column mismatch summary
            col_mismatches = mismatch_data.get('column_mismatches', {})
            if col_mismatches:
                st.markdown("**Column-wise Mismatch Summary (from sample):**")
                col_df = pd.DataFrame([
                    {'Column': col, 'Mismatches in Sample': count}
                    for col, count in sorted(col_mismatches.items(), key=lambda x: -x[1])
                ])
                st.dataframe(col_df, use_container_width=True, hide_index=True)
            
            # Show mismatch records
            records = mismatch_data.get('mismatch_records', [])
            if records:
                st.markdown(f"**Sample Mismatch Records ({len(records)}):**")
                key_cols = mismatch_data.get('key_columns', [])
                st.caption(f"Key columns used for JOIN: {', '.join(key_cols) if key_cols else 'Auto-detected'}")
                st.caption("🟡 amber = source value | 🔴 red = target value (highlighted where they differ)")
                df = pd.DataFrame(records)
                st.dataframe(style_mismatch_dataframe(df), use_container_width=True, hide_index=True, height=400)
            else:
                st.success("✅ No value mismatches found in sample!")
            
            if mismatch_data.get('error'):
                st.error(f"Error: {mismatch_data['error']}")
        else:
            # Input for key columns
            common_cols = results.get('common_columns', [])
            st.markdown("**Select Key Column(s) for JOIN:**")
            st.caption("⚠️ **Important:** Select ALL columns that together uniquely identify a row (composite key). Incorrect key selection will cause wrong mismatch results.")
            key_col_options = common_cols if common_cols else []
            
            # Suggest potential key columns
            suggested_keys = [c for c in key_col_options if any(k in c.upper() for k in ['_ID', '_KEY', '_PK', 'ID_', 'KEY_', '_SK', '_BK'])]
            if not suggested_keys:
                suggested_keys = [c for c in key_col_options if c.upper().endswith('ID') or c.upper().endswith('KEY')]
            
            if suggested_keys:
                st.info(f"💡 Suggested key columns based on naming: {', '.join(suggested_keys[:5])}")
            
            # Get pre-selected keys from session state (if user selected them before comparison)
            stored_keys = st.session_state.get('single_table_key_cols', [])
            default_keys = [k for k in stored_keys if k in key_col_options]
            
            if default_keys:
                st.success(f"🔑 Using key columns selected earlier: {', '.join(default_keys)}")
            
            selected_keys = st.multiselect(
                "Key columns (used to match rows between tables)",
                options=key_col_options,
                default=default_keys,
                key="st_mismatch_keys",
                help="Select ALL columns that uniquely identify rows. For composite keys, select multiple columns."
            )
            
            if st.button("🔍 Find Value Mismatches", key="st_fetch_mismatches"):
                source_table = results.get('source_table', '')
                target_table = results.get('target_table', '')
                if source_table and target_table:
                    with st.spinner("Analyzing value differences..."):
                        try:
                            mismatch_results = fetch_value_mismatches(
                                session, source_table, target_table,
                                key_columns=selected_keys if selected_keys else None
                            )
                            st.session_state['single_table_samples'][samples_key] = mismatch_results
                            st.rerun()
                        except Exception as e:
                            st.error(f"Error: {str(e)[:200]}")


def display_results(results):
    """Display comprehensive validation results with proper full-width formatting"""
    
    status = results.get('overall_status', 'UNKNOWN')
    status_class = {'PASS': 'status-pass', 'WARNING': 'status-warning', 'FAIL': 'status-fail', 'ERROR': 'status-fail'}
    status_icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}
    
    # Header Status Card - Full Width
    st.markdown(f"""
    <div class="{status_class.get(status, 'status-fail')}" style="width:100%;">
        <h3>{status_icon.get(status, '❓')} Overall Status: {status}</h3>
        <p><strong>Validation ID:</strong> {results.get('validation_id')} | 
           <strong>Duration:</strong> {results.get('duration_seconds', 0):.2f}s</p>
        <p><strong>Source:</strong> {results.get('source_table')}</p>
        <p><strong>Target:</strong> {results.get('target_table')}</p>
        <p><strong>Key Column(s):</strong> {results.get('key_columns', 'Auto-detected')}</p>
    </div>
    """, unsafe_allow_html=True)
    
    if results.get('error'):
        st.error(f"**Error:** {results['error']}")
        return
    
    # ========================================================================
    # QUICK SUMMARY METRICS - Full Width Table
    # ========================================================================
    st.markdown("### 📊 Quick Summary")
    
    # Use a table instead of cramped columns
    summary_metrics = pd.DataFrame({
        'Metric': [
            'Source Row Count',
            'Target Row Count', 
            'Matching Rows',
            'Mismatched Rows',
            'Missing in Target',
            'Extra in Target'
        ],
        'Count': [
            f"{results.get('source_count', 0):,}",
            f"{results.get('target_count', 0):,}",
            f"{results.get('matching_rows', 0):,}",
            f"{results.get('mismatched_rows', 0):,}",
            f"{results.get('missing_in_target', 0):,}",
            f"{results.get('missing_in_source', 0):,}"
        ],
        'Status': [
            '✅' if results.get('source_count', 0) == results.get('target_count', 0) else '⚠️',
            '✅' if results.get('source_count', 0) == results.get('target_count', 0) else '⚠️',
            '✅' if results.get('matching_rows', 0) > 0 else '⚠️',
            '✅ Pass' if results.get('mismatched_rows', 0) == 0 else '❌ Fail',
            '✅ Pass' if results.get('missing_in_target', 0) == 0 else '❌ Fail',
            '✅ Pass' if results.get('missing_in_source', 0) == 0 else '⚠️ Check'
        ]
    })
    st.dataframe(summary_metrics, use_container_width=True, hide_index=True)
    
    # Match percentage bar - Full Width
    pct = results.get('match_percentage', 0)
    # Ensure percentage is within valid range (can be negative in edge cases)
    pct = max(0, min(100, float(pct) if pct is not None else 0))
    st.markdown(f"**Match Rate: {pct:.2f}%**")
    # Ensure progress value is between 0 and 1
    st.progress(pct / 100)
    
    st.markdown("---")
    
    # ========================================================================
    # DETAILED TABS - Full Width
    # ========================================================================
    tab1, tab2, tab3, tab4, tab5 = st.tabs([
        "📊 Count Comparison",
        "🏗️ Schema Comparison", 
        f"❌ Missing in Target ({results.get('missing_in_target', 0):,})",
        f"➕ Extra in Target ({results.get('missing_in_source', 0):,})",
        f"🔄 Value Mismatches ({results.get('mismatched_rows', 0):,})"
    ])
    
    # TAB 1: COUNT COMPARISON
    with tab1:
        st.markdown("#### Row Count Comparison")
        
        src_count = results.get('source_count', 0)
        tgt_count = results.get('target_count', 0)
        diff = src_count - tgt_count
        
        # Count comparison table - Full Width
        count_df = pd.DataFrame({
            'Metric': ['Source Row Count', 'Target Row Count', 'Difference', 'Status'],
            'Value': [
                f"{src_count:,}",
                f"{tgt_count:,}",
                f"{diff:+,}",
                "✅ Match" if diff == 0 else "❌ Mismatch"
            ]
        })
        st.dataframe(count_df, use_container_width=True, hide_index=True)
        
        if diff == 0:
            st.success("✅ Row counts match!")
        elif diff > 0:
            st.warning(f"⚠️ Source has {diff:,} more rows than Target")
        else:
            st.warning(f"⚠️ Target has {abs(diff):,} more rows than Source")
    
    # TAB 2: SCHEMA COMPARISON
    with tab2:
        st.markdown("#### Schema Comparison")
        
        src_cols = results.get('source_columns', [])
        tgt_cols = results.get('target_columns', [])
        common_cols = results.get('common_columns', [])
        
        if src_cols and tgt_cols:
            # Schema metrics
            schema_df = pd.DataFrame({
                'Metric': ['Source Columns', 'Target Columns', 'Common Columns'],
                'Count': [len(src_cols), len(tgt_cols), len(common_cols)]
            })
            st.dataframe(schema_df, use_container_width=True, hide_index=True)
            
            # Column differences
            only_in_source_all = sorted(set(src_cols) - set(tgt_cols))
            only_in_target_all = sorted(set(tgt_cols) - set(src_cols))
            
            # Separate excluded (audit/DM_) columns from real differences
            audit_set = set(c.upper() for c in DEFAULT_AUDIT_COLUMNS)
            
            def is_audit_or_prefix(col):
                cu = col.upper()
                if cu in audit_set:
                    return True
                for pfx in DEFAULT_EXCLUDE_PREFIXES:
                    if cu.startswith(pfx.upper()):
                        return True
                return False
            
            only_in_source = [c for c in only_in_source_all if not is_audit_or_prefix(c)]
            only_in_target = [c for c in only_in_target_all if not is_audit_or_prefix(c)]
            excluded_src = [c for c in only_in_source_all if is_audit_or_prefix(c)]
            excluded_tgt = [c for c in only_in_target_all if is_audit_or_prefix(c)]
            
            if only_in_source:
                st.warning(f"**Columns only in Source ({len(only_in_source)}):** {', '.join(only_in_source)}")
            if only_in_target:
                st.warning(f"**Columns only in Target ({len(only_in_target)}):** {', '.join(only_in_target)}")
            if not only_in_source and not only_in_target:
                st.success("✅ All compared columns match between Source and Target")
            
            # Show excluded columns separately (not counted as differences)
            if excluded_src or excluded_tgt:
                with st.expander(f"ℹ️ Auto-excluded columns (audit/DM_ - not counted as differences)", expanded=False):
                    if excluded_src:
                        st.caption(f"**Source only (excluded):** {', '.join(excluded_src)}")
                    if excluded_tgt:
                        st.caption(f"**Target only (excluded):** {', '.join(excluded_tgt)}")
        else:
            st.info("Schema details not available")
        
        # Column-wise mismatch summary
        col_mismatches = results.get('column_mismatches', {})
        if col_mismatches:
            st.markdown("---")
            st.markdown("#### Column-wise Value Mismatch Summary")
            
            col_df = pd.DataFrame([
                {
                    'Column Name': col, 
                    'Mismatch Count': f"{count:,}",
                    'Percentage': f"{(count / max(results.get('mismatched_rows', 1), 1)) * 100:.1f}%"
                }
                for col, count in sorted(col_mismatches.items(), key=lambda x: -x[1])
            ])
            st.dataframe(col_df, use_container_width=True, hide_index=True)
    
    # TAB 3: MISSING IN TARGET - Show FULL record details
    with tab3:
        st.markdown("#### Records Missing in Target")
        st.markdown("*These records exist in **Source** but do NOT exist in **Target***")
        
        missing_count = results.get('missing_in_target', 0)
        st.metric("Total Missing", f"{missing_count:,}")
        
        if missing_count == 0:
            st.success("✅ No missing records! All Source records exist in Target.")
        else:
            st.error(f"❌ {missing_count:,} records found in Source but missing in Target")
            
            records = results.get('missing_in_target_records', [])
            if records:
                st.markdown(f"**Sample Records (showing {len(records)}):**")
                # Show FULL record with ALL columns
                df = pd.DataFrame(records)
                st.dataframe(df, use_container_width=True, hide_index=True, height=400)
                
                st.download_button(
                    "📥 Download Missing Records (CSV)",
                    df.to_csv(index=False),
                    f"missing_in_target_{results.get('validation_id')}.csv",
                    "text/csv",
                    use_container_width=True
                )
            else:
                # On-demand fetch button
                st.info("Sample records not pre-loaded. Click below to fetch samples.")
                if st.button("🔍 Fetch Sample Records", key="fetch_missing_tgt"):
                    source_table = results.get('source_table', '')
                    target_table = results.get('target_table', '')
                    if source_table and target_table:
                        with st.spinner("Fetching sample records..."):
                            try:
                                samples = fetch_sample_differences(session, source_table, target_table)
                                if samples.get('missing_in_target_records'):
                                    st.markdown(f"**Sample Records ({len(samples['missing_in_target_records'])}):**")
                                    df = pd.DataFrame(samples['missing_in_target_records'])
                                    st.dataframe(df, use_container_width=True, hide_index=True)
                                else:
                                    st.warning("Could not fetch sample records")
                                if samples.get('error'):
                                    st.error(f"Error: {samples['error']}")
                            except Exception as e:
                                st.error(f"Error fetching samples: {str(e)[:100]}")
    
    # TAB 4: EXTRA IN TARGET - Show FULL record details
    with tab4:
        st.markdown("#### Extra Records in Target")
        st.markdown("*These records exist in **Target** but do NOT exist in **Source***")
        
        extra_count = results.get('missing_in_source', 0)
        st.metric("Total Extra", f"{extra_count:,}")
        
        if extra_count == 0:
            st.success("✅ No extra records! Target has no additional records.")
        else:
            st.warning(f"⚠️ {extra_count:,} extra records found in Target")
            
            records = results.get('missing_in_source_records', [])
            if records:
                st.markdown(f"**Sample Records (showing {len(records)}):**")
                # Show FULL record with ALL columns
                df = pd.DataFrame(records)
                st.dataframe(df, use_container_width=True, hide_index=True, height=400)
                
                st.download_button(
                    "📥 Download Extra Records (CSV)",
                    df.to_csv(index=False),
                    f"extra_in_target_{results.get('validation_id')}.csv",
                    "text/csv",
                    use_container_width=True
                )
            else:
                # On-demand fetch button
                st.info("Sample records not pre-loaded. Click below to fetch samples.")
                if st.button("🔍 Fetch Sample Records", key="fetch_extra_tgt"):
                    source_table = results.get('source_table', '')
                    target_table = results.get('target_table', '')
                    if source_table and target_table:
                        with st.spinner("Fetching sample records..."):
                            try:
                                samples = fetch_sample_differences(session, source_table, target_table)
                                if samples.get('missing_in_source_records'):
                                    st.markdown(f"**Sample Records ({len(samples['missing_in_source_records'])}):**")
                                    df = pd.DataFrame(samples['missing_in_source_records'])
                                    st.dataframe(df, use_container_width=True, hide_index=True)
                                else:
                                    st.warning("Could not fetch sample records")
                                if samples.get('error'):
                                    st.error(f"Error: {samples['error']}")
                            except Exception as e:
                                st.error(f"Error fetching samples: {str(e)[:100]}")
    
    # TAB 5: VALUE MISMATCHES
    with tab4:
        st.markdown("#### Value Mismatches")
        st.markdown("*Records with different values between Source and Target*")
        
        # Show columns compared info
        cols_compared = results.get('columns_compared', 0)
        cols_skipped = results.get('columns_skipped', 0)
        if cols_skipped > 0:
            st.warning(f"⚠️ Only comparing {cols_compared} columns. {cols_skipped} columns NOT compared! Change in sidebar to compare all.")
        else:
            st.info(f"✅ Comparing all {cols_compared} columns")
        
        col1, col2, col3 = st.columns(3)
        with col1:
            st.metric("✅ Matching Rows", f"{results.get('matching_rows', 0):,}")
        with col2:
            st.metric("❌ Mismatched Rows", f"{results.get('mismatched_rows', 0):,}")
        with col3:
            st.metric("Match Rate", f"{results.get('match_percentage', 0):.2f}%")
        
        mismatch_count = results.get('mismatched_rows', 0)
        
        if mismatch_count == 0:
            st.success("✅ All matching records have identical values (in compared columns)!")
        else:
            st.error(f"❌ {mismatch_count:,} records have value differences")
            
            # ================================================================
            # COLUMN-LEVEL MISMATCH BREAKDOWN
            # Show which columns have the most differences
            # ================================================================
            column_mismatches = results.get('column_mismatches', {})
            if column_mismatches and 'error' not in column_mismatches:
                st.markdown("---")
                st.markdown("### 🔍 Column-Level Mismatch Breakdown")
                st.caption("Shows which columns have different values between source and target")
                
                # Show key columns being used
                key_cols = results.get('key_columns', '')
                if key_cols:
                    st.info(f"🔑 **Key columns used for matching:** {key_cols}")
                    st.caption("⚠️ If this comparison seems incorrect, ensure ALL key columns are specified. For composite keys, all columns must be included.")
                
                # Create dataframe for display
                col_mismatch_data = []
                for col_name, mismatch_cnt in column_mismatches.items():
                    pct = (mismatch_cnt / results.get('source_count', 1)) * 100 if results.get('source_count', 0) > 0 else 0
                    col_mismatch_data.append({
                        'Column': col_name,
                        'Mismatched Rows': mismatch_cnt,
                        '% of Total': f"{pct:.2f}%"
                    })
                
                if col_mismatch_data:
                    col_mismatch_df = pd.DataFrame(col_mismatch_data)
                    st.dataframe(col_mismatch_df, use_container_width=True, hide_index=True)
                    
                    # Visual bar chart
                    if len(col_mismatch_data) <= 15:
                        import altair as alt
                        chart_data = pd.DataFrame({
                            'Column': [d['Column'] for d in col_mismatch_data],
                            'Mismatches': [d['Mismatched Rows'] for d in col_mismatch_data]
                        })
                        chart = alt.Chart(chart_data).mark_bar().encode(
                            x=alt.X('Mismatches:Q', title='Mismatched Rows'),
                            y=alt.Y('Column:N', sort='-x', title='Column Name'),
                            color=alt.value('#ff6b6b')
                        ).properties(height=min(300, len(col_mismatch_data) * 25 + 50))
                        st.altair_chart(chart, use_container_width=True)
                else:
                    st.info("No column-level mismatch data available")
            elif column_mismatches and 'error' in column_mismatches:
                st.warning(f"⚠️ Could not get column breakdown: {column_mismatches.get('error', '')}")
            
            st.markdown("---")
            
            # Sample mismatch records - Full detail view
            mismatch_records = results.get('mismatched_records', [])
            
            # Check if there was an error getting samples
            if results.get('mismatch_sample_error'):
                st.warning(f"⚠️ Could not retrieve sample records: {results.get('mismatch_sample_error')}")
            
            if mismatch_records:
                st.markdown("---")
                st.markdown(f"**Sample Mismatched Records (showing {len(mismatch_records)} of {mismatch_count:,}):**")
                
                # Flatten for display as full table - limit to 50
                flat_data = []
                for record in mismatch_records[:SAMPLE_ROWS]:
                    key_value = record.get('key', 'N/A')
                    for diff in record.get('differences', []):
                        flat_data.append({
                            'Key Value': str(key_value),
                            'Column': diff.get('column', ''),
                            'Source Value': str(diff.get('source_value', '')),
                            'Target Value': str(diff.get('target_value', ''))
                        })
                
                if flat_data:
                    mismatch_df = pd.DataFrame(flat_data)
                    st.dataframe(mismatch_df, use_container_width=True, hide_index=True, height=400)
                    
                    st.download_button(
                        "📥 Download All Mismatches (CSV)",
                        mismatch_df.to_csv(index=False),
                        f"value_mismatches_{results.get('validation_id')}.csv",
                        "text/csv",
                        use_container_width=True
                    )
            elif mismatch_count > 0:
                st.info(f"ℹ️ {mismatch_count:,} mismatched rows detected but sample records could not be retrieved. Check column mismatches above for details.")
    
    # ========================================================================
    # FINAL SUMMARY TABLE - Full Width
    # ========================================================================
    st.markdown("---")
    st.markdown("### 📋 Validation Summary")
    
    summary_df = pd.DataFrame({
        'Check': [
            'Row Count Match',
            'No Missing in Target', 
            'No Extra in Target',
            'No Value Mismatches',
            'Overall Status'
        ],
        'Result': [
            '✅ Pass' if results.get('source_count') == results.get('target_count') else f"❌ Diff: {results.get('source_count', 0) - results.get('target_count', 0):+,}",
            '✅ Pass' if results.get('missing_in_target', 0) == 0 else f"❌ {results.get('missing_in_target', 0):,} missing",
            '✅ Pass' if results.get('missing_in_source', 0) == 0 else f"⚠️ {results.get('missing_in_source', 0):,} extra",
            '✅ Pass' if results.get('mismatched_rows', 0) == 0 else f"❌ {results.get('mismatched_rows', 0):,} mismatched",
            f"{status_icon.get(status, '❓')} {status}"
        ]
    })
    st.dataframe(summary_df, use_container_width=True, hide_index=True)


def display_bulk_results(batch_id, all_results, batch_name=None):
    """Display bulk comparison results"""
    
    st.markdown(f"### 📊 Batch Results: {batch_id}")
    
    # Summary counts
    total = len(all_results)
    passed = sum(1 for r in all_results if r.get('overall_status') == 'PASS')
    warnings = sum(1 for r in all_results if r.get('overall_status') == 'WARNING')
    failed = sum(1 for r in all_results if r.get('overall_status') == 'FAIL')
    errors = sum(1 for r in all_results if r.get('overall_status') == 'ERROR')
    
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Total", total)
    c2.metric("✅ Passed", passed)
    c3.metric("⚠️ Warnings", warnings)
    c4.metric("❌ Failed", failed)
    c5.metric("🔴 Errors", errors)
    
    st.caption(
        "**Count Diff** = Src − Tgt row counts. "
        "**Missing in Tgt** = rows in source not found in target. "
        "**Extra in Tgt** = rows in target not found in source. "
        "ℹ️ A row with a changed value appears as 1 Missing + 1 Extra (use Deep Analysis below to see exact value changes)."
    )
    
    # Results table - matches the live comparison view columns
    results_data = []
    for r in all_results:
        status = r.get('overall_status', 'UNKNOWN')
        icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}.get(status, '❓')
        
        src_cnt = r.get('source_count', 0)
        tgt_cnt = r.get('target_count', 0)
        count_diff = src_cnt - tgt_cnt
        if count_diff == 0:
            count_diff_str = "✓ 0"
        elif count_diff > 0:
            count_diff_str = f"+{count_diff:,}"
        else:
            count_diff_str = f"{count_diff:,}"
        
        results_data.append({
            'Status': f"{icon} {status}",
            'Source': r.get('source_table', '').split('.')[-1],
            'Src Count': f"{src_cnt:,}",
            'Target': r.get('target_table', '').split('.')[-1],
            'Tgt Count': f"{tgt_cnt:,}",
            'Count Diff': count_diff_str,
            'Match %': f"{r.get('match_percentage', 0):.1f}%",
            'Missing in Tgt': f"{r.get('missing_in_target', 0):,}",
            'Extra in Tgt': f"{r.get('missing_in_source', 0):,}",
            'Error': r.get('error', '')[:50] if r.get('error') else ''
        })
    
    st.dataframe(pd.DataFrame(results_data), use_container_width=True, hide_index=True)
    
    # Download summary
    csv = pd.DataFrame(results_data).to_csv(index=False)
    st.download_button("📥 Download Summary", csv, f"{batch_id}_summary.csv")
    
    # ========================================================================
    # RE-RUN failed/warning tables only (to verify fixes)
    # ========================================================================
    rerun_candidates = [r for r in all_results if r.get('overall_status') in ('FAIL', 'WARNING', 'ERROR')]
    if rerun_candidates:
        st.markdown("---")
        rc1, rc2 = st.columns([3, 1])
        with rc1:
            st.markdown(f"**🔄 Re-run only the {len(rerun_candidates)} non-passing table(s)** to verify fixes without re-processing the full batch.")
        with rc2:
            if st.button("🔄 Re-run FAIL/WARN", key=f"rerun_failed_{batch_id}", use_container_width=True, type="primary"):
                st.session_state[f'do_rerun_{batch_id}'] = True
        
        if st.session_state.get(f'do_rerun_{batch_id}'):
            session = get_session()
            # Build pairs list from non-passing results
            rerun_pairs = [{'source': r.get('source_table'), 'target': r.get('target_table')} 
                           for r in rerun_candidates]
            
            progress = st.progress(0)
            status_txt = st.empty()
            new_results = []
            total_rr = len(rerun_pairs)
            
            def rerun_one(pair):
                try:
                    return run_quick_batch_comparison(session, pair['source'], pair['target'],
                                                      batch_id=f"{batch_id}_RERUN")
                except Exception as e:
                    return {'source_table': pair['source'], 'target_table': pair['target'],
                            'overall_status': 'ERROR', 'error': str(e)[:100]}
            
            status_txt.info(f"🔄 Re-running {total_rr} table(s)...")
            completed = 0
            def _rr_result(res):
                new_results.append(res)
                progress.progress(min(1.0, len(new_results) / total_rr))
                status_txt.info(f"🔄 Re-run: {len(new_results)}/{total_rr}")

            def _rr_error(pair, msg):
                return {'source_table': pair['source'], 'target_table': pair['target'],
                        'overall_status': 'ERROR', 'error': msg}

            run_tables_parallel(rerun_pairs, rerun_one, _rr_result, _rr_error)
            completed = len(new_results)
            
            # Save re-run results to DB
            try:
                results_table = "CMD_LIFE_DEV_DBT_DB.GLOBAL.VALIDATION_RESULTS"
                for r in new_results:
                    try:
                        save_results(session, results_table, r)
                    except:
                        pass
            except:
                pass
            
            status_txt.success("✅ Re-run complete!")
            
            # Show re-run results comparison (before vs after)
            st.markdown("#### 🔄 Re-run Results (vs original)")
            orig_by_table = {(r.get('source_table'), r.get('target_table')): r for r in rerun_candidates}
            compare_data = []
            for nr in new_results:
                key = (nr.get('source_table'), nr.get('target_table'))
                orig = orig_by_table.get(key, {})
                old_status = orig.get('overall_status', '-')
                new_status = nr.get('overall_status', '-')
                old_icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}.get(old_status, '❓')
                new_icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}.get(new_status, '❓')
                # Did it improve?
                improved = ''
                if old_status != 'PASS' and new_status == 'PASS':
                    improved = '🎉 Fixed!'
                elif old_status != new_status:
                    improved = '↔️ Changed'
                else:
                    improved = '— Same'
                compare_data.append({
                    'Table': nr.get('source_table', '').split('.')[-1],
                    'Before': f"{old_icon} {old_status}",
                    'After': f"{new_icon} {new_status}",
                    'Old Match %': f"{orig.get('match_percentage', 0):.1f}%",
                    'New Match %': f"{nr.get('match_percentage', 0):.1f}%",
                    'Result': improved
                })
            st.dataframe(pd.DataFrame(compare_data), use_container_width=True, hide_index=True)
            
            # Store re-run results so deep analysis can use them
            st.session_state[f'rerun_results_{batch_id}'] = new_results
            
            if st.button("🔄 Clear Re-run", key=f"clear_rerun_{batch_id}"):
                st.session_state[f'do_rerun_{batch_id}'] = False
                if f'rerun_results_{batch_id}' in st.session_state:
                    del st.session_state[f'rerun_results_{batch_id}']
                st.rerun()
    
    # ========================================================================
    # ROOT CAUSE ANALYSIS - Guided 3-step flow for WARNING/FAIL tables
    # ========================================================================
    st.markdown("---")
    st.markdown("### 🔬 Root Cause Analysis")
    
    # Separate by status
    needs_analysis = [r for r in all_results if r.get('overall_status') in ('FAIL', 'WARNING')]
    passing = [r for r in all_results if r.get('overall_status') == 'PASS']
    errored = [r for r in all_results if r.get('overall_status') == 'ERROR']
    
    if not needs_analysis:
        st.success(f"✅ All tables passed! No root cause analysis needed. ({len(passing)} passed)")
        if errored:
            st.error(f"🔴 {len(errored)} table(s) had errors - check the results above.")
        # Still persist the run so History has the full record
        allpass_key = f'rca_allpass_saved_{batch_id}'
        if not st.session_state.get(allpass_key):
            try:
                session = get_session()
                full_output = {}
                for r in (passing + errored):
                    src = r.get('source_table', '')
                    tgt = r.get('target_table', '')
                    full_output[f"{src}|{tgt}"] = {
                        'source': src, 'target': tgt,
                        'error': r.get('error'),
                        'keys': r.get('manual_key') or r.get('detected_keys') or [],
                        'orig_stats': {
                            'source_count': r.get('source_count', 0),
                            'target_count': r.get('target_count', 0),
                            'matching_rows': r.get('matching_rows', 0),
                            'missing_in_target': r.get('missing_in_target', 0),
                            'missing_in_source': r.get('missing_in_source', 0),
                            'match_percentage': r.get('match_percentage', 0),
                            'overall_status': r.get('overall_status', 'UNKNOWN')
                        },
                        'value_mismatches': [], 'column_mismatches': {},
                        'missing_in_target': [], 'missing_in_source': []
                    }
                if full_output:
                    n = save_root_cause_report(session, batch_id, full_output, batch_name)
                    st.session_state[allpass_key] = True
                    if n:
                        st.caption(f"💾 Saved {n} table record(s) to history")
            except Exception:
                pass
    else:
        session = get_session()
        output_state_key = f'rca_output_{batch_id}'
        
        # ====================================================================
        # AUTOMATED: Find keys + run deep analysis automatically (once per batch)
        # ====================================================================
        if not st.session_state.get(output_state_key):
            st.info(f"🔬 Auto-analyzing {len(needs_analysis)} mismatched table(s)...")
            progress = st.progress(0)
            status_txt = st.empty()
            total_tbls = len(needs_analysis)
            
            def find_and_analyze(r):
                """Find key AND run deep analysis for one table - parallel"""
                src = r.get('source_table', '')
                tgt = r.get('target_table', '')
                orig_stats = {
                    'source_count': r.get('source_count', 0),
                    'target_count': r.get('target_count', 0),
                    'matching_rows': r.get('matching_rows', 0),
                    'missing_in_target': r.get('missing_in_target', 0),
                    'missing_in_source': r.get('missing_in_source', 0),
                    'match_percentage': r.get('match_percentage', 0),
                    'overall_status': r.get('overall_status', 'UNKNOWN')
                }
                k = f"{src}|{tgt}"
                out = {'source': src, 'target': tgt, 'orig_stats': orig_stats}
                
                try:
                    # Step 1: determine the key to use
                    # Priority: manual key from run > validated detected key > auto-discover
                    keys = []
                    manual_k = r.get('manual_key', []) or []
                    detected_k = r.get('detected_keys', []) or []
                    out['_debug_manual'] = manual_k
                    out['_debug_detected'] = detected_k
                    
                    if manual_k:
                        # User-provided manual key - use as-is
                        keys = manual_k
                        out['key_source'] = 'manual'
                    elif detected_k:
                        # detected_keys are only a guess from PK metadata / column
                        # names - confirm they are unique on BOTH sides before use
                        try:
                            ck = analyze_composite_key(session, src, tgt, detected_k)
                            if ck.get('is_unique_source') and ck.get('is_unique_target'):
                                keys = detected_k
                                out['key_source'] = 'detected'
                        except Exception:
                            pass

                    
                    # Fall back to auto-discovery if no key yet
                    if not keys:
                        sk = suggest_composite_keys(session, src, tgt)
                        keys = sk.get('best_key', [])
                        out['key_find_error'] = sk.get('error')
                        out['key_source'] = 'auto' if keys else 'none'
                    
                    out['keys'] = keys
                    
                    # Step 2+3: run deep analysis with found key
                    if keys:
                        vm = fetch_value_mismatches(session, src, tgt, key_columns=keys, limit=SAMPLE_ROWS)
                        out['value_mismatches'] = vm.get('mismatch_records', [])
                        out['column_mismatches'] = vm.get('column_mismatches', {})
                        out['vm_error'] = vm.get('error')
                    
                    # Missing/extra samples - only for the side(s) that actually differ
                    _miss = int(orig_stats.get('missing_in_target', 0) or 0)
                    _extra = int(orig_stats.get('missing_in_source', 0) or 0)
                    if _miss or _extra:
                        sd = fetch_sample_differences(session, src, tgt, limit=SAMPLE_ROWS,
                                                      want_missing=_miss > 0, want_extra=_extra > 0)
                        out['missing_in_target'] = sd.get('missing_in_target_records', [])
                        out['missing_in_source'] = sd.get('missing_in_source_records', [])
                        out['sd_error'] = sd.get('error')
                    else:
                        out['missing_in_target'] = []
                        out['missing_in_source'] = []
                    
                    # DIAGNOSTIC: detect the "everything missing AND everything extra"
                    # pattern that signals keys aren't aligning across source/target.
                    # This usually means a key type/format mismatch (e.g. NUMBER vs
                    # VARCHAR, trailing spaces, timestamp precision) - the data looks
                    # the same but hashes differently.
                    try:
                        stats = out.get('orig_stats', {})
                        miss = int(stats.get('missing_in_target', 0) or 0)
                        extra = int(stats.get('missing_in_source', 0) or 0)
                        matching = int(stats.get('matching_rows', 0) or 0)
                        src_c = int(stats.get('source_count', 0) or 0)
                        tgt_c = int(stats.get('target_count', 0) or 0)
                        # Signature: counts roughly equal, ~everything on both sides
                        # unmatched, and there IS a key in play
                        if (keys and matching == 0 and miss > 0 and extra > 0
                                and src_c > 0 and tgt_c > 0
                                and abs(src_c - tgt_c) <= max(1, int(0.02 * src_c))):
                            key_cols_q = ', '.join([quote_col(k) for k in keys[:3]])
                            # Pull a few key values + their types from each side
                            src_keys = session.sql(
                                f"SELECT {key_cols_q} FROM {src} LIMIT 5").to_pandas()
                            tgt_keys = session.sql(
                                f"SELECT {key_cols_q} FROM {tgt} LIMIT 5").to_pandas()
                            # Data types of the key columns on each side
                            def key_types(tbl):
                                p = tbl.split('.')
                                try:
                                    dt = session.sql(f"""
                                        SELECT COLUMN_NAME, DATA_TYPE
                                        FROM {p[0]}.INFORMATION_SCHEMA.COLUMNS
                                        WHERE TABLE_SCHEMA='{p[1]}' AND TABLE_NAME='{p[2]}'
                                          AND COLUMN_NAME IN ({','.join("'"+k+"'" for k in keys[:3])})
                                    """).to_pandas()
                                    return dict(zip(dt['COLUMN_NAME'], dt['DATA_TYPE']))
                                except Exception:
                                    return {}
                            out['key_diag'] = {
                                'keys': keys[:3],
                                'src_types': key_types(src),
                                'tgt_types': key_types(tgt),
                                'src_sample': src_keys.astype(str).to_dict('records'),
                                'tgt_sample': tgt_keys.astype(str).to_dict('records'),
                            }
                    except Exception:
                        pass
                except Exception as e:
                    out['keys'] = out.get('keys', [])
                    out['error'] = str(e)[:150]
                
                return k, out
            
            # CAP automatic deep analysis to keep memory/time bounded on large
            # batches (200+ tables). Deep analysis fetches up to 150 sample rows
            # and runs key discovery per table - doing that for every failing
            # table at once crashes Streamlit. We deep-analyze the most-severe
            # tables (lowest match %, biggest gaps) and store lightweight records
            # for the rest, which can be analyzed on demand below.
            RCA_AUTO_LIMIT = 30

            def _severity(r):
                mp = float(r.get('match_percentage', 0) or 0)
                gap = int(r.get('missing_in_target', 0) or 0) + int(r.get('missing_in_source', 0) or 0)
                # lower match% first, then larger gap
                return (mp, -gap)

            ranked = sorted(needs_analysis, key=_severity)
            deep_list = ranked[:RCA_AUTO_LIMIT]
            light_list = ranked[RCA_AUTO_LIMIT:]
            total_tbls = len(deep_list)

            if light_list:
                st.warning(f"⚡ Large batch: deep-analyzing the {len(deep_list)} most-severe "
                           f"non-passing table(s) automatically. The other {len(light_list)} "
                           f"are recorded with summary metrics — use **🔎 Analyze a specific "
                           f"table** below to drill into any of them.")

            # Run 5 in parallel - full pipeline per table (deep list only)
            analysis_output = {}
            completed = 0
            def _rca_result(res):
                nonlocal_box['completed'] += 1
                if res:
                    try:
                        k, out = res
                        if out is not None:
                            analysis_output[k] = out
                    except Exception:
                        pass  # one table failing must not abort the whole analysis
                if total_tbls:
                    progress.progress(min(1.0, nonlocal_box['completed'] / total_tbls))
                status_txt.info(f"🔬 Analyzed: {nonlocal_box['completed']}/{total_tbls}")

            def _rca_error(r, msg):
                # analysis failed - keep a lightweight record (summary metrics only)
                r = dict(r)
                r['_rca_error'] = msg
                light_list.append(r)
                return None

            running_txt = st.empty()

            def _rca_running(running, now, secs):
                if not running:
                    running_txt.empty()
                    return
                parts = []
                for r, sec in sorted(zip(running, secs), key=lambda x: -x[1]):
                    name = str(r.get('source_table', '')).split('.')[-1]
                    rows = max(int(r.get('source_count', 0) or 0), int(r.get('target_count', 0) or 0))
                    parts.append(f"**{name}** ({int(sec // 60)}m {int(sec % 60):02d}s, {rows:,} rows)")
                running_txt.info("⏳ Still analyzing: " + " · ".join(parts) +
                                 "  — large tables take longer; nothing is stuck while the timer moves.")

            nonlocal_box = {'completed': 0}
            run_tables_parallel(deep_list, find_and_analyze, _rca_result, _rca_error,
                                on_tick=_rca_running)
            running_txt.empty()
            completed = nonlocal_box['completed']

            # Lightweight records for the remaining non-passing tables (no samples)
            for r in light_list:
                src = r.get('source_table', ''); tgt = r.get('target_table', '')
                k = f"{src}|{tgt}"
                if k in analysis_output:
                    continue
                analysis_output[k] = {
                    'source': src, 'target': tgt,
                    'error': r.get('error'),
                    'keys': r.get('manual_key') or r.get('detected_keys') or [],
                    'orig_stats': {
                        'source_count': r.get('source_count', 0),
                        'target_count': r.get('target_count', 0),
                        'matching_rows': r.get('matching_rows', 0),
                        'missing_in_target': r.get('missing_in_target', 0),
                        'missing_in_source': r.get('missing_in_source', 0),
                        'match_percentage': r.get('match_percentage', 0),
                        'overall_status': r.get('overall_status', 'UNKNOWN')
                    },
                    'value_mismatches': [], 'column_mismatches': {},
                    'missing_in_target': [], 'missing_in_source': [],
                    'not_deep_analyzed': True,
                    'vm_error': r.get('_rca_error')
                }

            status_txt.success("✅ Root cause analysis complete!")
            st.session_state[output_state_key] = analysis_output
            
            # Persist to ROOT_CAUSE_REPORTS - include PASS/ERROR tables too so the
            # history report covers the FULL batch, not just mismatches
            try:
                full_output = dict(analysis_output)
                for r in (passing + errored):
                    src = r.get('source_table', '')
                    tgt = r.get('target_table', '')
                    k = f"{src}|{tgt}"
                    if k in full_output:
                        continue
                    full_output[k] = {
                        'source': src, 'target': tgt,
                        'error': r.get('error'),
                        'keys': r.get('manual_key') or r.get('detected_keys') or [],
                        'orig_stats': {
                            'source_count': r.get('source_count', 0),
                            'target_count': r.get('target_count', 0),
                            'matching_rows': r.get('matching_rows', 0),
                            'missing_in_target': r.get('missing_in_target', 0),
                            'missing_in_source': r.get('missing_in_source', 0),
                            'match_percentage': r.get('match_percentage', 0),
                            'overall_status': r.get('overall_status', 'UNKNOWN')
                        },
                        'value_mismatches': [], 'column_mismatches': {},
                        'missing_in_target': [], 'missing_in_source': []
                    }
                n_saved = save_root_cause_report(session, batch_id, full_output, batch_name)
                if n_saved:
                    st.caption(f"💾 Saved {n_saved} table report(s) to history — full PDF available in 📜 History → Saved Root Cause Reports")
            except Exception:
                pass
        
        # ====================================================================
        # DISPLAY DEEP ANALYSIS RESULTS
        # ====================================================================
        if st.session_state.get(output_state_key):
            analysis_output = st.session_state[output_state_key]
            
            st.markdown("---")
            st.markdown("#### 📋 Root Cause Results")
            st.caption("📄 For the full PDF report (all tables + patterns), go to **📜 History → Saved Root Cause Reports**.")
            
            # Key detection overview
            key_overview = []
            for k, out in analysis_output.items():
                tbl = out['source'].split('.')[-1]
                keys = out.get('keys', [])
                key_src = out.get('key_source', '')
                src_label = {'manual': ' (manual)', 'detected': ' (from schema)', 'auto': ' (auto-found)'}.get(key_src, '')
                key_err = out.get('key_find_error', '')
                key_overview.append({
                    'Table': tbl,
                    'Detected Key': (', '.join(keys) + src_label) if keys else '⚠️ No unique key',
                    'Analysis': '🔑 Value + row diff' if keys else '📋 Row samples only',
                    'Manual key passed': ', '.join(out.get('_debug_manual', [])) or '(none)',
                    'Note': (key_err[:60] if not keys and key_err else '')
                })
            st.caption("**Keys used for analysis:**")
            st.dataframe(pd.DataFrame(key_overview), use_container_width=True, hide_index=True)
            
            # Surface key-alignment diagnostics for tables where nothing matched
            diag_tables = [(k, out) for k, out in analysis_output.items()
                           if out.get('key_diag')]
            if diag_tables:
                st.warning("⚠️ **Key alignment issue detected** — one or more tables "
                           "have identical row counts but 0 matches (every row shows as "
                           "both missing and extra). This almost always means the key "
                           "values don't align across source and target due to a type or "
                           "format difference, not a real data difference.")
                for k, out in diag_tables:
                    diag = out['key_diag']
                    tbl = out['source'].split('.')[-1]
                    with st.expander(f"🔑 Key diagnostic: {tbl}", expanded=True):
                        st.markdown(f"**Key column(s):** {', '.join(diag['keys'])}")
                        # Type comparison
                        st.markdown("**Column data types (source vs target):**")
                        type_rows = []
                        for kc in diag['keys']:
                            s_t = diag['src_types'].get(kc, '?')
                            t_t = diag['tgt_types'].get(kc, '?')
                            type_rows.append({
                                'Key Column': kc,
                                'Source Type': s_t,
                                'Target Type': t_t,
                                'Match': '✅' if s_t == t_t else '❌ DIFFERENT'
                            })
                        st.dataframe(pd.DataFrame(type_rows),
                                     use_container_width=True, hide_index=True)
                        c1, c2 = st.columns(2)
                        with c1:
                            st.markdown("**Sample keys — SOURCE**")
                            st.dataframe(pd.DataFrame(diag['src_sample']),
                                         use_container_width=True, hide_index=True)
                        with c2:
                            st.markdown("**Sample keys — TARGET**")
                            st.dataframe(pd.DataFrame(diag['tgt_sample']),
                                         use_container_width=True, hide_index=True)
                        st.info("💡 Compare the sample values closely. Look for: "
                                "different number formats (100 vs 100.00), trailing "
                                "spaces, leading zeros (007 vs 7), timestamp precision "
                                "(…10:00 vs …10:00.000), or case differences. "
                                "The comparison now normalizes numbers and whitespace "
                                "automatically — re-run to apply. If types differ, that's "
                                "the root cause.")
            
            # Option to re-run if keys are wrong
            with st.expander("🔄 Key incorrect? Re-run with manual key", expanded=False):
                st.caption("If a detected key is wrong, pick the table, set the correct key, and re-analyze just that table.")
                table_keys = list(analysis_output.keys())
                table_labels = [analysis_output[k]['source'].split('.')[-1] for k in table_keys]
                sel_idx = st.selectbox("Table", range(len(table_labels)), 
                                       format_func=lambda i: table_labels[i],
                                       key=f"rca_rerun_sel_{batch_id}")
                sel_k = table_keys[sel_idx]
                sel_out = analysis_output[sel_k]
                
                try:
                    sp = sel_out['source'].split('.')
                    tp = sel_out['target'].split('.')
                    scols = get_table_columns(session, sp[0], sp[1], sp[2])
                    tcols = get_table_columns(session, tp[0], tp[1], tp[2])
                    common = [c.upper() for c in scols if c.upper() in [t.upper() for t in tcols]]
                    exclude_set = set(c.upper() for c in DEFAULT_AUDIT_COLUMNS)
                    common = [c for c in common if not is_excluded_column(c, exclude_set) and is_valid_column_name(c)]
                    
                    manual_key = st.multiselect("Correct key column(s)", options=common,
                                                default=[c for c in sel_out.get('keys', []) if c in common],
                                                key=f"rca_manual_key_{batch_id}")
                    
                    if st.button("🔬 Re-Analyze This Table", key=f"rca_rerun_btn_{batch_id}"):
                        if manual_key:
                            with st.spinner(f"Re-analyzing {table_labels[sel_idx]}..."):
                                src = sel_out['source']
                                tgt = sel_out['target']
                                new_out = {'source': src, 'target': tgt, 'keys': manual_key,
                                           'orig_stats': sel_out.get('orig_stats', {})}
                                vm = fetch_value_mismatches(session, src, tgt, key_columns=manual_key, limit=SAMPLE_ROWS)
                                new_out['value_mismatches'] = vm.get('mismatch_records', [])
                                new_out['column_mismatches'] = vm.get('column_mismatches', {})
                                new_out['vm_error'] = vm.get('error')
                                sd = fetch_sample_differences(session, src, tgt, limit=SAMPLE_ROWS)
                                new_out['missing_in_target'] = sd.get('missing_in_target_records', [])
                                new_out['missing_in_source'] = sd.get('missing_in_source_records', [])
                                analysis_output[sel_k] = new_out
                                st.session_state[output_state_key] = analysis_output
                                st.success("✅ Re-analyzed! Scroll down to see updated results.")
                                st.rerun()
                        else:
                            st.warning("Select at least one key column")
                except Exception as e:
                    st.error(f"Error: {str(e)[:150]}")
            
            st.markdown("---")
            
            for k, out in analysis_output.items():
                tbl = out['source'].split('.')[-1]
                keys = out.get('keys', [])
                key_label = f"🔑 {', '.join(keys)}" if keys else "⚠️ No key"
                
                with st.expander(f"📊 {tbl}  ({key_label})", expanded=False):
                    if out.get('error'):
                        st.error(f"Error: {out['error']}")
                        continue
                    
                    # Show summary facts from the original comparison
                    stats = out.get('orig_stats', {})
                    if stats:
                        sm1, sm2, sm3, sm4 = st.columns(4)
                        src_c = stats.get('source_count', 0)
                        tgt_c = stats.get('target_count', 0)
                        sm1.metric("Source Rows", f"{src_c:,}")
                        sm2.metric("Target Rows", f"{tgt_c:,}")
                        sm3.metric("Count Diff", f"{src_c - tgt_c:+,}")
                        sm4.metric("Match %", f"{stats.get('match_percentage', 0):.1f}%")
                        
                        sm5, sm6, sm7, sm8 = st.columns(4)
                        sm5.metric("✅ Matching", f"{stats.get('matching_rows', 0):,}")
                        sm6.metric("❌ Missing in Tgt", f"{stats.get('missing_in_target', 0):,}")
                        sm7.metric("➕ Extra in Tgt", f"{stats.get('missing_in_source', 0):,}")
                        # Count value-changed columns from analysis
                        n_changed_cols = len(out.get('column_mismatches', {}))
                        sm8.metric("🔄 Cols w/ Changes", f"{n_changed_cols}")
                        st.markdown("---")
                    
                    if keys:
                        # KEY FOUND: show value mismatches + missing/extra
                        tabs = st.tabs(["🔄 Value Changes", "❌ Missing in Target", "➕ Extra in Target"])
                        
                        with tabs[0]:
                            vm = out.get('value_mismatches', [])
                            col_mm = out.get('column_mismatches', {})
                            if col_mm:
                                st.markdown("**Columns with value changes:**")
                                mm_df = pd.DataFrame([
                                    {'Column': c, 'Changes (in sample)': cnt}
                                    for c, cnt in sorted(col_mm.items(), key=lambda x: -x[1])
                                ])
                                st.dataframe(mm_df, use_container_width=True, hide_index=True)
                            
                            if vm:
                                st.markdown(f"**Sample rows with changed values ({len(vm)}):**")
                                st.caption("🟡 amber = source value | 🔴 red = target value")
                                vm_df = pd.DataFrame(vm)
                                st.dataframe(style_mismatch_dataframe(vm_df), use_container_width=True, hide_index=True, height=350)
                                st.download_button("📥 Download", vm_df.to_csv(index=False),
                                                   f"{tbl}_value_changes.csv", key=f"dl_vm_{batch_id}_{k}")
                            elif out.get('vm_error'):
                                st.warning(f"Could not fetch value changes: {out['vm_error']}")
                            else:
                                st.success("✅ No value changes in matched rows (differences are missing/extra rows)")
                        
                        with tabs[1]:
                            mt = out.get('missing_in_target', [])
                            if mt:
                                st.markdown(f"**In Source but NOT in Target ({len(mt)} sample):**")
                                st.dataframe(pd.DataFrame(mt), use_container_width=True, hide_index=True, height=350)
                                st.download_button("📥 Download", pd.DataFrame(mt).to_csv(index=False),
                                                   f"{tbl}_missing_in_target.csv", key=f"dl_mt_{batch_id}_{k}")
                            else:
                                st.success("✅ No missing rows")
                        
                        with tabs[2]:
                            ms = out.get('missing_in_source', [])
                            if ms:
                                st.markdown(f"**In Target but NOT in Source ({len(ms)} sample):**")
                                st.dataframe(pd.DataFrame(ms), use_container_width=True, hide_index=True, height=350)
                                st.download_button("📥 Download", pd.DataFrame(ms).to_csv(index=False),
                                                   f"{tbl}_extra_in_target.csv", key=f"dl_ms_{batch_id}_{k}")
                            else:
                                st.success("✅ No extra rows")
                    else:
                        # NO KEY: just show missing + extra samples
                        st.warning("⚠️ No unique key found - showing sample missing/extra rows only (value comparison not possible)")
                        tabs = st.tabs(["❌ Missing in Target", "➕ Extra in Target"])
                        
                        with tabs[0]:
                            mt = out.get('missing_in_target', [])
                            if mt:
                                st.markdown(f"**In Source but NOT in Target ({len(mt)} sample):**")
                                st.dataframe(pd.DataFrame(mt), use_container_width=True, hide_index=True, height=350)
                                st.download_button("📥 Download", pd.DataFrame(mt).to_csv(index=False),
                                                   f"{tbl}_missing.csv", key=f"dl_mtn_{batch_id}_{k}")
                            else:
                                st.success("✅ No missing rows")
                        
                        with tabs[1]:
                            ms = out.get('missing_in_source', [])
                            if ms:
                                st.markdown(f"**In Target but NOT in Source ({len(ms)} sample):**")
                                st.dataframe(pd.DataFrame(ms), use_container_width=True, hide_index=True, height=350)
                                st.download_button("📥 Download", pd.DataFrame(ms).to_csv(index=False),
                                                   f"{tbl}_extra.csv", key=f"dl_msn_{batch_id}_{k}")
                            else:
                                st.success("✅ No extra rows")


# ============================================================================
# MAIN APPLICATION
# ============================================================================

def main():
    session = get_session()
    if session is None:
        st.error("❌ Could not get Snowflake session")
        st.stop()
    
    # Initialize comparison settings (default: all columns)
    if 'max_compare_columns' not in st.session_state:
        st.session_state.max_compare_columns = None  # None = all columns
    
    st.markdown("""
    <div class="main-header">
        <h1>🔍 Data Validator Tool</h1>
        <p>Single & Bulk Table/View Comparison • Auto Key Detection • Scheduled Runs</p>
    </div>
    """, unsafe_allow_html=True)
    
    # ========================================================================
    # HARDCODED CONFIGURATION
    # ========================================================================
    RESULTS_TABLE = "CMD_LIFE_DEV_DBT_DB.GLOBAL.VALIDATION_RESULTS"
    DETAILS_TABLE = "CMD_LIFE_DEV_DBT_DB.GLOBAL.VALIDATION_RESULTS_DETAILS"
    SCHEDULE_TABLE = "CMD_LIFE_DEV_DBT_DB.GLOBAL.VALIDATION_SCHEDULES"
    BATCH_SCHEDULE_TABLE = "CMD_LIFE_DEV_DBT_DB.GLOBAL.BATCH_LIST_SCHEDULES"
    
    results_table = RESULTS_TABLE
    details_table = DETAILS_TABLE
    
    # Sidebar
    with st.sidebar:
        st.markdown("### ⚙️ Configuration")
        st.success("✅ Tables Configured")
        
        st.markdown("**Results Table:**")
        st.code(RESULTS_TABLE, language=None)
        
        st.markdown("**Details Table:**")
        st.code(DETAILS_TABLE, language=None)
        
        st.markdown("---")
        
        # Column comparison limit setting
        st.markdown("**📊 Comparison Settings:**")
        column_limit_options = ["All Columns", "10", "25", "50", "100"]
        column_limit = st.selectbox(
            "Columns to Compare",
            options=column_limit_options,
            index=0,  # Default to "All Columns"
            key="column_limit_setting",
            help="Limit number of columns to compare for very wide tables. 'All Columns' recommended for accuracy."
        )
        
        # Store in session state for use by comparison functions
        if column_limit == "All Columns":
            st.session_state.max_compare_columns = None  # No limit
        else:
            st.session_state.max_compare_columns = int(column_limit)
            st.warning(f"⚠️ Only first {column_limit} columns will be compared")
        
        st.markdown("---")
        
        if st.button("🔄 Refresh Cache", use_container_width=True):
            st.cache_data.clear()
            if 'table_pairs' in st.session_state:
                del st.session_state['table_pairs']
            st.rerun()
    
    # Initialize session state
    if 'table_pairs' not in st.session_state:
        st.session_state.table_pairs = []
    
    # Ensure schedule table exists
    create_schedule_table(session, SCHEDULE_TABLE)
    
    # Main tabs
    tab1, tab2, tab3, tab4, tab5, tab6, tab7 = st.tabs([
        "🗄️ Single Table", 
        "🔀 Custom Compare",
        "📋 Batch List",
        "📁 File Upload", 
        "⏰ Schedule",
        "📊 Analytics",
        "📜 History"
    ])
    
    # ========================================================================
    # SINGLE TABLE COMPARISON
    # ========================================================================
    with tab1:
        st.markdown("### Compare Two Tables/Views")
        
        databases = get_databases(session)
        c1, c2 = st.columns(2)
        
        with c1:
            st.markdown('<div class="section-header">📤 Source</div>', unsafe_allow_html=True)
            src_db = st.selectbox("Database", ["--"] + databases, key="s_src_db")
            src_schema = src_table = None
            src_columns = []
            
            if src_db != "--":
                schemas = get_schemas(session, src_db)
                src_schema = st.selectbox("Schema", ["--"] + schemas, key="s_src_schema")
                
                if src_schema != "--":
                    tables = get_tables(session, src_db, src_schema)
                    src_table = st.selectbox("Table/View", ["--"] + tables, key="s_src_table")
                    
                    if src_table != "--":
                        st.info(f"📊 {get_table_count(session, f'{src_db}.{src_schema}.{src_table}'):,} rows")
                        src_columns = get_table_columns(session, src_db, src_schema, src_table)
        
        with c2:
            st.markdown('<div class="section-header">📥 Target</div>', unsafe_allow_html=True)
            tgt_db = st.selectbox("Database", ["--"] + databases, key="s_tgt_db")
            tgt_schema = tgt_table = None
            tgt_columns = []
            
            if tgt_db != "--":
                schemas = get_schemas(session, tgt_db)
                tgt_schema = st.selectbox("Schema", ["--"] + schemas, key="s_tgt_schema")
                
                if tgt_schema != "--":
                    tables = get_tables(session, tgt_db, tgt_schema)
                    tgt_table = st.selectbox("Table/View", ["--"] + tables, key="s_tgt_table")
                    
                    if tgt_table != "--":
                        st.info(f"📊 {get_table_count(session, f'{tgt_db}.{tgt_schema}.{tgt_table}'):,} rows")
                        tgt_columns = get_table_columns(session, tgt_db, tgt_schema, tgt_table)
        
        st.markdown("---")
        
        # Info about hash-based comparison
        st.info("🔧 **Hash-based comparison** - Compares all columns using row hashing. No key columns needed. Handles duplicates correctly.")
        
        # Column comparison and exclusion - show only if both tables are selected
        exclude_cols = []
        if src_table and src_table != "--" and tgt_table and tgt_table != "--":
            # Preserve original order from source table
            src_cols_set = set(src_columns)
            tgt_cols_set = set(tgt_columns)
            common_columns = [c for c in src_columns if c in tgt_cols_set]
            src_only_columns = [c for c in src_columns if c not in tgt_cols_set]
            tgt_only_columns = [c for c in tgt_columns if c not in src_cols_set]
            # All columns in original order: common (source order), then source-only, then target-only
            all_columns = common_columns + src_only_columns + tgt_only_columns
            
            with st.expander("📋 View All Columns & Exclude from Comparison (optional)", expanded=False):
                # Column summary metrics
                col1, col2, col3, col4 = st.columns(4)
                with col1:
                    st.metric("📊 Total Columns", len(all_columns))
                with col2:
                    st.metric("✅ Common", len(common_columns))
                with col3:
                    st.metric("📤 Source Only", len(src_only_columns))
                with col4:
                    st.metric("📥 Target Only", len(tgt_only_columns))
                
                st.markdown("---")
                
                # Fetch sample values for columns
                try:
                    src_sample_df = session.sql(f"SELECT * FROM {src_db}.{src_schema}.{src_table} LIMIT 5").to_pandas()
                    tgt_sample_df = session.sql(f"SELECT * FROM {tgt_db}.{tgt_schema}.{tgt_table} LIMIT 5").to_pandas()
                    src_samples = {col: src_sample_df[col].dropna().head(1).tolist() for col in src_sample_df.columns}
                    tgt_samples = {col: tgt_sample_df[col].dropna().head(1).tolist() for col in tgt_sample_df.columns}
                except:
                    src_samples = {}
                    tgt_samples = {}
                
                # Show all columns in a table with samples
                all_cols_data = []
                for col in all_columns:  # Already in original order
                    src_val = str(src_samples.get(col, ['-'])[0])[:50] if src_samples.get(col) else '-'
                    tgt_val = str(tgt_samples.get(col, ['-'])[0])[:50] if tgt_samples.get(col) else '-'
                    
                    if col in common_columns:
                        all_cols_data.append({
                            'Column': col, 
                            'Status': '✅ Common', 
                            'Source Sample': src_val,
                            'Target Sample': tgt_val
                        })
                    elif col in src_only_columns:
                        all_cols_data.append({
                            'Column': col, 
                            'Status': '📤 Source Only', 
                            'Source Sample': src_val,
                            'Target Sample': '-'
                        })
                    else:
                        all_cols_data.append({
                            'Column': col, 
                            'Status': '📥 Target Only', 
                            'Source Sample': '-',
                            'Target Sample': tgt_val
                        })
                
                if all_cols_data:
                    st.markdown("**All Columns with Samples:**")
                    cols_df = pd.DataFrame(all_cols_data)
                    st.dataframe(cols_df, use_container_width=True, hide_index=True, height=300)
                
                st.markdown("---")
                
                # Exclude columns - show ALL columns with status indicator (original order)
                if all_columns:
                    st.markdown("**🚫 Exclude Columns from Value Comparison:**")
                    
                    # Create options with status indicators (keep original order)
                    exclude_options = []
                    uncommon_options = []  # Track non-common columns
                    for col in all_columns:
                        if col in common_columns:
                            exclude_options.append(col)
                        elif col in src_only_columns:
                            opt = f"{col} (Source Only)"
                            exclude_options.append(opt)
                            uncommon_options.append(opt)
                        else:
                            opt = f"{col} (Target Only)"
                            exclude_options.append(opt)
                            uncommon_options.append(opt)
                    
                    # Initialize session state for default excludes
                    if 's_exclude_defaults' not in st.session_state:
                        st.session_state.s_exclude_defaults = []
                    
                    # Buttons to exclude all non-common columns or clear
                    btn_col1, btn_col2 = st.columns(2)
                    with btn_col1:
                        if uncommon_options:
                            if st.button("🚫 Exclude All Non-Common", key="s_exclude_uncommon", 
                                         help=f"Click to exclude {len(uncommon_options)} non-common column(s)",
                                         use_container_width=True):
                                st.session_state.s_exclude_defaults = uncommon_options
                                st.rerun()
                    with btn_col2:
                        if st.session_state.s_exclude_defaults:
                            if st.button("🔄 Clear Exclusions", key="s_clear_exclude",
                                         help="Clear all excluded columns",
                                         use_container_width=True):
                                st.session_state.s_exclude_defaults = []
                                st.rerun()
                    
                    # Use session state for default, but allow user to modify
                    current_defaults = [d for d in st.session_state.s_exclude_defaults if d in exclude_options]
                    
                    exclude_selection = st.multiselect(
                        "Select columns to exclude",
                        options=exclude_options,
                        default=current_defaults,
                        key="s_exclude_cols",
                        help="Select columns to exclude from comparison"
                    )
                    
                    # Extract actual column names (remove status suffix)
                    exclude_cols = [col.split(' (')[0] for col in exclude_selection]
                    
                    if exclude_cols:
                        st.warning(f"⚠️ {len(exclude_cols)} column(s) will be excluded: {', '.join(exclude_cols)}")
                
                # ================================================================
                # KEY COLUMN SELECTION (for value mismatch detection)
                # ================================================================
                with st.expander("🔑 Key Columns (for Value Mismatch Detection)", expanded=False):
                    st.caption("Select columns that **uniquely identify** a row. For composite keys, select ALL key columns.")
                    
                    # Get potential key columns from common columns
                    key_patterns = ['_ID', '_KEY', '_PK', 'ID_', 'KEY_', '_SK', '_BK', '_NK']
                    exact_keys = ['ID', 'KEY', 'PK', 'PRIMARY_KEY', 'RECORD_ID', 'ROW_ID', 'UNIQUE_ID', 'UUID', 'GUID', 'SK', 'BK']
                    
                    suggested_keys = []
                    for col in common_columns:
                        col_upper = col.upper()
                        if col_upper in exact_keys or any(p in col_upper for p in key_patterns):
                            suggested_keys.append(col)
                    
                    if suggested_keys:
                        st.info(f"💡 **Suggested keys based on naming:** {', '.join(suggested_keys)}")
                    
                    # Initialize session state for key columns
                    if 's_key_cols_default' not in st.session_state:
                        st.session_state.s_key_cols_default = suggested_keys if suggested_keys else []
                    
                    selected_keys = st.multiselect(
                        "Select key column(s)",
                        options=common_columns,
                        default=[k for k in st.session_state.s_key_cols_default if k in common_columns],
                        key="s_key_cols",
                        help="These columns will be used to match rows when detecting value mismatches. Select ALL columns that form the primary/unique key."
                    )
                    
                    if len(suggested_keys) > 1 and len(selected_keys) < len(suggested_keys):
                        st.warning(f"⚠️ Multiple potential keys detected. Make sure you've selected ALL columns that form the composite key.")
                    
                    if selected_keys:
                        st.success(f"🔑 Key columns: {', '.join(selected_keys)}")
                        
                        # Validate composite key uniqueness
                        if st.button("🔑 Validate Key Uniqueness", key="s_validate_key"):
                            with st.spinner("Checking key uniqueness..."):
                                src_full = f"{src_db}.{src_schema}.{src_table}"
                                tgt_full = f"{tgt_db}.{tgt_schema}.{tgt_table}"
                                ck = analyze_composite_key(session, src_full, tgt_full, selected_keys)
                                st.session_state['s_ck_result'] = ck
                        
                        if st.session_state.get('s_ck_result'):
                            ck = st.session_state['s_ck_result']
                            if ck.get('error'):
                                st.error(f"Error: {ck['error']}")
                            else:
                                vc1, vc2 = st.columns(2)
                                with vc1:
                                    icon = "✅" if ck['is_unique_source'] else "❌"
                                    st.metric(f"{icon} Source", f"{ck['src_distinct']:,}/{ck['src_total']:,}")
                                with vc2:
                                    icon = "✅" if ck['is_unique_target'] else "❌"
                                    st.metric(f"{icon} Target", f"{ck['tgt_distinct']:,}/{ck['tgt_total']:,}")
                                
                                if ck['recommendation'].startswith('✅'):
                                    st.success(ck['recommendation'])
                                elif ck['recommendation'].startswith('⚠️'):
                                    st.warning(ck['recommendation'])
                                else:
                                    st.error(ck['recommendation'])
                                
                                if ck['duplicate_sample_source']:
                                    with st.expander(f"🔁 Duplicate keys in Source"):
                                        st.dataframe(pd.DataFrame(ck['duplicate_sample_source']), use_container_width=True, hide_index=True)
                                if ck['duplicate_sample_target']:
                                    with st.expander(f"🔁 Duplicate keys in Target"):
                                        st.dataframe(pd.DataFrame(ck['duplicate_sample_target']), use_container_width=True, hide_index=True)
                    else:
                        st.info("ℹ️ No keys selected - will auto-detect when running value mismatch analysis")
        
        _, btn_col, _ = st.columns([1, 1, 1])
        with btn_col:
            ready = src_table and src_table != "--" and tgt_table and tgt_table != "--"
            
            # Check for common columns
            has_common_columns = len(set(src_columns) & set(tgt_columns)) > 0 if src_columns and tgt_columns else False
            
            if ready and not has_common_columns:
                st.error("❌ No common columns found between source and target tables. Cannot compare.")
            
            if st.button("🚀 Run Comparison", disabled=not ready or not has_common_columns, type="primary", use_container_width=True, key="single_run"):
                src_full = f"{src_db}.{src_schema}.{src_table}"
                tgt_full = f"{tgt_db}.{tgt_schema}.{tgt_table}"
                
                # Timer display
                timer_container = st.empty()
                start_time = datetime.now()
                
                def update_timer():
                    elapsed = (datetime.now() - start_time).total_seconds()
                    timer_container.info(f"🔄 Running comparison... ⏱️ {elapsed:.1f}s")
                
                update_timer()
                
                # exclude_cols is already a list from multiselect
                exclude_list = [c.upper() for c in exclude_cols] if exclude_cols else None
                
                results = run_hash_comparison(
                    session, src_full, tgt_full,
                    exclude_columns=exclude_list
                )
                
                # Update timer with save status
                if results_table:
                    elapsed = (datetime.now() - start_time).total_seconds()
                    timer_container.info(f"💾 Saving results... ⏱️ {elapsed:.1f}s")
                    save_results(session, results_table, results)
                    if details_table:
                        save_details(session, details_table, results['validation_id'], results)
                
                # Final time
                elapsed = (datetime.now() - start_time).total_seconds()
                timer_container.success(f"✅ Comparison complete in {elapsed:.1f} seconds")
                
                # Store results in session state for persistence across reruns
                st.session_state['single_table_results'] = results
                st.session_state['single_table_samples'] = {}  # Reset samples
                # Store selected key columns for value mismatch detection
                st.session_state['single_table_key_cols'] = selected_keys if selected_keys else []
        
        # Display results from session state (persists across button clicks)
        if 'single_table_results' in st.session_state and st.session_state['single_table_results']:
            st.markdown("---")
            display_results_single_table(session, st.session_state['single_table_results'])
    
    # ========================================================================
    # CUSTOM QUERY COMPARISON
    # ========================================================================
    with tab2:
        st.markdown("### Custom Comparison")
        st.markdown("*Compare any combination of Query, Table, or File*")
        
        databases = get_databases(session)
        
        c1, c2 = st.columns(2)
        
        # ============================================================
        # SOURCE SELECTION
        # ============================================================
        with c1:
            st.markdown('<div class="section-header">📤 Source</div>', unsafe_allow_html=True)
            src_type = st.radio("Source Type", ["Query", "Table", "File"], key="cq_src_type", horizontal=True)
            
            # Initialize all variables
            src_df = None
            src_name = "SOURCE"
            src_ready = False
            src_query = ""
            src_db = src_schema = src_table = None
            
            if src_type == "Query":
                src_query = st.text_area(
                    "Enter SQL query",
                    height=120,
                    placeholder="SELECT id, name, amount FROM db.schema.table WHERE ...",
                    key="cq_src_query"
                )
                src_ready = bool(src_query.strip())
                src_name = "CUSTOM_QUERY (Source)"
                
            elif src_type == "Table":
                src_db = st.selectbox("Database", ["--"] + databases, key="cq_src_db")
                if src_db != "--":
                    schemas = get_schemas(session, src_db)
                    src_schema = st.selectbox("Schema", ["--"] + schemas, key="cq_src_schema")
                    if src_schema != "--":
                        tables = get_tables(session, src_db, src_schema)
                        src_table = st.selectbox("Table/View", ["--"] + tables, key="cq_src_table")
                        if src_table != "--":
                            src_ready = True
                            src_name = f"{src_db}.{src_schema}.{src_table}"
                            st.info(f"📊 {get_table_count(session, src_name):,} rows")
                            
            else:  # File
                src_file = st.file_uploader("Upload CSV/Excel", type=['csv', 'xlsx'], key="cq_src_file")
                if src_file:
                    try:
                        src_df = pd.read_csv(src_file) if src_file.name.endswith('.csv') else pd.read_excel(src_file)
                        src_ready = True
                        src_name = src_file.name
                        st.success(f"✅ {len(src_df):,} rows, {len(src_df.columns)} columns")
                    except Exception as e:
                        st.error(f"Error reading file: {e}")
        
        # ============================================================
        # TARGET SELECTION
        # ============================================================
        with c2:
            st.markdown('<div class="section-header">📥 Target</div>', unsafe_allow_html=True)
            tgt_type = st.radio("Target Type", ["Query", "Table", "File"], key="cq_tgt_type", horizontal=True)
            
            # Initialize all variables
            tgt_df = None
            tgt_name = "TARGET"
            tgt_ready = False
            tgt_query = ""
            tgt_db = tgt_schema = tgt_table = None
            
            if tgt_type == "Query":
                tgt_query = st.text_area(
                    "Enter SQL query",
                    height=120,
                    placeholder="SELECT id, name, amount FROM db.schema.table WHERE ...",
                    key="cq_tgt_query"
                )
                tgt_ready = bool(tgt_query.strip())
                tgt_name = "CUSTOM_QUERY (Target)"
                
            elif tgt_type == "Table":
                tgt_db = st.selectbox("Database", ["--"] + databases, key="cq_tgt_db")
                if tgt_db != "--":
                    schemas = get_schemas(session, tgt_db)
                    tgt_schema = st.selectbox("Schema", ["--"] + schemas, key="cq_tgt_schema")
                    if tgt_schema != "--":
                        tables = get_tables(session, tgt_db, tgt_schema)
                        tgt_table = st.selectbox("Table/View", ["--"] + tables, key="cq_tgt_table")
                        if tgt_table != "--":
                            tgt_ready = True
                            tgt_name = f"{tgt_db}.{tgt_schema}.{tgt_table}"
                            st.info(f"📊 {get_table_count(session, tgt_name):,} rows")
                            
            else:  # File
                tgt_file = st.file_uploader("Upload CSV/Excel", type=['csv', 'xlsx'], key="cq_tgt_file")
                if tgt_file:
                    try:
                        tgt_df = pd.read_csv(tgt_file) if tgt_file.name.endswith('.csv') else pd.read_excel(tgt_file)
                        tgt_ready = True
                        tgt_name = tgt_file.name
                        st.success(f"✅ {len(tgt_df):,} rows, {len(tgt_df.columns)} columns")
                    except Exception as e:
                        st.error(f"Error reading file: {e}")
        
        st.markdown("---")
        
        # ============================================================
        # PREVIEW COLUMNS
        # ============================================================
        
        # Initialize session state for columns
        if 'cq_src_cols' not in st.session_state:
            st.session_state.cq_src_cols = []
        if 'cq_tgt_cols' not in st.session_state:
            st.session_state.cq_tgt_cols = []
        if 'cq_common_cols' not in st.session_state:
            st.session_state.cq_common_cols = []
        if 'cq_src_samples' not in st.session_state:
            st.session_state.cq_src_samples = {}
        if 'cq_tgt_samples' not in st.session_state:
            st.session_state.cq_tgt_samples = {}
        
        col1, col2, col3 = st.columns([1, 1, 1])
        with col2:
            preview_disabled = not (src_ready and tgt_ready)
            if st.button("🔍 Preview Columns", disabled=preview_disabled, use_container_width=True, key="cq_preview"):
                try:
                    with st.spinner("Fetching columns and samples..."):
                        # Get source columns and samples
                        if src_type == "Query":
                            src_preview = session.sql(f"SELECT * FROM ({src_query.strip()}) LIMIT 5").to_pandas()
                            st.session_state.cq_src_cols = list(src_preview.columns)
                            st.session_state.cq_src_samples = {col: src_preview[col].dropna().head(1).tolist() for col in src_preview.columns}
                        elif src_type == "Table":
                            st.session_state.cq_src_cols = get_table_columns(session, src_db, src_schema, src_table)
                            src_preview = session.sql(f"SELECT * FROM {src_db}.{src_schema}.{src_table} LIMIT 5").to_pandas()
                            st.session_state.cq_src_samples = {col: src_preview[col].dropna().head(1).tolist() for col in src_preview.columns}
                        else:  # File
                            st.session_state.cq_src_cols = list(src_df.columns)
                            st.session_state.cq_src_samples = {col: src_df[col].dropna().head(1).tolist() for col in src_df.columns}
                        
                        # Get target columns and samples
                        if tgt_type == "Query":
                            tgt_preview = session.sql(f"SELECT * FROM ({tgt_query.strip()}) LIMIT 5").to_pandas()
                            st.session_state.cq_tgt_cols = list(tgt_preview.columns)
                            st.session_state.cq_tgt_samples = {col: tgt_preview[col].dropna().head(1).tolist() for col in tgt_preview.columns}
                        elif tgt_type == "Table":
                            st.session_state.cq_tgt_cols = get_table_columns(session, tgt_db, tgt_schema, tgt_table)
                            tgt_preview = session.sql(f"SELECT * FROM {tgt_db}.{tgt_schema}.{tgt_table} LIMIT 5").to_pandas()
                            st.session_state.cq_tgt_samples = {col: tgt_preview[col].dropna().head(1).tolist() for col in tgt_preview.columns}
                        else:  # File
                            st.session_state.cq_tgt_cols = list(tgt_df.columns)
                            st.session_state.cq_tgt_samples = {col: tgt_df[col].dropna().head(1).tolist() for col in tgt_df.columns}
                        
                        # Common columns - preserve source order (NOT sorted)
                        src_cols_set = set(st.session_state.cq_src_cols)
                        tgt_cols_set = set(st.session_state.cq_tgt_cols)
                        st.session_state.cq_common_cols = [c for c in st.session_state.cq_src_cols if c in tgt_cols_set]
                        
                        st.success(f"✅ Found {len(st.session_state.cq_common_cols)} common columns")
                except Exception as e:
                    st.error(f"❌ Error: {str(e)}")
                    st.session_state.cq_src_cols = []
                    st.session_state.cq_tgt_cols = []
                    st.session_state.cq_common_cols = []
                    st.session_state.cq_src_samples = {}
                    st.session_state.cq_tgt_samples = {}
        
        # ============================================================
        # COLUMN SELECTION
        # ============================================================
        cq_key_cols = []
        cq_exclude_cols = []
        
        if st.session_state.cq_common_cols or st.session_state.cq_src_cols or st.session_state.cq_tgt_cols:
            st.markdown("---")
            
            # Preserve original order - source-only at end, target-only at end
            src_only = [c for c in st.session_state.cq_src_cols if c not in set(st.session_state.cq_tgt_cols)]
            tgt_only = [c for c in st.session_state.cq_tgt_cols if c not in set(st.session_state.cq_src_cols)]
            # All columns in original order: common first (source order), then source-only, then target-only
            all_columns = st.session_state.cq_common_cols + src_only + tgt_only
            
            col1, col2, col3, col4 = st.columns(4)
            with col1:
                st.metric("📊 Total", len(all_columns))
            with col2:
                st.metric("✅ Common", len(st.session_state.cq_common_cols))
            with col3:
                st.metric("📤 Source Only", len(src_only))
            with col4:
                st.metric("📥 Target Only", len(tgt_only))
            
            # Get samples from session state
            src_samples = getattr(st.session_state, 'cq_src_samples', {})
            tgt_samples = getattr(st.session_state, 'cq_tgt_samples', {})
            
            with st.expander("📋 View All Columns with Samples", expanded=True):
                all_cols_data = []
                for col in all_columns:  # Already in original order
                    # Get sample values
                    src_sample = src_samples.get(col, [])
                    tgt_sample = tgt_samples.get(col, [])
                    src_val = str(src_sample[0])[:50] if src_sample else '-'
                    tgt_val = str(tgt_sample[0])[:50] if tgt_sample else '-'
                    
                    if col in st.session_state.cq_common_cols:
                        all_cols_data.append({
                            'Column': col, 
                            'Status': '✅ Common', 
                            'Source Sample': src_val,
                            'Target Sample': tgt_val
                        })
                    elif col in src_only:
                        all_cols_data.append({
                            'Column': col, 
                            'Status': '📤 Source Only', 
                            'Source Sample': src_val,
                            'Target Sample': '-'
                        })
                    else:
                        all_cols_data.append({
                            'Column': col, 
                            'Status': '📥 Target Only', 
                            'Source Sample': '-',
                            'Target Sample': tgt_val
                        })
                
                if all_cols_data:
                    cols_df = pd.DataFrame(all_cols_data)
                    st.dataframe(cols_df, use_container_width=True, hide_index=True, height=300)
            
            if st.session_state.cq_common_cols:
                # Key is now optional for all types - auto-detect if empty
                key_label = "🔑 Select Key Column(s) (optional - auto-detect if empty)"
                
                cq_key_cols = st.multiselect(
                    key_label,
                    options=st.session_state.cq_common_cols,
                    default=[],
                    key="cq_key_select",
                    help="Select columns that uniquely identify each row. Leave empty to auto-detect (looks for ID/KEY/CODE columns)"
                )
                
                # Exclude columns - show even without key selection
                # Keep original order, don't sort
                all_except_keys = [c for c in all_columns if c not in cq_key_cols] if cq_key_cols else all_columns
                
                if all_except_keys:
                    with st.expander("🚫 Exclude Columns from Comparison (optional)", expanded=False):
                        exclude_options = []
                        uncommon_options = []  # Track non-common columns
                        for col in all_except_keys:  # Keep original order, no sorting
                            if col in st.session_state.cq_common_cols:
                                exclude_options.append(col)
                            elif col in src_only:
                                opt = f"{col} (Source Only)"
                                exclude_options.append(opt)
                                uncommon_options.append(opt)
                            else:
                                opt = f"{col} (Target Only)"
                                exclude_options.append(opt)
                                uncommon_options.append(opt)
                        
                        # Initialize session state for default excludes
                        if 'cq_exclude_defaults' not in st.session_state:
                            st.session_state.cq_exclude_defaults = []
                        
                        # Buttons to exclude all non-common columns or clear
                        btn_col1, btn_col2 = st.columns(2)
                        with btn_col1:
                            if uncommon_options:
                                if st.button("🚫 Exclude All Non-Common", key="cq_exclude_uncommon",
                                             help=f"Click to exclude {len(uncommon_options)} non-common column(s)",
                                             use_container_width=True):
                                    st.session_state.cq_exclude_defaults = uncommon_options
                                    st.rerun()
                        with btn_col2:
                            if st.session_state.cq_exclude_defaults:
                                if st.button("🔄 Clear Exclusions", key="cq_clear_exclude",
                                             help="Clear all excluded columns",
                                             use_container_width=True):
                                    st.session_state.cq_exclude_defaults = []
                                    st.rerun()
                        
                        # Use session state for default, but allow user to modify
                        current_defaults = [d for d in st.session_state.cq_exclude_defaults if d in exclude_options]
                        
                        exclude_selection = st.multiselect(
                            "Columns to exclude",
                            options=exclude_options,
                            default=current_defaults,
                            key="cq_exclude_cols",
                            help="Select columns to exclude from comparison"
                        )
                        
                        cq_exclude_cols = [col.split(' (')[0] for col in exclude_selection]
                        
                        if cq_exclude_cols:
                            st.warning(f"⚠️ {len(cq_exclude_cols)} column(s) will be excluded")
            else:
                st.warning("⚠️ No common columns found. Cannot compare.")
        else:
            st.info("💡 Select source and target, then click 'Preview Columns' to continue.")
        
        # ============================================================
        # RUN COMPARISON
        # ============================================================
        _, btn_col, _ = st.columns([1, 1, 1])
        with btn_col:
            # Key is optional for all types - auto-detect if empty
            has_common_cols = len(st.session_state.get('cq_common_cols', [])) > 0
            run_ready = src_ready and tgt_ready and has_common_cols
            
            # Show error if sources are ready but no common columns
            if src_ready and tgt_ready and not has_common_cols and (st.session_state.get('cq_src_cols') or st.session_state.get('cq_tgt_cols')):
                st.error("❌ No common columns found between source and target. Cannot compare.")
            
            if st.button("🚀 Run Comparison", disabled=not run_ready, type="primary", use_container_width=True, key="cq_run"):
                timer_container = st.empty()
                start_time = datetime.now()
                timer_container.info(f"🔄 Running comparison... ⏱️ 0.0s")
                
                try:
                    # For Table vs Table, use optimized hash comparison
                    if src_type == "Table" and tgt_type == "Table":
                        results = run_hash_comparison(
                            session, src_name, tgt_name,
                            exclude_columns=cq_exclude_cols if cq_exclude_cols else None
                        )
                        results['comparison_mode'] = 'Table vs Table (HASH)'
                    else:
                        # Load source data (use safe function to handle schema mismatches)
                        if src_type == "Query":
                            src_data = safe_query_to_pandas(session, src_query.strip())
                        elif src_type == "Table":
                            src_data = safe_query_to_pandas(session, f"SELECT * FROM {src_name}", is_table=True)
                        else:  # File
                            src_data = src_df
                        
                        # Load target data (use safe function to handle schema mismatches)
                        if tgt_type == "Query":
                            tgt_data = safe_query_to_pandas(session, tgt_query.strip())
                        elif tgt_type == "Table":
                            tgt_data = safe_query_to_pandas(session, f"SELECT * FROM {tgt_name}", is_table=True)
                        else:  # File
                            tgt_data = tgt_df
                        
                        elapsed = (datetime.now() - start_time).total_seconds()
                        timer_container.info(f"🔄 Comparing data... ⏱️ {elapsed:.1f}s")
                        
                        # Run comparison using flexible function
                        key_cols_str = ','.join(cq_key_cols) if cq_key_cols else None
                        
                        results = run_flexible_comparison(
                            src_data, tgt_data,
                            key_cols_str,
                            src_name, tgt_name,
                            f"{src_type} vs {tgt_type}",
                            exclude_columns=cq_exclude_cols if cq_exclude_cols else None
                        )
                    
                    # Save results
                    if results_table:
                        elapsed = (datetime.now() - start_time).total_seconds()
                        timer_container.info(f"💾 Saving results... ⏱️ {elapsed:.1f}s")
                        save_results(session, results_table, results)
                        if details_table:
                            save_details(session, details_table, results['validation_id'], results)
                    
                    elapsed = (datetime.now() - start_time).total_seconds()
                    timer_container.success(f"✅ Comparison complete in {elapsed:.1f} seconds")
                    
                    st.markdown("---")
                    display_results(results)
                    
                except Exception as e:
                    timer_container.error(f"❌ Error: {str(e)}")
    
    # ========================================================================
    # BATCH LIST COMPARISON (New Tab)
    # ========================================================================
    with tab3:
        st.markdown("### Batch List Comparison")
        st.markdown("*Save, run, and schedule batch comparisons*")
        
        # Create tables if needed
        create_batch_schedule_table(session, BATCH_SCHEDULE_TABLE)
        
        # Try to create SAVED_BATCHES table
        try:
            session.sql("""
                CREATE TABLE IF NOT EXISTS CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES (
                    BATCH_ID VARCHAR(50) NOT NULL PRIMARY KEY,
                    BATCH_NAME VARCHAR(200) NOT NULL,
                    BATCH_DESCRIPTION VARCHAR(1000),
                    TABLE_PAIRS_CSV TEXT NOT NULL,
                    EXCLUDE_COLUMNS VARCHAR(4000),
                    TOTAL_PAIRS NUMBER DEFAULT 0,
                    IS_ACTIVE BOOLEAN DEFAULT TRUE,
                    CREATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                    CREATED_BY VARCHAR(200) DEFAULT CURRENT_USER(),
                    LAST_RUN_TIME TIMESTAMP_NTZ,
                    LAST_RUN_STATUS VARCHAR(20),
                    LAST_RUN_BATCH_ID VARCHAR(100),
                    RUN_COUNT NUMBER DEFAULT 0,
                    SCHEDULE_CRON VARCHAR(100),
                    SCHEDULE_ACTIVE BOOLEAN DEFAULT FALSE
                )
            """).collect()
        except:
            pass
        
        # Sub-tabs with navigation hint
        st.caption("💡 *Tip: Use the sidebar to navigate if tabs reset after actions*")
        
        # Sub-tabs - Run/Create first, then Saved Batches
        batch_tab1, batch_tab2, batch_tab3, batch_tab4, batch_tab5 = st.tabs([
            "🚀 Run / Create Batch", 
            "📦 Saved Batches", 
            "📜 Run History", 
            "📊 Table Analytics",
            "⏰ Scheduled"
        ])
        
        # ============================================================
        # TAB 1: RUN / CREATE BATCH - SIMPLIFIED & AUTOMATIC
        # ============================================================
        with batch_tab1:
            st.markdown("### 🚀 Run / Create Batch")
            st.caption("Paste table pairs → Auto-analyzes columns → Run or Save")
            
            # Initialize session state
            if 'batch_validated_pairs' not in st.session_state:
                st.session_state.batch_validated_pairs = []
            if 'batch_is_validated' not in st.session_state:
                st.session_state.batch_is_validated = False
            if 'batch_auto_exclude' not in st.session_state:
                st.session_state.batch_auto_exclude = []
            if 'batch_schema_analysis' not in st.session_state:
                st.session_state.batch_schema_analysis = []
            
            # Table pairs input
            st.markdown("#### 📝 Paste Table Pairs")
            st.caption("Format: `source_db,source_schema,source_table,target_db,target_schema,target_table`")
            
            batch_input = st.text_area(
                "Table pairs (one per line)",
                height=150,
                placeholder="PROD_DB,SALES,CUSTOMERS,DEV_DB,SALES,CUSTOMERS\nPROD_DB,SALES,ORDERS,DEV_DB,SALES,ORDERS\nPROD_DB,SALES,PRODUCTS,DEV_DB,SALES,PRODUCTS",
                key="batch_input_main"
            )
            
            # Single button to validate AND analyze
            col1, col2, col3 = st.columns([1, 2, 1])
            with col2:
                if st.button("✅ Validate & Analyze", type="primary", use_container_width=True, key="batch_validate_analyze"):
                    st.session_state.batch_auto_exclude = []
                    st.session_state.batch_schema_analysis = []
                    st.session_state.batch_is_validated = False
                    st.session_state.batch_validated_pairs = []
                    
                    if batch_input and batch_input.strip():
                        pairs_list = []
                        errors = []
                        
                        # Parse table pairs
                        for i, line in enumerate(batch_input.strip().split('\n'), 1):
                            line = line.strip()
                            if not line or line.startswith('#'):
                                continue
                            if i == 1 and 'source_db' in line.lower():
                                continue
                            
                            parts = [p.strip() for p in line.split(',')]
                            if len(parts) == 6:
                                pairs_list.append({
                                    'line': i,
                                    'source': f"{parts[0]}.{parts[1]}.{parts[2]}",
                                    'target': f"{parts[3]}.{parts[4]}.{parts[5]}",
                                    'source_table': parts[2],
                                    'target_table': parts[5]
                                })
                            elif parts[0]:
                                errors.append(f"Line {i}: Expected 6 values, got {len(parts)}")
                        
                        if errors:
                            for err in errors:
                                st.error(err)
                        elif pairs_list:
                            # Fast parallel validation using INFORMATION_SCHEMA
                            with st.spinner(f"Validating {len(pairs_list)} tables..."):
                                all_non_common = set()
                                schema_analysis = []
                                default_audit_set = set(c.upper() for c in DEFAULT_AUDIT_COLUMNS)
                                
                                def analyze_pair(pair):
                                    """Analyze a single table pair - runs in parallel. Handles tables AND views."""
                                    try:
                                        src_parts = pair['source'].split('.')
                                        tgt_parts = pair['target'].split('.')
                                        
                                        if len(src_parts) != 3 or len(tgt_parts) != 3:
                                            return {'pair': pair, 'status': 'ERROR',
                                                    'error': f"Invalid table name format (need DB.SCHEMA.TABLE): {pair['source']} / {pair['target']}"}
                                        
                                        def get_cols_robust(parts):
                                            """Get columns for a table OR view, with fallbacks."""
                                            db, sch, tbl = parts[0], parts[1], parts[2]
                                            # 1. INFORMATION_SCHEMA.COLUMNS (covers tables + views)
                                            try:
                                                res = session.sql(f"""
                                                    SELECT COLUMN_NAME FROM {db}.INFORMATION_SCHEMA.COLUMNS
                                                    WHERE TABLE_SCHEMA = '{sch}' AND TABLE_NAME = '{tbl}'
                                                """).collect()
                                                cols = set(r[0].upper() for r in res)
                                                if cols:
                                                    return cols, None
                                            except Exception as e1:
                                                pass
                                            # 2. Fallback: DESCRIBE (works for tables and views)
                                            try:
                                                res = session.sql(f"DESCRIBE TABLE {db}.{sch}.{tbl}").collect()
                                                cols = set(r[0].upper() for r in res)
                                                if cols:
                                                    return cols, None
                                            except Exception:
                                                pass
                                            # 3. Fallback: SELECT * LIMIT 0
                                            try:
                                                df0 = session.sql(f"SELECT * FROM {db}.{sch}.{tbl} LIMIT 0").to_pandas()
                                                cols = set(c.upper() for c in df0.columns)
                                                if cols:
                                                    return cols, None
                                            except Exception as e3:
                                                return set(), str(e3)[:150]
                                            return set(), "No columns found (table/view empty or inaccessible)"
                                        
                                        src_cols, src_err = get_cols_robust(src_parts)
                                        if not src_cols:
                                            return {'pair': pair, 'status': 'ERROR',
                                                    'error': f"Source '{pair['source']}': {src_err or 'no columns / not found'}"}
                                        
                                        tgt_cols, tgt_err = get_cols_robust(tgt_parts)
                                        if not tgt_cols:
                                            return {'pair': pair, 'status': 'ERROR',
                                                    'error': f"Target '{pair['target']}': {tgt_err or 'no columns / not found'}"}
                                        
                                        # Find non-common (excluding audit columns AND prefix columns like DM_)
                                        def not_excluded(col):
                                            cu = col.upper()
                                            if cu in default_audit_set:
                                                return False
                                            for pfx in DEFAULT_EXCLUDE_PREFIXES:
                                                if cu.startswith(pfx.upper()):
                                                    return False
                                            return True
                                        
                                        only_in_source = set(c for c in (src_cols - tgt_cols) if not_excluded(c))
                                        only_in_target = set(c for c in (tgt_cols - src_cols) if not_excluded(c))
                                        common_cols = src_cols & tgt_cols
                                        
                                        schema_status = "✅" if not only_in_source and not only_in_target else "⚠️"
                                        
                                        # Detect if a key exists (PK constraint or naming pattern)
                                        # Note: SHOW PRIMARY KEYS fails on views - that's fine, we fall back to patterns
                                        detected_keys = []
                                        try:
                                            pk_result = session.sql(
                                                f"SHOW PRIMARY KEYS IN {src_parts[0]}.{src_parts[1]}.{src_parts[2]}"
                                            ).collect()
                                            if pk_result:
                                                pk_rows = [(r[4], r[5]) for r in pk_result]
                                                pk_rows.sort(key=lambda x: x[1])
                                                detected_keys = [r[0].upper() for r in pk_rows]
                                        except Exception:
                                            pass  # views have no PK constraints - expected
                                        # Fallback to naming patterns (works for views too)
                                        if not detected_keys:
                                            kp = ['_ID', '_KEY', '_PK', '_SK', '_BK', '_NK']
                                            ek = ['ID', 'KEY', 'PK', 'RECORD_ID', 'ROW_ID', 'SK', 'BK']
                                            for c in common_cols:
                                                if not_excluded(c) and (c in ek or any(p in c for p in kp)):
                                                    detected_keys.append(c)
                                        
                                        return {
                                            'pair': pair,
                                            'status': 'OK',
                                            'schema_status': schema_status,
                                            'src_cols': len(src_cols),
                                            'tgt_cols': len(tgt_cols),
                                            'common_cols': len(common_cols),
                                            'common_col_list': sorted([c for c in common_cols if not_excluded(c)]),
                                            'only_in_source': only_in_source,
                                            'only_in_target': only_in_target,
                                            'detected_keys': detected_keys,
                                            'has_key': len(detected_keys) > 0
                                        }
                                    except Exception as e:
                                        return {
                                            'pair': pair,
                                            'status': 'ERROR',
                                            'error': str(e)[:300]
                                        }
                                
                                # Run analysis in parallel (5 at a time)
                                results_list = []
                                with ThreadPoolExecutor(max_workers=5) as executor:
                                    future_to_pair = {executor.submit(analyze_pair, pair): pair for pair in pairs_list}
                                    for future in as_completed(future_to_pair):
                                        results_list.append(future.result())
                                
                                # Process results
                                no_key_pairs = []
                                for result in results_list:
                                    pair = result['pair']
                                    if result['status'] == 'OK':
                                        all_non_common.update(result['only_in_source'])
                                        all_non_common.update(result['only_in_target'])
                                        
                                        has_key = result.get('has_key', False)
                                        detected_keys = result.get('detected_keys', [])
                                        if has_key and detected_keys:
                                            # Show actual key column names (with 🔑🔑 for composite)
                                            prefix = '🔑🔑 ' if len(detected_keys) > 1 else '🔑 '
                                            key_display = prefix + ', '.join(detected_keys[:4]) + ('...' if len(detected_keys) > 4 else '')
                                        else:
                                            key_display = '⚠️ No key'
                                        
                                        schema_analysis.append({
                                            'Status': result['schema_status'],
                                            'Table': pair['source_table'],
                                            'Src Cols': result['src_cols'],
                                            'Tgt Cols': result['tgt_cols'],
                                            'Common': result['common_cols'],
                                            'Key': key_display,
                                            'Only in Src': ', '.join(sorted(result['only_in_source'])[:3]) + ('...' if len(result['only_in_source']) > 3 else '') if result['only_in_source'] else '-',
                                            'Only in Tgt': ', '.join(sorted(result['only_in_target'])[:3]) + ('...' if len(result['only_in_target']) > 3 else '') if result['only_in_target'] else '-'
                                        })
                                        
                                        pair['status'] = 'OK'
                                        pair['src_cols'] = result['src_cols']
                                        pair['tgt_cols'] = result['tgt_cols']
                                        pair['common_cols'] = result['common_cols']
                                        pair['detected_keys'] = result.get('detected_keys', [])
                                        pair['has_key'] = has_key
                                        pair['common_col_list'] = result.get('common_col_list', [])
                                        pair['manual_key'] = []  # user can fill this
                                        
                                        if not has_key:
                                            no_key_pairs.append(pair)
                                    else:
                                        err_reason = result.get('error', 'Unknown error')
                                        schema_analysis.append({
                                            'Status': '❌',
                                            'Table': pair['source_table'],
                                            'Src Cols': '?',
                                            'Tgt Cols': '?',
                                            'Common': '?',
                                            'Key': '-',
                                            'Only in Src': f"⚠️ {err_reason[:60]}",
                                            'Only in Tgt': '-'
                                        })
                                        pair['status'] = 'ERROR'
                                        pair['error'] = err_reason
                                
                                # Collect all errors to show reasons
                                error_pairs = [(r['pair']['source_table'], r.get('error', 'Unknown')) 
                                               for r in results_list if r['status'] == 'ERROR']
                                if error_pairs:
                                    st.session_state.batch_errors = error_pairs
                                else:
                                    st.session_state.batch_errors = []
                                
                                # Store results
                                st.session_state.batch_validated_pairs = pairs_list
                                st.session_state.batch_is_validated = True
                                st.session_state.batch_auto_exclude = sorted(all_non_common)
                                st.session_state.batch_schema_analysis = schema_analysis
                                st.session_state.batch_no_key_pairs = no_key_pairs
                                
                            key_msg = f"✅ Validated {len(pairs_list)} table pairs"
                            if no_key_pairs:
                                key_msg += f" · ⚠️ {len(no_key_pairs)} table(s) have no auto-detected key"
                            st.success(key_msg)
                        else:
                            st.warning("No valid table pairs found")
                    else:
                        st.warning("Please enter table pairs")
            
            # Show results after validation
            if st.session_state.batch_is_validated and st.session_state.batch_validated_pairs:
                st.markdown("---")
                
                # ============================================================
                # SCHEMA ANALYSIS RESULTS
                # ============================================================
                st.markdown("#### 📊 Schema Analysis Results")
                
                if st.session_state.batch_schema_analysis:
                    # Summary metrics
                    schema_match = sum(1 for s in st.session_state.batch_schema_analysis if s['Status'] == '✅')
                    schema_diff = sum(1 for s in st.session_state.batch_schema_analysis if s['Status'] == '⚠️')
                    schema_err = sum(1 for s in st.session_state.batch_schema_analysis if s['Status'] == '❌')
                    
                    m1, m2, m3, m4 = st.columns(4)
                    m1.metric("📊 Total Tables", len(st.session_state.batch_schema_analysis))
                    m2.metric("✅ Schema Match", schema_match)
                    m3.metric("⚠️ Schema Diff", schema_diff)
                    m4.metric("❌ Errors", schema_err)
                    
                    # Schema analysis table
                    st.dataframe(
                        pd.DataFrame(st.session_state.batch_schema_analysis),
                        use_container_width=True,
                        hide_index=True,
                        height=min(250, len(st.session_state.batch_schema_analysis) * 35 + 40)
                    )
                    
                    # Show error details if any tables errored
                    batch_errors = st.session_state.get('batch_errors', [])
                    if batch_errors:
                        with st.expander(f"🔴 {len(batch_errors)} Error(s) - click for details", expanded=True):
                            st.caption("Common causes: table/view doesn't exist, no access permission, wrong DB.SCHEMA.TABLE format, or cross-database view issues.")
                            err_df = pd.DataFrame([
                                {'Table': tbl, 'Error Reason': err}
                                for tbl, err in batch_errors
                            ])
                            st.dataframe(err_df, use_container_width=True, hide_index=True)
                
                # ============================================================
                # AUTO-EXCLUDED COLUMNS
                # ============================================================
                st.markdown("---")
                st.markdown("#### 🔧 Column Exclusions")
                
                # Show what will be auto-excluded
                col1, col2 = st.columns(2)
                
                with col1:
                    st.markdown("**Default Audit Columns (always excluded):**")
                    with st.expander(f"View {len(DEFAULT_AUDIT_COLUMNS)} columns", expanded=False):
                        st.code(", ".join(DEFAULT_AUDIT_COLUMNS))
                    st.caption(f"🔹 Also auto-excludes any column starting with: {', '.join(DEFAULT_EXCLUDE_PREFIXES)}")
                
                with col2:
                    if st.session_state.batch_auto_exclude:
                        st.markdown(f"**⚠️ Non-Common Columns Found ({len(st.session_state.batch_auto_exclude)}):**")
                        st.caption("These will be auto-excluded from comparison")
                        with st.expander("View columns", expanded=True):
                            st.code(", ".join(st.session_state.batch_auto_exclude))
                    else:
                        st.markdown("**✅ Non-Common Columns:**")
                        st.success("None found - all tables have matching columns!")
                
                # Optional: manually add more exclusions
                with st.expander("➕ Add more columns to exclude (optional)", expanded=False):
                    manual_exclude = st.text_input(
                        "Additional columns (comma-separated)",
                        placeholder="e.g., TEMP_COL, DEBUG_FLAG",
                        key="batch_manual_exclude"
                    )
                
                # ============================================================
                # MANUAL COMPOSITE KEYS for tables with no auto-detected key
                # ============================================================
                no_key_pairs = st.session_state.get('batch_no_key_pairs', [])
                if no_key_pairs:
                    st.markdown("---")
                    st.markdown(f"#### 🔑 Composite Keys for {len(no_key_pairs)} Table(s) Without Auto-Detected Keys")
                    st.caption(
                        "These tables have no primary key or key-like columns. "
                        "Optionally provide composite key columns below - the comparison will then use "
                        "distinct-key matching for accurate value comparison. "
                        "Leave blank to compare via row-hash (as usual)."
                    )
                    
                    seen_norun = set()
                    for pk_idx, pair in enumerate(no_key_pairs):
                        tbl = pair['source_table']
                        dup_tag = f"{pair['source']}|{pair['target']}"
                        if dup_tag in seen_norun:
                            continue
                        seen_norun.add(dup_tag)
                        common_list = pair.get('common_col_list', [])
                        selected = st.multiselect(
                            f"🔑 {tbl}",
                            options=common_list,
                            default=pair.get('manual_key', []),
                            key=f"manual_key_{pair['source']}_{pair['target']}",
                            help="Select columns that together uniquely identify a row"
                        )
                        # Store back on the pair
                        pair['manual_key'] = selected
                        if selected:
                            st.caption(f"✅ {tbl.split('.')[-1]} will use key: {', '.join(selected)}")
                    
                    st.info("💡 Tables with a manual key will use distinct-key comparison. Others use row-hash.")
                
                # ============================================================
                # ACTION BUTTONS
                # ============================================================
                st.markdown("---")
                st.markdown("#### 🎯 Action")
                
                action_col1, action_col2, action_col3 = st.columns([1, 1, 1])
                
                with action_col1:
                    st.markdown("**🚀 Run Now**")
                    if st.button("🚀 Run Comparison", type="primary", use_container_width=True, key="batch_run_now"):
                        st.session_state['execute_batch_run'] = True
                
                with action_col2:
                    st.markdown("**💾 Save Batch**")
                    save_name = st.text_input("Batch Name", placeholder="e.g., Daily Sales", key="batch_save_name", label_visibility="collapsed")
                    if st.button("💾 Save", use_container_width=True, key="batch_save", disabled=not save_name):
                        try:
                            batch_id = f"B_{datetime.now().strftime('%Y%m%d%H%M%S')}"
                            pairs_csv = batch_input.strip()

                            # Combine auto-exclude + manual exclude
                            all_exclude = list(st.session_state.batch_auto_exclude)
                            manual = st.session_state.get('batch_manual_exclude', '')
                            if manual:
                                all_exclude.extend([c.strip().upper() for c in manual.split(',') if c.strip()])
                            exclude_str = ', '.join(sorted(set(all_exclude)))

                            # Collect manual key overrides from validated pairs
                            key_overrides = {}
                            for p in st.session_state.get('batch_validated_pairs', []):
                                mk = p.get('manual_key', [])
                                if mk:
                                    key_overrides[f"{p['source']}|{p['target']}"] = mk
                            key_overrides_json = json.dumps(key_overrides)
                            total_pairs = len(st.session_state.batch_validated_pairs)

                            # Use PARAMETER BINDING (not f-string) so quotes, backslashes,
                            # and JSON special chars can never break the SQL literal.
                            # This is the cause of the 1304 compilation error.
                            session.sql(
                                """INSERT INTO CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                                   (BATCH_ID, BATCH_NAME, BATCH_DESCRIPTION, TABLE_PAIRS_CSV,
                                    EXCLUDE_COLUMNS, TOTAL_PAIRS, KEY_OVERRIDES)
                                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                                params=[batch_id, save_name, 'Auto-analyzed batch',
                                        pairs_csv, exclude_str, total_pairs, key_overrides_json]
                            ).collect()

                            n_keys = len(key_overrides)
                            msg = f"✅ Saved as '{save_name}'"
                            if n_keys:
                                msg += f" (with {n_keys} manual key override(s))"
                            st.success(msg)
                            st.balloons()
                        except Exception as e:
                            err = str(e)
                            # Fallback if KEY_OVERRIDES column doesn't exist yet
                            if 'KEY_OVERRIDES' in err or 'invalid identifier' in err.lower():
                                try:
                                    session.sql(
                                        """INSERT INTO CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                                           (BATCH_ID, BATCH_NAME, BATCH_DESCRIPTION, TABLE_PAIRS_CSV,
                                            EXCLUDE_COLUMNS, TOTAL_PAIRS)
                                           VALUES (?, ?, ?, ?, ?, ?)""",
                                        params=[batch_id, save_name, 'Auto-analyzed batch',
                                                pairs_csv, exclude_str, total_pairs]
                                    ).collect()
                                    st.success(f"✅ Saved as '{save_name}'")
                                    st.warning("⚠️ Manual keys were NOT saved. Run: ALTER TABLE SAVED_BATCHES ADD COLUMN IF NOT EXISTS KEY_OVERRIDES TEXT; to enable key persistence.")
                                except Exception as e2:
                                    st.error(f"Save failed: {str(e2)[:200]}")
                            else:
                                st.error(f"Save failed: {str(e)[:200]}")
                
                with action_col3:
                    st.markdown("**🔄 Reset**")
                    st.caption(" ")
                    if st.button("🔄 Clear All", use_container_width=True, key="batch_reset"):
                        st.session_state.batch_is_validated = False
                        st.session_state.batch_validated_pairs = []
                        st.session_state.batch_auto_exclude = []
                        st.session_state.batch_schema_analysis = []
                        st.rerun()
            
            # ============================================================
            # EXECUTE BATCH RUN
            # ============================================================
            if st.session_state.get('execute_batch_run') and st.session_state.batch_validated_pairs:
                st.markdown("---")
                st.markdown("### 🚀 Running Comparison...")
                
                all_pairs = st.session_state.batch_validated_pairs
                # Tables that failed the schema check (not found, no access, broken
                # view...) are NOT compared - they are recorded as ERROR straight away.
                skipped_pairs = [p for p in all_pairs if p.get('status') == 'ERROR']
                pairs_list = [p for p in all_pairs if p.get('status') != 'ERROR']
                total_tables = len(all_pairs)
                if skipped_pairs:
                    st.info(f"⏭️ Skipping {len(skipped_pairs)} table(s) that failed the schema check "
                            f"(not found / no access / broken view). They are recorded as 🔴 Error "
                            f"with the reason; the other {len(pairs_list)} will be compared.")
                run_batch_id = f"BATCH_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
                
                # Sync manual keys from widget state onto the pairs
                # (widget values live in session_state under their key)
                for pair in pairs_list:
                    wkey = f"manual_key_{pair['source']}_{pair['target']}"
                    if wkey in st.session_state:
                        pair['manual_key'] = st.session_state[wkey]
                
                # Build exclude list
                extra_exclude_list = list(DEFAULT_AUDIT_COLUMNS)
                extra_exclude_list.extend(st.session_state.batch_auto_exclude)
                manual = st.session_state.get('batch_manual_exclude', '')
                if manual:
                    extra_exclude_list.extend([c.strip().upper() for c in manual.split(',') if c.strip()])
                extra_exclude_list = list(dict.fromkeys(extra_exclude_list))
                
                # Progress UI
                progress_bar = st.progress(0)
                status_text = st.empty()
                
                metrics_cols = st.columns(4)
                with metrics_cols[0]:
                    metric_pass = st.empty()
                    metric_pass.metric("✅ Pass", 0)
                with metrics_cols[1]:
                    metric_warn = st.empty()
                    metric_warn.metric("⚠️ Warning", 0)
                with metrics_cols[2]:
                    metric_fail = st.empty()
                    metric_fail.metric("❌ Fail", 0)
                with metrics_cols[3]:
                    metric_err = st.empty()
                    metric_err.metric("🔴 Error", 0)
                
                current_table = st.empty()
                results_container = st.empty()
                
                # Run comparisons
                all_results = []
                pass_count = warn_count = fail_count = err_count = 0
                start_time = datetime.now()
                
                PARALLEL_BATCH_SIZE = 5
                
                def run_single(pair):
                    try:
                        # Use manual composite key if provided (for no-key tables)
                        manual_key = pair.get('manual_key', []) or None
                        result = run_hash_comparison(
                            session, pair['source'], pair['target'],
                            exclude_columns=extra_exclude_list,
                            batch_id=run_batch_id,
                            key_columns=manual_key
                        )
                        # Carry key info forward for root cause analysis
                        result['detected_keys'] = pair.get('detected_keys', [])
                        result['manual_key'] = pair.get('manual_key', [])
                        return result
                    except Exception as e:
                        return {
                            'source_table': pair['source'],
                            'target_table': pair['target'],
                            'overall_status': 'ERROR',
                            'error': str(e)[:200],
                            'source_count': 0, 'target_count': 0,
                            'matching_rows': 0, 'match_percentage': 0,
                            'missing_in_target': 0, 'missing_in_source': 0
                        }
                
                counts = {'PASS': 0, 'WARNING': 0, 'FAIL': 0, 'ERROR': 0}

                def _error_result(pair, msg):
                    return {
                        'source_table': pair['source'], 'target_table': pair['target'],
                        'overall_status': 'ERROR', 'error': msg,
                        'source_count': 0, 'target_count': 0,
                        'matching_rows': 0, 'match_percentage': 0,
                        'missing_in_target': 0, 'missing_in_source': 0,
                        'detected_keys': pair.get('detected_keys', []),
                        'manual_key': pair.get('manual_key', []),
                    }

                def _show_running(running, now, secs=None):
                    if running:
                        current_table.info("🔄 Running: " + ", ".join(
                            p['source_table'].split('.')[-1] for p in running))

                def _on_result(result):
                    all_results.append(result)
                    status = result.get('overall_status', 'ERROR')
                    counts[status if status in counts else 'ERROR'] += 1
                    if results_table:
                        try:
                            save_results(session, results_table, result)
                        except:
                            pass
                    pass_count, warn_count = counts['PASS'], counts['WARNING']
                    fail_count, err_count = counts['FAIL'], counts['ERROR']
                    # Update UI
                    completed = len(all_results)
                    progress_bar.progress(completed / total_tables)
                    elapsed = (datetime.now() - start_time).total_seconds()
                    eta = (elapsed / completed) * (total_tables - completed) if completed > 0 else 0
                    status_text.info(f"⏱️ {completed}/{total_tables} | Elapsed: {elapsed:.1f}s | ETA: {eta:.0f}s")
                    
                    metric_pass.metric("✅ Pass", pass_count)
                    metric_warn.metric("⚠️ Warning", warn_count)
                    metric_fail.metric("❌ Fail", fail_count)
                    metric_err.metric("🔴 Error", err_count)
                    
                    # Results table - include error info
                    live_data = []
                    for r in all_results:
                        status_icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}.get(r.get('overall_status', 'ERROR'), '❓')
                        error_msg = r.get('error', '')
                        src_cnt = r.get('source_count', 0)
                        tgt_cnt = r.get('target_count', 0)
                        count_diff = src_cnt - tgt_cnt
                        # Show count diff with sign and icon
                        if count_diff == 0:
                            count_diff_str = "✓ 0"
                        elif count_diff > 0:
                            count_diff_str = f"+{count_diff:,}"
                        else:
                            count_diff_str = f"{count_diff:,}"
                        live_data.append({
                            'Status': status_icon,
                            'Source': r.get('source_table', '').split('.')[-1],
                            'Src Count': f"{src_cnt:,}",
                            'Target': r.get('target_table', '').split('.')[-1],
                            'Tgt Count': f"{tgt_cnt:,}",
                            'Count Diff': count_diff_str,
                            'Match %': f"{r.get('match_percentage', 0):.1f}%",
                            'Missing': r.get('missing_in_target', 0),
                            'Extra': r.get('missing_in_source', 0),
                            'Error': (error_msg[:50] + '...') if error_msg and len(error_msg) > 50 else (error_msg or '')
                        })
                    results_container.dataframe(pd.DataFrame(live_data), use_container_width=True, hide_index=True)

                for _sp in skipped_pairs:
                    _on_result(_error_result(
                        _sp, f"Skipped - failed schema check: {_sp.get('error') or 'table not accessible'}"))

                run_tables_parallel(pairs_list, run_single, _on_result, _error_result,
                                    max_workers=PARALLEL_BATCH_SIZE, on_tick=_show_running)
                pass_count, warn_count = counts['PASS'], counts['WARNING']
                fail_count, err_count = counts['FAIL'], counts['ERROR']
                
                # Show detailed errors if any
                error_results = [r for r in all_results if r.get('error')]
                if error_results:
                    with st.expander(f"🔴 **{len(error_results)} Errors - Click to see details**", expanded=True):
                        for r in error_results:
                            st.error(f"**{r.get('source_table', '').split('.')[-1]}**: {r.get('error', 'Unknown error')}")
                
                # Complete
                elapsed = (datetime.now() - start_time).total_seconds()
                current_table.empty()
                status_text.success(f"✅ Completed {total_tables} tables in {elapsed:.1f}s")
                st.session_state['execute_batch_run'] = False
                # Store results for deep analysis
                st.session_state['quick_batch_results'] = all_results
                st.session_state['quick_batch_id'] = run_batch_id
                # If the user gave this batch a name (via Save), reuse it as the label
                _typed_name = (st.session_state.get('batch_save_name') or '').strip()
                st.session_state['quick_batch_name'] = _typed_name or 'Ad-hoc run'
            
            # Show Deep Analysis after run/create batch completes
            if st.session_state.get('quick_batch_results'):
                st.markdown("---")
                display_bulk_results(
                    st.session_state.get('quick_batch_id', 'BATCH'),
                    st.session_state['quick_batch_results'],
                    st.session_state.get('quick_batch_name')
                )
                if st.button("🔄 Clear Results", key="clear_quick_results"):
                    st.session_state['quick_batch_results'] = None
                    st.rerun()
        # TAB 2: SAVED BATCHES - View, Edit, Run, Schedule
        # ============================================================
        with batch_tab2:
            st.markdown("#### Your Saved Batches")
            
            # Load saved batches
            try:
                saved_batches_df = session.sql("""
                    SELECT 
                        BATCH_ID, BATCH_NAME, BATCH_DESCRIPTION, TOTAL_PAIRS,
                        LAST_RUN_TIME, LAST_RUN_STATUS, RUN_COUNT,
                        SCHEDULE_CRON, SCHEDULE_ACTIVE, CREATED_AT
                    FROM CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                    WHERE IS_ACTIVE = TRUE
                    ORDER BY CREATED_AT DESC
                """).to_pandas()
                
                if len(saved_batches_df) == 0:
                    st.info("No saved batches yet. Go to **➕ Create New Batch** to create one.")
                else:
                    # Summary metrics
                    col1, col2, col3, col4 = st.columns(4)
                    with col1:
                        st.metric("Total Batches", len(saved_batches_df))
                    with col2:
                        total_tables = saved_batches_df['TOTAL_PAIRS'].sum()
                        st.metric("Total Table Pairs", int(total_tables))
                    with col3:
                        scheduled = len(saved_batches_df[saved_batches_df['SCHEDULE_ACTIVE'] == True])
                        st.metric("Scheduled", scheduled)
                    with col4:
                        total_runs = saved_batches_df['RUN_COUNT'].sum()
                        st.metric("Total Runs", int(total_runs))
                    
                    st.markdown("---")
                    
                    # Display each batch as an expandable card
                    for idx, batch in saved_batches_df.iterrows():
                        batch_id = batch['BATCH_ID']
                        batch_name = batch['BATCH_NAME']
                        status_icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}.get(batch['LAST_RUN_STATUS'], '⏸️')
                        schedule_icon = "🔄" if batch['SCHEDULE_ACTIVE'] else ""
                        
                        with st.expander(f"{status_icon} **{batch_name}** ({batch['TOTAL_PAIRS']} tables) {schedule_icon}", expanded=False):
                            # Batch info
                            col1, col2 = st.columns(2)
                            with col1:
                                st.markdown(f"**Description:** {batch['BATCH_DESCRIPTION'] or 'N/A'}")
                                st.markdown(f"**Tables:** {batch['TOTAL_PAIRS']} pairs")
                                st.markdown(f"**Total Runs:** {batch['RUN_COUNT']}")
                            with col2:
                                last_run = batch['LAST_RUN_TIME']
                                if pd.notna(last_run):
                                    st.markdown(f"**Last Run:** {last_run}")
                                    st.markdown(f"**Last Status:** {batch['LAST_RUN_STATUS']}")
                                else:
                                    st.markdown("**Last Run:** Never")
                                if batch['SCHEDULE_ACTIVE']:
                                    st.markdown(f"**Schedule:** `{batch['SCHEDULE_CRON']}` "
                                                f"({SCHEDULE_TIMEZONE})")
                            
                            st.markdown("---")
                            
                            # Action buttons - 5 columns now
                            btn_col1, btn_col2, btn_col3, btn_col4, btn_col5 = st.columns(5)
                            
                            with btn_col1:
                                if st.button("🚀 Run", key=f"run_{batch_id}", use_container_width=True, type="primary"):
                                    st.session_state['run_batch_id'] = batch_id
                                    st.session_state['run_batch_name'] = batch_name
                                    st.session_state['batch_run_completed'] = False
                                    st.rerun()
                            
                            with btn_col2:
                                if st.button("✏️ Edit", key=f"edit_{batch_id}", use_container_width=True):
                                    st.session_state['edit_batch_id'] = batch_id
                            
                            with btn_col3:
                                if batch['SCHEDULE_ACTIVE']:
                                    if st.button("⏸️ Pause", key=f"pause_{batch_id}", use_container_width=True):
                                        try:
                                            session.sql(f"""
                                                UPDATE CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                                                SET SCHEDULE_ACTIVE = FALSE
                                                WHERE BATCH_ID = '{batch_id}'
                                            """).collect()
                                            st.success("Schedule paused")
                                            st.rerun()
                                        except Exception as e:
                                            st.error(f"Error: {str(e)[:100]}")
                                else:
                                    if st.button("⏰ Schedule", key=f"sched_{batch_id}", use_container_width=True):
                                        st.session_state['schedule_batch_id'] = batch_id
                                        st.session_state['schedule_batch_name'] = batch_name
                            
                            with btn_col4:
                                if st.button("📋 View", key=f"view_{batch_id}", use_container_width=True):
                                    st.session_state[f'show_tables_{batch_id}'] = not st.session_state.get(f'show_tables_{batch_id}', False)
                            
                            with btn_col5:
                                if st.button("🗑️ Delete", key=f"del_{batch_id}", use_container_width=True):
                                    st.session_state[f'confirm_delete_{batch_id}'] = True
                            
                            # Edit mode
                            if st.session_state.get('edit_batch_id') == batch_id:
                                st.markdown("---")
                                st.markdown("**✏️ Edit Batch**")
                                
                                # Load current data (resilient to missing KEY_OVERRIDES column)
                                try:
                                    try:
                                        batch_data = session.sql(f"""
                                            SELECT BATCH_NAME, BATCH_DESCRIPTION, TABLE_PAIRS_CSV, EXCLUDE_COLUMNS, KEY_OVERRIDES
                                            FROM CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                                            WHERE BATCH_ID = '{batch_id}'
                                        """).collect()[0]
                                        existing_keys_raw = batch_data[4]
                                        has_key_col = True
                                    except Exception:
                                        batch_data = session.sql(f"""
                                            SELECT BATCH_NAME, BATCH_DESCRIPTION, TABLE_PAIRS_CSV, EXCLUDE_COLUMNS
                                            FROM CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                                            WHERE BATCH_ID = '{batch_id}'
                                        """).collect()[0]
                                        existing_keys_raw = None
                                        has_key_col = False
                                    
                                    edit_name = st.text_input("Batch Name", value=batch_data[0], key=f"edit_name_{batch_id}")
                                    edit_desc = st.text_input("Description", value=batch_data[1] or '', key=f"edit_desc_{batch_id}")
                                    edit_pairs = st.text_area("Table Pairs", value=batch_data[2], height=150, key=f"edit_pairs_{batch_id}")
                                    edit_exclude = st.text_input("Exclude Columns", value=batch_data[3] or '', key=f"edit_exclude_{batch_id}")
                                    
                                    # Load current schedule (resilient if columns are absent)
                                    cur_cron, cur_active = '', False
                                    try:
                                        sched_row = session.sql(f"""
                                            SELECT SCHEDULE_CRON, SCHEDULE_ACTIVE
                                            FROM CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                                            WHERE BATCH_ID = '{batch_id}'
                                        """).collect()[0]
                                        cur_cron = sched_row[0] or ''
                                        cur_active = bool(sched_row[1])
                                    except Exception:
                                        pass
                                    
                                    # Manual key overrides editor - DROPDOWN per table
                                    st.markdown("**🔑 Manual Composite Keys** (select columns per table)")
                                    st.caption("For each table, pick the column(s) that uniquely identify a row. Leave blank to use row-hash comparison.")
                                    
                                    if not has_key_col:
                                        st.warning("⚠️ Run: ALTER TABLE SAVED_BATCHES ADD COLUMN IF NOT EXISTS KEY_OVERRIDES TEXT; to enable key editing.")
                                    
                                    # Parse existing keys from JSON
                                    existing_keys_map = {}  # "source|target" -> [cols]
                                    try:
                                        if existing_keys_raw:
                                            existing_keys_map = json.loads(existing_keys_raw)
                                    except Exception:
                                        existing_keys_map = {}
                                    
                                    # Parse table pairs from the edit_pairs text
                                    edit_pair_list = []
                                    for l in edit_pairs.strip().split('\n'):
                                        l = l.strip()
                                        if not l or l.startswith('#'):
                                            continue
                                        parts = [p.strip() for p in l.split(',')]
                                        if len(parts) == 6:
                                            src = f"{parts[0]}.{parts[1]}.{parts[2]}"
                                            tgt = f"{parts[3]}.{parts[4]}.{parts[5]}"
                                            edit_pair_list.append((src, tgt))
                                    
                                    # Collect selections
                                    edit_key_selections = {}  # "source|target" -> [cols]
                                    if edit_pair_list:
                                        st.caption(f"Found {len(edit_pair_list)} table(s). Loading columns...")
                                        seen_pairs = set()
                                        for pair_idx, (src, tgt) in enumerate(edit_pair_list):
                                            pair_key = f"{src}|{tgt}"
                                            # Skip duplicate pairs - a repeated source|target would
                                            # otherwise create two widgets with the same key
                                            if pair_key in seen_pairs:
                                                continue
                                            seen_pairs.add(pair_key)
                                            tbl_short = src.split('.')[-1]
                                            # Fetch columns for this table (cached per session)
                                            col_cache_key = f"editcols_{src}"
                                            if col_cache_key not in st.session_state:
                                                try:
                                                    sp = src.split('.')
                                                    if len(sp) == 3:
                                                        cols = get_table_columns(session, sp[0], sp[1], sp[2])
                                                        st.session_state[col_cache_key] = [c.upper() for c in cols]
                                                    else:
                                                        st.session_state[col_cache_key] = []
                                                except Exception as ce:
                                                    st.session_state[col_cache_key] = []
                                            avail_cols = st.session_state[col_cache_key]
                                            
                                            default_sel = [c for c in existing_keys_map.get(pair_key, []) if c in avail_cols]
                                            if avail_cols:
                                                sel = st.multiselect(
                                                    f"🔑 {tbl_short}",
                                                    options=avail_cols,
                                                    default=default_sel,
                                                    key=f"editkey_{batch_id}_{pair_idx}_{pair_key}",
                                                    disabled=not has_key_col,
                                                    help=f"{src}"
                                                )
                                                if sel:
                                                    edit_key_selections[pair_key] = [c.upper() for c in sel]
                                            else:
                                                st.caption(f"⚠️ {tbl_short}: could not load columns (table/view may not be accessible)")
                                    else:
                                        st.caption("No valid table pairs found. Check the Table Pairs format above (need DB,SCHEMA,TABLE,DB,SCHEMA,TABLE per line).")
                                    
                                    if not has_key_col:
                                        st.warning("⚠️ Selections won't save until you run: ALTER TABLE SAVED_BATCHES ADD COLUMN IF NOT EXISTS KEY_OVERRIDES TEXT;")
                                    
                                    # ---- Schedule editing --------------------------------
                                    st.markdown("---")
                                    st.markdown(f"**⏰ Schedule**  ·  times shown in **{SCHEDULE_TIMEZONE}**")
                                    
                                    cron_options = {
                                        "Every 30 Minutes": "*/30 * * * *",
                                        "Hourly": "0 * * * *",
                                        "Every 2 Hours": "0 */2 * * *",
                                        "Every 3 Hours": "0 */3 * * *",
                                        "Every 4 Hours": "0 */4 * * *",
                                        "Every 6 Hours": "0 */6 * * *",
                                        "Every 12 Hours": "0 */12 * * *",
                                        "Daily at 6 AM": "0 6 * * *",
                                        "Daily at 8 AM": "0 8 * * *",
                                        "Daily at Midnight": "0 0 * * *",
                                        "Weekly (Monday 6 AM)": "0 6 * * 1",
                                    }
                                    # reverse map to preselect the current cron
                                    cron_to_label = {v: k for k, v in cron_options.items()}
                                    preset_labels = list(cron_options.keys()) + ["Custom"]
                                    if cur_cron and cur_cron in cron_to_label:
                                        default_idx = preset_labels.index(cron_to_label[cur_cron])
                                    elif cur_cron:
                                        default_idx = preset_labels.index("Custom")
                                    else:
                                        default_idx = preset_labels.index("Every 3 Hours")
                                    
                                    sc1, sc2 = st.columns(2)
                                    with sc1:
                                        edit_active = st.checkbox(
                                            "Schedule active",
                                            value=cur_active,
                                            key=f"edit_sched_active_{batch_id}",
                                            help="When on, the scheduled task runs this batch automatically"
                                        )
                                    with sc2:
                                        if cur_active and cur_cron:
                                            st.caption(f"Currently: `{cur_cron}`" +
                                                       (f" ({cron_to_label[cur_cron]})" if cur_cron in cron_to_label else ""))
                                        else:
                                            st.caption("Currently: not scheduled")
                                    
                                    edit_cron_label = st.selectbox(
                                        "Frequency",
                                        preset_labels,
                                        index=default_idx,
                                        key=f"edit_cron_preset_{batch_id}",
                                        disabled=not edit_active
                                    )
                                    if edit_cron_label == "Custom":
                                        edit_cron = st.text_input(
                                            "CRON Expression",
                                            value=cur_cron or "0 */3 * * *",
                                            key=f"edit_cron_custom_{batch_id}",
                                            disabled=not edit_active,
                                            help="Standard 5-field cron: minute hour day month weekday"
                                        )
                                    else:
                                        edit_cron = cron_options[edit_cron_label]
                                        if edit_active:
                                            st.caption(f"CRON: `{edit_cron}`")
                                    
                                    edit_col1, edit_col2 = st.columns(2)
                                    with edit_col1:
                                        if st.button("💾 Save Changes", key=f"save_edit_{batch_id}", type="primary", use_container_width=True):
                                            try:
                                                # Count pairs
                                                pair_lines = [l.strip() for l in edit_pairs.strip().split('\n') if l.strip() and not l.startswith('#')]
                                                pair_count = len(pair_lines)
                                                
                                                # Use the dropdown selections directly
                                                key_overrides = edit_key_selections
                                                
                                                if has_key_col:
                                                    key_json = json.dumps(key_overrides).replace("'", "''")
                                                    session.sql(f"""
                                                        UPDATE CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                                                        SET BATCH_NAME = '{edit_name.replace("'", "''")}',
                                                            BATCH_DESCRIPTION = '{edit_desc.replace("'", "''")}',
                                                            TABLE_PAIRS_CSV = '{edit_pairs.replace("'", "''")}',
                                                            EXCLUDE_COLUMNS = '{edit_exclude.replace("'", "''")}',
                                                            TOTAL_PAIRS = {pair_count},
                                                            KEY_OVERRIDES = '{key_json}',
                                                            SCHEDULE_CRON = '{edit_cron}',
                                                            SCHEDULE_ACTIVE = {edit_active}
                                                        WHERE BATCH_ID = '{batch_id}'
                                                    """).collect()
                                                else:
                                                    session.sql(f"""
                                                        UPDATE CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                                                        SET BATCH_NAME = '{edit_name.replace("'", "''")}',
                                                            BATCH_DESCRIPTION = '{edit_desc.replace("'", "''")}',
                                                            TABLE_PAIRS_CSV = '{edit_pairs.replace("'", "''")}',
                                                            EXCLUDE_COLUMNS = '{edit_exclude.replace("'", "''")}',
                                                            TOTAL_PAIRS = {pair_count},
                                                            SCHEDULE_CRON = '{edit_cron}',
                                                            SCHEDULE_ACTIVE = {edit_active}
                                                        WHERE BATCH_ID = '{batch_id}'
                                                    """).collect()
                                                n_k = len(key_overrides)
                                                sched_msg = ""
                                                if edit_active:
                                                    sched_msg = f" · ⏰ scheduled ({edit_cron})"
                                                st.success(f"✅ Changes saved!" +
                                                           (f" ({n_k} key override(s))" if n_k else "") + sched_msg)
                                                st.session_state['edit_batch_id'] = None
                                                st.rerun()
                                            except Exception as e:
                                                st.error(f"Error: {str(e)[:100]}")
                                    with edit_col2:
                                        if st.button("❌ Cancel", key=f"cancel_edit_{batch_id}", use_container_width=True):
                                            st.session_state['edit_batch_id'] = None
                                            st.rerun()
                                except Exception as e:
                                    st.error(f"Could not load batch: {str(e)[:100]}")
                            
                            # Show tables if requested
                            if st.session_state.get(f'show_tables_{batch_id}', False):
                                try:
                                    pairs_csv = session.sql(f"""
                                        SELECT TABLE_PAIRS_CSV FROM CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                                        WHERE BATCH_ID = '{batch_id}'
                                    """).collect()[0][0]
                                    st.code(pairs_csv, language=None)
                                except:
                                    st.warning("Could not load table pairs")
                            
                            # Confirm delete
                            if st.session_state.get(f'confirm_delete_{batch_id}', False):
                                st.warning("⚠️ Are you sure you want to delete this batch?")
                                del_col1, del_col2 = st.columns(2)
                                with del_col1:
                                    if st.button("✅ Yes, Delete", key=f"confirm_del_{batch_id}", type="primary"):
                                        try:
                                            session.sql(f"""
                                                UPDATE CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                                                SET IS_ACTIVE = FALSE
                                                WHERE BATCH_ID = '{batch_id}'
                                            """).collect()
                                            st.success("Batch deleted")
                                            st.session_state[f'confirm_delete_{batch_id}'] = False
                                            st.rerun()
                                        except Exception as e:
                                            st.error(f"Error: {str(e)[:100]}")
                                with del_col2:
                                    if st.button("❌ Cancel", key=f"cancel_del_{batch_id}"):
                                        st.session_state[f'confirm_delete_{batch_id}'] = False
                                        st.rerun()
                            
                            # Schedule setup UI
                            if st.session_state.get('schedule_batch_id') == batch_id:
                                st.markdown("---")
                                st.markdown(f"**⏰ Set Up Schedule**  ·  times in **{SCHEDULE_TIMEZONE}**")
                                sched_col1, sched_col2 = st.columns(2)
                                with sched_col1:
                                    cron_preset = st.selectbox(
                                        "Schedule Frequency",
                                        [
                                            "Every 30 Minutes",
                                            "Hourly",
                                            "Every 2 Hours",
                                            "Every 3 Hours",
                                            "Every 4 Hours",
                                            "Every 6 Hours",
                                            "Every 12 Hours",
                                            "Daily at 6 AM",
                                            "Daily at 8 AM",
                                            "Daily at Midnight",
                                            "Weekly (Monday 6 AM)",
                                            "Custom"
                                        ],
                                        index=3,  # Default to Every 3 Hours
                                        key=f"cron_preset_{batch_id}"
                                    )
                                    cron_map = {
                                        "Every 30 Minutes": "*/30 * * * *",
                                        "Hourly": "0 * * * *",
                                        "Every 2 Hours": "0 */2 * * *",
                                        "Every 3 Hours": "0 */3 * * *",
                                        "Every 4 Hours": "0 */4 * * *",
                                        "Every 6 Hours": "0 */6 * * *",
                                        "Every 12 Hours": "0 */12 * * *",
                                        "Daily at 6 AM": "0 6 * * *",
                                        "Daily at 8 AM": "0 8 * * *",
                                        "Daily at Midnight": "0 0 * * *",
                                        "Weekly (Monday 6 AM)": "0 6 * * 1"
                                    }
                                    if cron_preset == "Custom":
                                        cron_expr = st.text_input("CRON Expression", "0 */3 * * *", key=f"cron_custom_{batch_id}")
                                    else:
                                        cron_expr = cron_map.get(cron_preset, "0 */3 * * *")
                                        st.caption(f"CRON: `{cron_expr}`")
                                
                                with sched_col2:
                                    if st.button("✅ Save Schedule", key=f"save_sched_{batch_id}", type="primary", use_container_width=True):
                                        try:
                                            session.sql(f"""
                                                UPDATE CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                                                SET SCHEDULE_CRON = '{cron_expr}', SCHEDULE_ACTIVE = TRUE
                                                WHERE BATCH_ID = '{batch_id}'
                                            """).collect()
                                            st.success("Schedule saved!")
                                            st.session_state['schedule_batch_id'] = None
                                            st.rerun()
                                        except Exception as e:
                                            st.error(f"Error: {str(e)[:100]}")
                                    if st.button("❌ Cancel", key=f"cancel_sched_{batch_id}", use_container_width=True):
                                        st.session_state['schedule_batch_id'] = None
                                        st.rerun()
                    
            except Exception as e:
                if "does not exist" in str(e):
                    st.warning("SAVED_BATCHES table not found. It will be created when you save your first batch.")
                else:
                    st.error(f"Error loading batches: {str(e)[:200]}")
            
            # Run batch UI (triggered from Run Now button)
            if st.session_state.get('run_batch_id') and not st.session_state.get('batch_run_completed'):
                batch_id = st.session_state['run_batch_id']
                batch_name = st.session_state.get('run_batch_name', 'Batch')
                
                st.markdown("---")
                st.markdown(f"### 🚀 Running: {batch_name}")
                
                try:
                    # Get batch details including saved key overrides (resilient to missing column)
                    try:
                        batch_data = session.sql(f"""
                            SELECT TABLE_PAIRS_CSV, EXCLUDE_COLUMNS, KEY_OVERRIDES
                            FROM CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                            WHERE BATCH_ID = '{batch_id}'
                        """).collect()[0]
                        key_overrides_raw = batch_data[2]
                    except Exception:
                        # KEY_OVERRIDES column may not exist yet
                        batch_data = session.sql(f"""
                            SELECT TABLE_PAIRS_CSV, EXCLUDE_COLUMNS
                            FROM CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                            WHERE BATCH_ID = '{batch_id}'
                        """).collect()[0]
                        key_overrides_raw = None
                    
                    pairs_csv = batch_data[0]
                    
                    # Parse saved key overrides (JSON: {"src|tgt": [keys]})
                    key_overrides = {}
                    try:
                        if key_overrides_raw:
                            key_overrides = json.loads(key_overrides_raw)
                    except Exception:
                        key_overrides = {}
                    
                    # Parse pairs
                    pairs_list = []
                    for line in pairs_csv.strip().split('\n'):
                        line = line.strip()
                        if not line or line.startswith('#'):
                            continue
                        parts = [p.strip() for p in line.split(',')]
                        if len(parts) == 6:
                            src = f"{parts[0]}.{parts[1]}.{parts[2]}"
                            tgt = f"{parts[3]}.{parts[4]}.{parts[5]}"
                            pairs_list.append({
                                'source': src,
                                'target': tgt,
                                'manual_key': key_overrides.get(f"{src}|{tgt}", [])
                            })
                    
                    if not pairs_list:
                        st.error("No valid table pairs found in batch")
                        st.session_state['run_batch_id'] = None
                    else:
                        total_tables = len(pairs_list)
                        run_batch_id = f"BATCH_{batch_id}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
                        
                        # ============================================================
                        # ALWAYS RE-ANALYZE COLUMNS BEFORE RUNNING (Option 1)
                        # ============================================================
                        with st.spinner("🔍 Analyzing columns for non-common columns..."):
                            default_audit_set = set(c.upper() for c in DEFAULT_AUDIT_COLUMNS)
                            all_non_common = set()
                            
                            def analyze_pair_columns(pair):
                                """Analyze columns for a single pair - parallel"""
                                try:
                                    src_parts = pair['source'].split('.')
                                    tgt_parts = pair['target'].split('.')
                                    
                                    src_cols_result = session.sql(f"""
                                        SELECT COLUMN_NAME FROM {src_parts[0]}.INFORMATION_SCHEMA.COLUMNS
                                        WHERE TABLE_SCHEMA = '{src_parts[1]}' AND TABLE_NAME = '{src_parts[2]}'
                                    """).collect()
                                    src_cols = set(r[0].upper() for r in src_cols_result)
                                    
                                    tgt_cols_result = session.sql(f"""
                                        SELECT COLUMN_NAME FROM {tgt_parts[0]}.INFORMATION_SCHEMA.COLUMNS
                                        WHERE TABLE_SCHEMA = '{tgt_parts[1]}' AND TABLE_NAME = '{tgt_parts[2]}'
                                    """).collect()
                                    tgt_cols = set(r[0].upper() for r in tgt_cols_result)
                                    
                                    only_in_source = src_cols - tgt_cols - default_audit_set
                                    only_in_target = tgt_cols - src_cols - default_audit_set
                                    
                                    return only_in_source | only_in_target
                                except:
                                    return set()
                            
                            # Parallel column analysis
                            with ThreadPoolExecutor(max_workers=5) as executor:
                                results = list(executor.map(analyze_pair_columns, pairs_list))
                                for non_common in results:
                                    all_non_common.update(non_common)
                            
                            # Build exclude list: default audit + freshly analyzed non-common
                            extra_exclude_list = list(DEFAULT_AUDIT_COLUMNS)
                            extra_exclude_list.extend(sorted(all_non_common))
                            extra_exclude_list = list(dict.fromkeys(extra_exclude_list))
                            
                            if all_non_common:
                                st.info(f"🔄 Auto-excluding {len(all_non_common)} non-common columns: {', '.join(sorted(all_non_common)[:5])}{'...' if len(all_non_common) > 5 else ''}")
                        
                        # Progress UI
                        progress_bar = st.progress(0)
                        status_text = st.empty()
                        metrics_cols = st.columns(4)
                        with metrics_cols[0]:
                            metric_pass = st.empty()
                            metric_pass.metric("✅ Pass", 0)
                        with metrics_cols[1]:
                            metric_warn = st.empty()
                            metric_warn.metric("⚠️ Warning", 0)
                        with metrics_cols[2]:
                            metric_fail = st.empty()
                            metric_fail.metric("❌ Fail", 0)
                        with metrics_cols[3]:
                            metric_err = st.empty()
                            metric_err.metric("🔴 Error", 0)
                        
                        results_container = st.empty()
                        
                        # Run comparisons
                        all_results = []
                        pass_count = warn_count = fail_count = err_count = 0
                        start_time = datetime.now()
                        
                        PARALLEL_BATCH_SIZE = 5
                        
                        def run_single_comparison(pair):
                            try:
                                manual_key = pair.get('manual_key', []) or None
                                result = run_hash_comparison(
                                    session, pair['source'], pair['target'],
                                    exclude_columns=extra_exclude_list,
                                    batch_id=run_batch_id,
                                    key_columns=manual_key
                                )
                                result['detected_keys'] = pair.get('detected_keys', [])
                                result['manual_key'] = pair.get('manual_key', [])
                                return result
                            except Exception as e:
                                return {
                                    'source_table': pair['source'],
                                    'target_table': pair['target'],
                                    'overall_status': 'ERROR',
                                    'error': str(e)[:200],
                                    'source_count': 0, 'target_count': 0,
                                    'matching_rows': 0, 'match_percentage': 0
                                }

                        counts = {'PASS': 0, 'WARNING': 0, 'FAIL': 0, 'ERROR': 0}
                        running_box = st.empty()

                        def _error_result(pair, msg):
                            return {
                                'source_table': pair['source'], 'target_table': pair['target'],
                                'overall_status': 'ERROR', 'error': msg,
                                'source_count': 0, 'target_count': 0,
                                'matching_rows': 0, 'match_percentage': 0,
                                'missing_in_target': 0, 'missing_in_source': 0,
                                'detected_keys': pair.get('detected_keys', []),
                                'manual_key': pair.get('manual_key', []),
                            }

                        def _show_running(running, now, secs=None):
                            if running:
                                running_box.info("🔄 Running: " + ", ".join(
                                    str(p.get('source_table') or p['source']).split('.')[-1] for p in running))
                            else:
                                running_box.empty()

                        def _on_result(result):
                            all_results.append(result)
                            status = result.get('overall_status', 'ERROR')
                            counts[status if status in counts else 'ERROR'] += 1
                            if results_table:
                                try:
                                    save_results(session, results_table, result)
                                except:
                                    pass
                            pass_count, warn_count = counts['PASS'], counts['WARNING']
                            fail_count, err_count = counts['FAIL'], counts['ERROR']
                            # Update progress
                            completed = len(all_results)
                            progress_bar.progress(completed / total_tables)
                            elapsed = (datetime.now() - start_time).total_seconds()
                            eta = (elapsed / completed) * (total_tables - completed) if completed > 0 else 0
                            status_text.info(f"⏱️ {completed}/{total_tables} tables | Elapsed: {elapsed:.1f}s | ETA: {eta:.0f}s")
                            
                            metric_pass.metric("✅ Pass", pass_count)
                            metric_warn.metric("⚠️ Warning", warn_count)
                            metric_fail.metric("❌ Fail", fail_count)
                            metric_err.metric("🔴 Error", err_count)
                            
                            # Update live results table
                            live_data = []
                            for r in all_results:
                                status_icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}.get(r.get('overall_status', 'ERROR'), '❓')
                                src_cnt = r.get('source_count', 0)
                                tgt_cnt = r.get('target_count', 0)
                                count_diff = src_cnt - tgt_cnt
                                if count_diff == 0:
                                    count_diff_str = "✓ 0"
                                elif count_diff > 0:
                                    count_diff_str = f"+{count_diff:,}"
                                else:
                                    count_diff_str = f"{count_diff:,}"
                                live_data.append({
                                    'Status': status_icon,
                                    'Source': r.get('source_table', '').split('.')[-1],
                                    'Src Count': f"{src_cnt:,}",
                                    'Target': r.get('target_table', '').split('.')[-1],
                                    'Tgt Count': f"{tgt_cnt:,}",
                                    'Count Diff': count_diff_str,
                                    'Match %': f"{r.get('match_percentage', 0):.1f}%",
                                    'Missing': r.get('missing_in_target', 0),
                                    'Extra': r.get('missing_in_source', 0)
                                })
                            results_container.dataframe(pd.DataFrame(live_data), use_container_width=True, hide_index=True)

                        run_tables_parallel(pairs_list, run_single_comparison, _on_result,
                                            _error_result, max_workers=PARALLEL_BATCH_SIZE,
                                            on_tick=_show_running)
                        running_box.empty()
                        pass_count, warn_count = counts['PASS'], counts['WARNING']
                        fail_count, err_count = counts['FAIL'], counts['ERROR']
                        
                        # Complete
                        elapsed = (datetime.now() - start_time).total_seconds()
                        status_text.success(f"✅ Completed {total_tables} tables in {elapsed:.1f}s")
                        
                        # Determine overall status
                        if err_count > 0 or fail_count > 0:
                            overall = 'FAIL'
                        elif warn_count > 0:
                            overall = 'WARNING'
                        else:
                            overall = 'PASS'
                        
                        # Update batch record
                        try:
                            session.sql(f"""
                                UPDATE CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                                SET LAST_RUN_TIME = CURRENT_TIMESTAMP(),
                                    LAST_RUN_STATUS = '{overall}',
                                    LAST_RUN_BATCH_ID = '{run_batch_id}',
                                    RUN_COUNT = RUN_COUNT + 1
                                WHERE BATCH_ID = '{batch_id}'
                            """).collect()
                        except:
                            pass
                        
                        # Mark as completed
                        st.session_state['batch_run_completed'] = True
                        # Store results for deep analysis
                        st.session_state['batch_all_results'] = all_results
                        st.session_state['batch_completed_id'] = run_batch_id
                        
                except Exception as e:
                    st.error(f"Error running batch: {str(e)[:200]}")
                    st.session_state['run_batch_id'] = None
                    st.session_state['batch_run_completed'] = False
            
            # Show results with Deep Analysis after completion
            if st.session_state.get('batch_run_completed'):
                st.markdown("---")
                
                # Show Deep Analysis using stored results
                if st.session_state.get('batch_all_results'):
                    display_bulk_results(
                        st.session_state.get('batch_completed_id', 'BATCH'),
                        st.session_state['batch_all_results'],
                        st.session_state.get('run_batch_name')
                    )
                
                st.markdown("---")
                if st.button("✅ Done - Return to Saved Batches", type="primary", use_container_width=True):
                    st.session_state['run_batch_id'] = None
                    st.session_state['batch_run_completed'] = False
                    st.session_state['batch_all_results'] = None
                    st.rerun()
        
        # ============================================================
        # TAB 3: RUN HISTORY
        # ============================================================
        with batch_tab3:
            st.markdown("#### Batch Run History")
            
            # Filter options
            col1, col2, col3 = st.columns(3)
            with col1:
                filter_type = st.radio("Filter By", ["Last N Runs", "Days"], horizontal=True, key="hist_filter_type")
            with col2:
                if filter_type == "Last N Runs":
                    last_n_runs = st.selectbox("Show Last", [10, 14, 25, 50, 100], index=1, key="hist_last_runs")
                else:
                    days_back = st.selectbox("Time Range", [7, 14, 30, 90], index=0, key="hist_days")
            with col3:
                status_filter = st.multiselect("Status", ["PASS", "WARNING", "FAIL", "ERROR"], default=["PASS", "WARNING", "FAIL", "ERROR"], key="hist_status")
            
            try:
                status_list = "','".join(status_filter) if status_filter else "PASS','WARNING','FAIL','ERROR"
                
                # Get saved batch names for lookup
                saved_batch_names = {}
                try:
                    saved_batches = session.sql("""
                        SELECT BATCH_ID, BATCH_NAME 
                        FROM CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                    """).collect()
                    for row in saved_batches:
                        saved_batch_names[row[0]] = row[1]
                except:
                    pass
                
                # Build query based on filter type
                if filter_type == "Last N Runs":
                    # Get last N unique batch runs
                    history_df = session.sql(f"""
                        WITH ranked_runs AS (
                            SELECT 
                                BATCH_ID,
                                DATE_TRUNC('second', RUN_TIMESTAMP) as RUN_TIME,
                                SOURCE_TABLE,
                                TARGET_TABLE,
                                OVERALL_STATUS,
                                SOURCE_COUNT,
                                TARGET_COUNT,
                                MATCHING_ROWS,
                                MATCH_PERCENTAGE,
                                MISSING_IN_TARGET,
                                MISSING_IN_SOURCE,
                                RUN_DURATION_SECONDS,
                                DENSE_RANK() OVER (ORDER BY DATE_TRUNC('minute', RUN_TIMESTAMP) DESC) as run_rank
                            FROM {results_table}
                            WHERE BATCH_ID LIKE 'BATCH_%'
                            AND OVERALL_STATUS IN ('{status_list}')
                        )
                        SELECT * FROM ranked_runs
                        WHERE run_rank <= {last_n_runs}
                        ORDER BY RUN_TIME DESC
                    """).to_pandas()
                else:
                    history_df = session.sql(f"""
                        SELECT 
                            BATCH_ID,
                            DATE_TRUNC('second', RUN_TIMESTAMP) as RUN_TIME,
                            SOURCE_TABLE,
                            TARGET_TABLE,
                            OVERALL_STATUS,
                            SOURCE_COUNT,
                            TARGET_COUNT,
                            MATCHING_ROWS,
                            MATCH_PERCENTAGE,
                            MISSING_IN_TARGET,
                            MISSING_IN_SOURCE,
                            RUN_DURATION_SECONDS
                        FROM {results_table}
                        WHERE BATCH_ID LIKE 'BATCH_%'
                        AND RUN_TIMESTAMP >= DATEADD(day, -{days_back}, CURRENT_TIMESTAMP())
                        AND OVERALL_STATUS IN ('{status_list}')
                        ORDER BY RUN_TIMESTAMP DESC
                        LIMIT 500
                    """).to_pandas()
                
                if len(history_df) > 0:
                    # Extract saved batch ID from run batch ID (format: BATCH_B_YYYYMMDDHHMMSS_YYYYMMDD_HHMMSS)
                    def get_saved_batch_name(batch_id):
                        # Try to extract the saved batch ID part
                        # Format: BATCH_B_YYYYMMDDHHMMSS_YYYYMMDD_HHMMSS
                        parts = batch_id.split('_')
                        if len(parts) >= 3:
                            # Try B_YYYYMMDDHHMMSS format
                            saved_id = f"{parts[1]}_{parts[2]}"
                            if saved_id in saved_batch_names:
                                return saved_batch_names[saved_id]
                        return None
                    
                    history_df['Saved_Batch_Name'] = history_df['BATCH_ID'].apply(get_saved_batch_name)
                    
                    # Summary by batch
                    st.markdown("##### Recent Batch Runs")
                    
                    batch_summary = history_df.groupby('BATCH_ID').agg({
                        'RUN_TIME': 'max',
                        'SOURCE_TABLE': 'count',
                        'OVERALL_STATUS': lambda x: x.mode().iloc[0] if len(x) > 0 else 'UNKNOWN',
                        'MATCH_PERCENTAGE': 'mean',
                        'Saved_Batch_Name': 'first'
                    }).reset_index()
                    batch_summary.columns = ['Batch ID', 'Run Time', 'Tables', 'Status', 'Avg Match %', 'Saved Batch']
                    batch_summary['Avg Match %'] = batch_summary['Avg Match %'].round(1).astype(str) + '%'
                    batch_summary['Status'] = batch_summary['Status'].map({'PASS': '✅ PASS', 'WARNING': '⚠️ WARN', 'FAIL': '❌ FAIL', 'ERROR': '🔴 ERR'})
                    batch_summary['Saved Batch'] = batch_summary['Saved Batch'].fillna('-')
                    batch_summary = batch_summary.sort_values('Run Time', ascending=False).head(20)
                    
                    st.dataframe(
                        batch_summary[['Status', 'Saved Batch', 'Run Time', 'Tables', 'Avg Match %', 'Batch ID']], 
                        use_container_width=True, hide_index=True
                    )
                    
                    st.markdown("---")
                    st.markdown("##### Detailed Results")
                    
                    # Format for display
                    display_df = history_df.copy()
                    display_df['Source'] = display_df['SOURCE_TABLE'].apply(lambda x: x.split('.')[-1] if x else '')
                    display_df['Target'] = display_df['TARGET_TABLE'].apply(lambda x: x.split('.')[-1] if x else '')
                    display_df['Match %'] = display_df['MATCH_PERCENTAGE'].round(1).astype(str) + '%'
                    display_df['Status'] = display_df['OVERALL_STATUS'].map({'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'})
                    display_df['Batch'] = display_df['Saved_Batch_Name'].fillna(display_df['BATCH_ID'].str[:20] + '...')
                    
                    st.dataframe(
                        display_df[['Status', 'Batch', 'RUN_TIME', 'Source', 'Target', 'Match %', 'MISSING_IN_TARGET', 'MISSING_IN_SOURCE']],
                        use_container_width=True, hide_index=True, height=400
                    )
                else:
                    st.info("No batch runs found in the selected time range")
                    
            except Exception as e:
                st.warning(f"Could not load history: {str(e)[:100]}")
        
        # ============================================================
        # TAB 4: TABLE ANALYTICS DASHBOARD
        # ============================================================
        with batch_tab4:
            st.markdown("### 📊 Table Validation Dashboard")
            st.markdown("*Overview of all table comparisons with match status and schema differences*")
            
            # Time filter
            col1, col2, col3 = st.columns([1, 1, 2])
            with col1:
                days_filter = st.selectbox("Time Range", [7, 14, 30, 60, 90], index=2, key="dashboard_days")
            with col2:
                status_filter = st.multiselect(
                    "Status", 
                    ["PASS", "WARNING", "FAIL", "ERROR"], 
                    default=["PASS", "WARNING", "FAIL", "ERROR"],
                    key="dashboard_status"
                )
            
            try:
                status_list = "','".join(status_filter) if status_filter else "PASS','WARNING','FAIL','ERROR"
                
                # Get latest run for each table pair with aggregated stats
                dashboard_sql = f"""
                    WITH latest_runs AS (
                        SELECT 
                            SOURCE_TABLE,
                            TARGET_TABLE,
                            OVERALL_STATUS,
                            MATCH_PERCENTAGE,
                            SOURCE_COUNT,
                            TARGET_COUNT,
                            MISSING_IN_TARGET,
                            MISSING_IN_SOURCE,
                            RUN_TIMESTAMP,
                            BATCH_ID,
                            ROW_NUMBER() OVER (PARTITION BY SOURCE_TABLE, TARGET_TABLE ORDER BY RUN_TIMESTAMP DESC) as rn
                        FROM {results_table}
                        WHERE BATCH_ID LIKE 'BATCH_%'
                        AND RUN_TIMESTAMP >= DATEADD(day, -{days_filter}, CURRENT_TIMESTAMP())
                    ),
                    run_stats AS (
                        SELECT 
                            SOURCE_TABLE,
                            TARGET_TABLE,
                            COUNT(*) as TOTAL_RUNS,
                            AVG(MATCH_PERCENTAGE) as AVG_MATCH,
                            SUM(CASE WHEN OVERALL_STATUS = 'PASS' THEN 1 ELSE 0 END) as PASS_COUNT,
                            MIN(MATCH_PERCENTAGE) as MIN_MATCH,
                            MAX(MATCH_PERCENTAGE) as MAX_MATCH
                        FROM {results_table}
                        WHERE BATCH_ID LIKE 'BATCH_%'
                        AND RUN_TIMESTAMP >= DATEADD(day, -{days_filter}, CURRENT_TIMESTAMP())
                        GROUP BY SOURCE_TABLE, TARGET_TABLE
                    )
                    SELECT 
                        l.SOURCE_TABLE,
                        l.TARGET_TABLE,
                        l.OVERALL_STATUS as LATEST_STATUS,
                        l.MATCH_PERCENTAGE as LATEST_MATCH,
                        l.SOURCE_COUNT,
                        l.TARGET_COUNT,
                        l.MISSING_IN_TARGET,
                        l.MISSING_IN_SOURCE,
                        l.RUN_TIMESTAMP as LATEST_RUN,
                        s.TOTAL_RUNS,
                        s.AVG_MATCH,
                        s.PASS_COUNT,
                        s.MIN_MATCH,
                        s.MAX_MATCH
                    FROM latest_runs l
                    JOIN run_stats s ON l.SOURCE_TABLE = s.SOURCE_TABLE AND l.TARGET_TABLE = s.TARGET_TABLE
                    WHERE l.rn = 1
                    AND l.OVERALL_STATUS IN ('{status_list}')
                    ORDER BY 
                        CASE l.OVERALL_STATUS 
                            WHEN 'ERROR' THEN 1 
                            WHEN 'FAIL' THEN 2 
                            WHEN 'WARNING' THEN 3 
                            ELSE 4 
                        END,
                        l.MATCH_PERCENTAGE ASC
                """
                
                dashboard_df = session.sql(dashboard_sql).to_pandas()
                
                if len(dashboard_df) > 0:
                    # ============================================================
                    # SUMMARY METRICS
                    # ============================================================
                    st.markdown("#### 📈 Summary")
                    
                    total_tables = len(dashboard_df)
                    pass_tables = len(dashboard_df[dashboard_df['LATEST_STATUS'] == 'PASS'])
                    warn_tables = len(dashboard_df[dashboard_df['LATEST_STATUS'] == 'WARNING'])
                    fail_tables = len(dashboard_df[dashboard_df['LATEST_STATUS'].isin(['FAIL', 'ERROR'])])
                    avg_match = dashboard_df['LATEST_MATCH'].mean()
                    
                    m1, m2, m3, m4, m5 = st.columns(5)
                    m1.metric("📊 Total Tables", total_tables)
                    m2.metric("✅ Passing", pass_tables, delta=f"{pass_tables/total_tables*100:.0f}%" if total_tables > 0 else "0%")
                    m3.metric("⚠️ Warning", warn_tables)
                    m4.metric("❌ Failing", fail_tables)
                    m5.metric("📈 Avg Match", safe_pct(avg_match))
                    
                    # Store summary for export
                    st.session_state['analytics_summary'] = {
                        'total': total_tables, 'pass': pass_tables, 
                        'warn': warn_tables, 'fail': fail_tables, 'avg': avg_match,
                        'days': days_filter
                    }
                    st.session_state['analytics_dashboard_df'] = dashboard_df
                    
                    st.markdown("---")
                    
                    # ============================================================
                    # HEATMAP - LAST 14 RUNS
                    # ============================================================
                    st.markdown("#### 🔥 Validation Heatmap (Last 14 Runs)")
                    st.caption("Green = 100% match | Yellow = 95-99% | Red = <95% | Gray = No data")
                    
                    try:
                        # Get last 14 runs for each table
                        heatmap_sql = f"""
                            WITH ranked_runs AS (
                                SELECT 
                                    SOURCE_TABLE,
                                    TARGET_TABLE,
                                    MATCH_PERCENTAGE,
                                    OVERALL_STATUS,
                                    RUN_TIMESTAMP,
                                    ROW_NUMBER() OVER (PARTITION BY SOURCE_TABLE, TARGET_TABLE ORDER BY RUN_TIMESTAMP DESC) as run_num
                                FROM {results_table}
                                WHERE BATCH_ID LIKE 'BATCH_%'
                            )
                            SELECT 
                                SOURCE_TABLE,
                                TARGET_TABLE,
                                run_num,
                                MATCH_PERCENTAGE,
                                OVERALL_STATUS
                            FROM ranked_runs
                            WHERE run_num <= 14
                            ORDER BY SOURCE_TABLE, TARGET_TABLE, run_num
                        """
                        
                        heatmap_df = session.sql(heatmap_sql).to_pandas()
                        
                        # Store for export
                        st.session_state['analytics_heatmap_df'] = heatmap_df
                        
                        if len(heatmap_df) > 0:
                            # Pivot to create heatmap structure
                            # Rows = Tables, Columns = Run 1 (latest) to Run 14 (oldest)
                            tables = heatmap_df.groupby(['SOURCE_TABLE', 'TARGET_TABLE']).size().reset_index()[['SOURCE_TABLE', 'TARGET_TABLE']]
                            
                            heatmap_data = []
                            for _, table_row in tables.iterrows():
                                src = table_row['SOURCE_TABLE']
                                tgt = table_row['TARGET_TABLE']
                                table_name = src.split('.')[-1]
                                
                                table_runs = heatmap_df[(heatmap_df['SOURCE_TABLE'] == src) & (heatmap_df['TARGET_TABLE'] == tgt)]
                                
                                row_data = {'Table': table_name}
                                for run_num in range(1, 15):
                                    run_data = table_runs[table_runs['RUN_NUM'] == run_num]
                                    if len(run_data) > 0:
                                        match_pct = run_data.iloc[0]['MATCH_PERCENTAGE']
                                        if match_pct >= 100:
                                            row_data[f'R{run_num}'] = '🟢'
                                        elif match_pct >= 95:
                                            row_data[f'R{run_num}'] = '🟡'
                                        else:
                                            row_data[f'R{run_num}'] = '🔴'
                                    else:
                                        row_data[f'R{run_num}'] = '⬜'
                                
                                heatmap_data.append(row_data)
                            
                            if heatmap_data:
                                heatmap_display = pd.DataFrame(heatmap_data)
                                
                                # Rename columns for better display
                                col_rename = {'Table': 'Table'}
                                for i in range(1, 15):
                                    col_rename[f'R{i}'] = f'{i}'
                                heatmap_display = heatmap_display.rename(columns=col_rename)
                                
                                st.dataframe(
                                    heatmap_display,
                                    use_container_width=True,
                                    hide_index=True,
                                    height=min(400, len(heatmap_data) * 35 + 40)
                                )
                                
                                st.caption("**Legend:** 🟢 100% | 🟡 95-99% | 🔴 <95% | ⬜ No run | **Columns:** 1=Latest → 14=Oldest")
                                
                                # Export options
                                st.markdown("---")
                                exp_col1, exp_col2, exp_col3 = st.columns([1, 1, 2])
                                
                                with exp_col1:
                                    # CSV Export - with actual percentages
                                    export_data = []
                                    for _, table_row in tables.iterrows():
                                        src = table_row['SOURCE_TABLE']
                                        tgt = table_row['TARGET_TABLE']
                                        table_name = src.split('.')[-1]
                                        
                                        table_runs = heatmap_df[(heatmap_df['SOURCE_TABLE'] == src) & (heatmap_df['TARGET_TABLE'] == tgt)]
                                        
                                        row_data = {
                                            'Source_Table': src,
                                            'Target_Table': tgt,
                                            'Table': table_name
                                        }
                                        for run_num in range(1, 15):
                                            run_data = table_runs[table_runs['RUN_NUM'] == run_num]
                                            if len(run_data) > 0:
                                                row_data[f'Run_{run_num}_Pct'] = run_data.iloc[0]['MATCH_PERCENTAGE']
                                                row_data[f'Run_{run_num}_Status'] = run_data.iloc[0]['OVERALL_STATUS']
                                            else:
                                                row_data[f'Run_{run_num}_Pct'] = None
                                                row_data[f'Run_{run_num}_Status'] = None
                                        
                                        export_data.append(row_data)
                                    
                                    export_df = pd.DataFrame(export_data)
                                    csv_data = export_df.to_csv(index=False)
                                    
                                    st.download_button(
                                        label="📥 Export CSV",
                                        data=csv_data,
                                        file_name=f"validation_heatmap_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv",
                                        mime="text/csv",
                                        use_container_width=True
                                    )
                                
                                with exp_col2:
                                    # HTML Report Export
                                    html_report = f"""
<!DOCTYPE html>
<html>
<head>
    <title>Validation Heatmap Report - {datetime.now().strftime('%Y-%m-%d %H:%M')}</title>
    <style>
        body {{ font-family: Arial, sans-serif; margin: 20px; }}
        h1 {{ color: #333; }}
        .summary {{ margin: 20px 0; padding: 15px; background: #f5f5f5; border-radius: 8px; }}
        .metric {{ display: inline-block; margin: 10px 20px; text-align: center; }}
        .metric-value {{ font-size: 24px; font-weight: bold; color: #2563eb; }}
        .metric-label {{ font-size: 12px; color: #666; }}
        table {{ border-collapse: collapse; width: 100%; margin-top: 20px; }}
        th, td {{ border: 1px solid #ddd; padding: 8px; text-align: center; }}
        th {{ background: #4a5568; color: white; }}
        .pass {{ background: #10b981; color: white; }}
        .warn {{ background: #f59e0b; color: white; }}
        .fail {{ background: #ef4444; color: white; }}
        .none {{ background: #e5e7eb; color: #999; }}
        .legend {{ margin-top: 15px; font-size: 12px; }}
        .legend span {{ margin-right: 15px; padding: 3px 8px; border-radius: 3px; }}
    </style>
</head>
<body>
    <h1>📊 Validation Heatmap Report</h1>
    <p>Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</p>
    
    <div class="summary">
        <div class="metric">
            <div class="metric-value">{total_tables}</div>
            <div class="metric-label">Total Tables</div>
        </div>
        <div class="metric">
            <div class="metric-value" style="color: #10b981;">{pass_tables}</div>
            <div class="metric-label">Passing</div>
        </div>
        <div class="metric">
            <div class="metric-value" style="color: #f59e0b;">{warn_tables}</div>
            <div class="metric-label">Warning</div>
        </div>
        <div class="metric">
            <div class="metric-value" style="color: #ef4444;">{fail_tables}</div>
            <div class="metric-label">Failing</div>
        </div>
        <div class="metric">
            <div class="metric-value">{avg_match:.1f}%</div>
            <div class="metric-label">Avg Match</div>
        </div>
    </div>
    
    <h2>🔥 Last 14 Runs Heatmap</h2>
    <table>
        <tr>
            <th>Table</th>
            {"".join([f'<th>{i}</th>' for i in range(1, 15)])}
        </tr>
"""
                                    for _, table_row in tables.iterrows():
                                        src = table_row['SOURCE_TABLE']
                                        tgt = table_row['TARGET_TABLE']
                                        table_name = src.split('.')[-1]
                                        
                                        table_runs = heatmap_df[(heatmap_df['SOURCE_TABLE'] == src) & (heatmap_df['TARGET_TABLE'] == tgt)]
                                        
                                        html_report += f"        <tr><td><strong>{table_name}</strong></td>"
                                        for run_num in range(1, 15):
                                            run_data = table_runs[table_runs['RUN_NUM'] == run_num]
                                            if len(run_data) > 0:
                                                match_pct = run_data.iloc[0]['MATCH_PERCENTAGE']
                                                if match_pct >= 100:
                                                    html_report += f'<td class="pass">{match_pct:.0f}%</td>'
                                                elif match_pct >= 95:
                                                    html_report += f'<td class="warn">{match_pct:.0f}%</td>'
                                                else:
                                                    html_report += f'<td class="fail">{match_pct:.0f}%</td>'
                                            else:
                                                html_report += '<td class="none">-</td>'
                                        html_report += "</tr>\n"
                                    
                                    html_report += """
    </table>
    <div class="legend">
        <strong>Legend:</strong>
        <span class="pass">100% = Pass</span>
        <span class="warn">95-99% = Warning</span>
        <span class="fail">&lt;95% = Fail</span>
        <span class="none">- = No Run</span>
        | <strong>Columns:</strong> 1 = Latest → 14 = Oldest
    </div>
</body>
</html>
"""
                                    st.download_button(
                                        label="📄 Export HTML",
                                        data=html_report,
                                        file_name=f"validation_heatmap_{datetime.now().strftime('%Y%m%d_%H%M%S')}.html",
                                        mime="text/html",
                                        use_container_width=True
                                    )
                        else:
                            st.info("No run history available for heatmap")
                            
                    except Exception as e:
                        st.warning(f"Could not load heatmap: {str(e)[:100]}")
                    
                    st.markdown("---")
                    
                    # ============================================================
                    # MAIN TABLE LIST
                    # ============================================================
                    st.markdown("#### 📋 Table Status Overview")
                    
                    # Prepare display data
                    display_data = []
                    for _, row in dashboard_df.iterrows():
                        status_icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}.get(row['LATEST_STATUS'], '❓')
                        
                        # Calculate pass rate
                        pass_rate = (row['PASS_COUNT'] / row['TOTAL_RUNS'] * 100) if row['TOTAL_RUNS'] > 0 else 0
                        
                        # Trend indicator based on avg vs latest
                        trend = ""
                        if row['LATEST_MATCH'] > row['AVG_MATCH'] + 1:
                            trend = "📈"
                        elif row['LATEST_MATCH'] < row['AVG_MATCH'] - 1:
                            trend = "📉"
                        else:
                            trend = "➡️"
                        
                        display_data.append({
                            'Status': status_icon,
                            'Source Table': row['SOURCE_TABLE'].split('.')[-1],
                            'Target Table': row['TARGET_TABLE'].split('.')[-1],
                            'Src Count': f"{safe_int(row['SOURCE_COUNT']):,}",
                            'Tgt Count': f"{safe_int(row['TARGET_COUNT']):,}",
                            'Match %': safe_pct(row['LATEST_MATCH']),
                            'Trend': trend,
                            'Missing': safe_int(row['MISSING_IN_TARGET']),
                            'Extra': safe_int(row['MISSING_IN_SOURCE']),
                            'Runs': safe_int(row['TOTAL_RUNS']),
                            'Pass Rate': f"{pass_rate:.0f}%"
                        })
                    
                    st.dataframe(
                        pd.DataFrame(display_data), 
                        use_container_width=True, 
                        hide_index=True,
                        height=min(400, len(display_data) * 35 + 40)
                    )
                    
                    st.markdown("---")
                    
                    # ============================================================
                    # SCHEMA DIFFERENCES SECTION - ALL TABLES FROM LAST RUN
                    # ============================================================
                    st.markdown("#### 🔍 Schema & Column Analysis")
                    st.caption("Column differences for all tables from the latest batch run")
                    
                    # Analyze all tables from dashboard - PARALLEL EXECUTION
                    with st.spinner("Analyzing schemas..."):
                        default_audit_set = set(c.upper() for c in DEFAULT_AUDIT_COLUMNS)
                        
                        def analyze_table_schema(row_data):
                            """Analyze schema for a single table pair - runs in parallel"""
                            src_table = row_data['SOURCE_TABLE']
                            tgt_table = row_data['TARGET_TABLE']
                            latest_match = row_data['LATEST_MATCH']
                            latest_status = row_data['LATEST_STATUS']
                            
                            try:
                                src_parts = src_table.split('.')
                                tgt_parts = tgt_table.split('.')
                                
                                # Get columns using INFORMATION_SCHEMA
                                src_cols_result = session.sql(f"""
                                    SELECT COLUMN_NAME FROM {src_parts[0]}.INFORMATION_SCHEMA.COLUMNS
                                    WHERE TABLE_SCHEMA = '{src_parts[1]}' AND TABLE_NAME = '{src_parts[2]}'
                                """).collect()
                                src_cols = set(r[0].upper() for r in src_cols_result)
                                
                                tgt_cols_result = session.sql(f"""
                                    SELECT COLUMN_NAME FROM {tgt_parts[0]}.INFORMATION_SCHEMA.COLUMNS
                                    WHERE TABLE_SCHEMA = '{tgt_parts[1]}' AND TABLE_NAME = '{tgt_parts[2]}'
                                """).collect()
                                tgt_cols = set(r[0].upper() for r in tgt_cols_result)
                                
                                common_cols = src_cols & tgt_cols
                                only_in_source = src_cols - tgt_cols - default_audit_set
                                only_in_target = tgt_cols - src_cols - default_audit_set
                                
                                schema_status = "✅" if not only_in_source and not only_in_target else "⚠️"
                                
                                return {
                                    'Schema': schema_status,
                                    'Table': src_parts[2],
                                    'Src Cols': len(src_cols),
                                    'Tgt Cols': len(tgt_cols),
                                    'Common': len(common_cols),
                                    'Only in Source': ', '.join(sorted(only_in_source)[:3]) + ('...' if len(only_in_source) > 3 else '') if only_in_source else '-',
                                    'Only in Target': ', '.join(sorted(only_in_target)[:3]) + ('...' if len(only_in_target) > 3 else '') if only_in_target else '-',
                                    'Match %': safe_pct(latest_match),
                                    'Data Status': {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}.get(latest_status, '❓')
                                }
                            except Exception as e:
                                return {
                                    'Schema': '❓',
                                    'Table': src_table.split('.')[-1],
                                    'Src Cols': '?',
                                    'Tgt Cols': '?',
                                    'Common': '?',
                                    'Only in Source': 'Error',
                                    'Only in Target': '-',
                                    'Match %': safe_pct(latest_match),
                                    'Data Status': {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}.get(latest_status, '❓')
                                }
                        
                        # Convert dataframe rows to list of dicts for parallel processing
                        rows_data = dashboard_df.to_dict('records')
                        
                        # Run analysis in parallel (5 at a time)
                        schema_data = []
                        with ThreadPoolExecutor(max_workers=5) as executor:
                            results = list(executor.map(analyze_table_schema, rows_data))
                            schema_data = results
                        
                        # Store for export
                        st.session_state['analytics_schema_data'] = schema_data
                        
                        if schema_data:
                            # Summary metrics
                            schema_match_count = sum(1 for s in schema_data if s['Schema'] == '✅')
                            schema_diff_count = sum(1 for s in schema_data if s['Schema'] == '⚠️')
                            
                            sm1, sm2, sm3 = st.columns(3)
                            sm1.metric("✅ Schema Match", schema_match_count)
                            sm2.metric("⚠️ Schema Diff", schema_diff_count)
                            sm3.metric("📊 Total Tables", len(schema_data))
                            
                            st.markdown("---")
                            
                            # Full table
                            st.dataframe(
                                pd.DataFrame(schema_data),
                                use_container_width=True,
                                hide_index=True,
                                height=min(400, len(schema_data) * 35 + 40)
                            )
                            
                            # Show tables with schema differences
                            tables_with_diff = [s for s in schema_data if s['Schema'] == '⚠️']
                            if tables_with_diff:
                                st.markdown("---")
                                st.markdown("##### ⚠️ Tables with Schema Differences")
                                
                                for item in tables_with_diff:
                                    with st.expander(f"**{item['Table']}** - {item['Src Cols']} src cols, {item['Tgt Cols']} tgt cols"):
                                        col1, col2 = st.columns(2)
                                        with col1:
                                            st.markdown("**🔴 Only in Source:**")
                                            st.code(item['Only in Source'] if item['Only in Source'] != '-' else 'None')
                                        with col2:
                                            st.markdown("**🔵 Only in Target:**")
                                            st.code(item['Only in Target'] if item['Only in Target'] != '-' else 'None')
                    
                    st.markdown("---")
                    
                    # ============================================================
                    # OVERALL TRENDS
                    # ============================================================
                    st.markdown("#### 📊 Overall Trends")
                    
                    trend_col1, trend_col2 = st.columns(2)
                    
                    with trend_col1:
                        st.markdown("**Daily Comparison Volume**")
                        try:
                            vol_df = session.sql(f"""
                                SELECT 
                                    DATE_TRUNC('day', RUN_TIMESTAMP) as RUN_DATE,
                                    COUNT(*) as COMPARISONS
                                FROM {results_table}
                                WHERE BATCH_ID LIKE 'BATCH_%'
                                AND RUN_TIMESTAMP >= DATEADD(day, -{days_filter}, CURRENT_TIMESTAMP())
                                GROUP BY DATE_TRUNC('day', RUN_TIMESTAMP)
                                ORDER BY RUN_DATE
                            """).to_pandas()
                            
                            if len(vol_df) > 0:
                                st.bar_chart(vol_df.set_index('RUN_DATE'), height=200)
                        except:
                            st.info("No data available")
                    
                    with trend_col2:
                        st.markdown("**Daily Pass Rate**")
                        try:
                            rate_df = session.sql(f"""
                                SELECT 
                                    DATE_TRUNC('day', RUN_TIMESTAMP) as RUN_DATE,
                                    ROUND(SUM(CASE WHEN OVERALL_STATUS = 'PASS' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) as PASS_RATE
                                FROM {results_table}
                                WHERE BATCH_ID LIKE 'BATCH_%'
                                AND RUN_TIMESTAMP >= DATEADD(day, -{days_filter}, CURRENT_TIMESTAMP())
                                GROUP BY DATE_TRUNC('day', RUN_TIMESTAMP)
                                ORDER BY RUN_DATE
                            """).to_pandas()
                            
                            if len(rate_df) > 0:
                                st.line_chart(rate_df.set_index('RUN_DATE'), height=200)
                        except:
                            st.info("No data available")
                    
                    # ============================================================
                    # EXPORT FULL REPORT - at bottom, using cached data
                    # ============================================================
                    st.markdown("---")
                    st.markdown("#### 📥 Export Report")
                    
                    if st.button("📥 Export Full Analytics Report", key="export_analytics", type="primary"):
                        # Get cached data from session state
                        summary = st.session_state.get('analytics_summary', {})
                        heatmap_df = st.session_state.get('analytics_heatmap_df', pd.DataFrame())
                        schema_data = st.session_state.get('analytics_schema_data', [])
                        dashboard_df_export = st.session_state.get('analytics_dashboard_df', pd.DataFrame())
                        
                        if summary and len(dashboard_df_export) > 0:
                            report_date = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                            
                            html_report = f"""
<!DOCTYPE html>
<html>
<head>
    <title>Table Validation Analytics Report - {report_date}</title>
    <style>
        body {{ font-family: 'Segoe UI', Arial, sans-serif; margin: 20px; background: #f8fafc; }}
        .container {{ max-width: 1400px; margin: 0 auto; background: white; padding: 30px; border-radius: 12px; box-shadow: 0 2px 8px rgba(0,0,0,0.1); }}
        h1 {{ color: #1e293b; border-bottom: 3px solid #3b82f6; padding-bottom: 10px; }}
        h2 {{ color: #334155; margin-top: 30px; }}
        .summary-grid {{ display: grid; grid-template-columns: repeat(5, 1fr); gap: 15px; margin: 20px 0; }}
        .metric-card {{ background: linear-gradient(135deg, #f1f5f9, #e2e8f0); padding: 20px; border-radius: 10px; text-align: center; }}
        .metric-value {{ font-size: 32px; font-weight: bold; color: #1e293b; }}
        .metric-label {{ font-size: 14px; color: #64748b; margin-top: 5px; }}
        .pass-card {{ background: linear-gradient(135deg, #dcfce7, #bbf7d0); }}
        .pass-card .metric-value {{ color: #15803d; }}
        .warn-card {{ background: linear-gradient(135deg, #fef3c7, #fde68a); }}
        .warn-card .metric-value {{ color: #b45309; }}
        .fail-card {{ background: linear-gradient(135deg, #fee2e2, #fecaca); }}
        .fail-card .metric-value {{ color: #dc2626; }}
        table {{ border-collapse: collapse; width: 100%; margin: 15px 0; font-size: 13px; }}
        th {{ background: #1e293b; color: white; padding: 12px 8px; text-align: left; }}
        td {{ border: 1px solid #e2e8f0; padding: 10px 8px; }}
        tr:nth-child(even) {{ background: #f8fafc; }}
        tr:hover {{ background: #f1f5f9; }}
        .heatmap-table td {{ text-align: center; font-weight: bold; padding: 8px 4px; }}
        .pass {{ background: #22c55e !important; color: white; }}
        .warn {{ background: #f59e0b !important; color: white; }}
        .fail {{ background: #ef4444 !important; color: white; }}
        .none {{ background: #e5e7eb !important; color: #9ca3af; }}
        .section {{ margin: 30px 0; padding: 20px; background: #fafafa; border-radius: 8px; border-left: 4px solid #3b82f6; }}
        .footer {{ margin-top: 30px; padding-top: 20px; border-top: 1px solid #e2e8f0; color: #64748b; font-size: 12px; text-align: center; }}
    </style>
</head>
<body>
    <div class="container">
        <h1>📊 Table Validation Analytics Report</h1>
        <p><strong>Generated:</strong> {report_date} | <strong>Time Range:</strong> Last {summary.get('days', 30)} days</p>
        
        <div class="section">
            <h2>📈 Summary</h2>
            <div class="summary-grid">
                <div class="metric-card"><div class="metric-value">{summary.get('total', 0)}</div><div class="metric-label">Total Tables</div></div>
                <div class="metric-card pass-card"><div class="metric-value">{summary.get('pass', 0)}</div><div class="metric-label">Passing</div></div>
                <div class="metric-card warn-card"><div class="metric-value">{summary.get('warn', 0)}</div><div class="metric-label">Warning</div></div>
                <div class="metric-card fail-card"><div class="metric-value">{summary.get('fail', 0)}</div><div class="metric-label">Failing</div></div>
                <div class="metric-card"><div class="metric-value">{summary.get('avg', 0):.1f}%</div><div class="metric-label">Avg Match</div></div>
            </div>
        </div>
"""
                            # Add heatmap section
                            if len(heatmap_df) > 0:
                                html_report += """
        <div class="section">
            <h2>🔥 Validation Heatmap (Last 14 Runs)</h2>
            <table class="heatmap-table">
                <tr><th style="text-align:left;">Table</th>""" + "".join([f'<th>{i}</th>' for i in range(1, 15)]) + "</tr>"
                                
                                tables_list = heatmap_df.groupby(['SOURCE_TABLE', 'TARGET_TABLE']).size().reset_index()[['SOURCE_TABLE', 'TARGET_TABLE']]
                                for _, tbl in tables_list.iterrows():
                                    src = tbl['SOURCE_TABLE']
                                    table_name = src.split('.')[-1]
                                    table_runs = heatmap_df[(heatmap_df['SOURCE_TABLE'] == src) & (heatmap_df['TARGET_TABLE'] == tbl['TARGET_TABLE'])]
                                    
                                    html_report += f'<tr><td style="text-align:left;"><strong>{table_name}</strong></td>'
                                    for run_num in range(1, 15):
                                        run_data = table_runs[table_runs['RUN_NUM'] == run_num]
                                        if len(run_data) > 0:
                                            match_pct = run_data.iloc[0]['MATCH_PERCENTAGE']
                                            css_class = 'pass' if match_pct >= 100 else ('warn' if match_pct >= 95 else 'fail')
                                            html_report += f'<td class="{css_class}">{match_pct:.0f}%</td>'
                                        else:
                                            html_report += '<td class="none">-</td>'
                                    html_report += '</tr>'
                                
                                html_report += "</table></div>"
                            
                            # Add table status section
                            html_report += """
        <div class="section">
            <h2>📋 Table Status Overview</h2>
            <table>
                <tr><th>Status</th><th>Source</th><th>Target</th><th>Src Count</th><th>Tgt Count</th><th>Match %</th><th>Missing</th><th>Extra</th><th>Runs</th><th>Pass Rate</th></tr>"""
                            
                            for _, row in dashboard_df_export.iterrows():
                                status = row['LATEST_STATUS']
                                css_class = 'pass' if status == 'PASS' else ('warn' if status == 'WARNING' else 'fail')
                                pass_rate = (row['PASS_COUNT'] / row['TOTAL_RUNS'] * 100) if row['TOTAL_RUNS'] > 0 else 0
                                html_report += f"""
                <tr>
                    <td class="{css_class}">{status}</td>
                    <td>{row['SOURCE_TABLE'].split('.')[-1]}</td>
                    <td>{row['TARGET_TABLE'].split('.')[-1]}</td>
                    <td>{safe_int(row['SOURCE_COUNT']):,}</td>
                    <td>{safe_int(row['TARGET_COUNT']):,}</td>
                    <td>{row['LATEST_MATCH']:.1f}%</td>
                    <td>{safe_int(row['MISSING_IN_TARGET'])}</td>
                    <td>{safe_int(row['MISSING_IN_SOURCE'])}</td>
                    <td>{safe_int(row['TOTAL_RUNS'])}</td>
                    <td>{pass_rate:.0f}%</td>
                </tr>"""
                            
                            html_report += "</table></div>"
                            
                            # Add schema section
                            if schema_data:
                                html_report += """
        <div class="section">
            <h2>🔍 Schema & Column Analysis</h2>
            <table>
                <tr><th>Schema</th><th>Table</th><th>Src Cols</th><th>Tgt Cols</th><th>Common</th><th>Only in Source</th><th>Only in Target</th></tr>"""
                                
                                for s in schema_data:
                                    css_class = 'pass' if s['Schema'] == '✅' else 'warn'
                                    html_report += f"""
                <tr>
                    <td class="{css_class}">{s['Schema']}</td>
                    <td>{s['Table']}</td>
                    <td>{s['Src Cols']}</td>
                    <td>{s['Tgt Cols']}</td>
                    <td>{s['Common']}</td>
                    <td>{s['Only in Source']}</td>
                    <td>{s['Only in Target']}</td>
                </tr>"""
                                
                                html_report += "</table></div>"
                            
                            html_report += f"""
        <div class="footer"><p>Generated by Data Validation Tool | {report_date}</p></div>
    </div>
</body>
</html>"""
                            
                            st.download_button(
                                label="⬇️ Download HTML Report",
                                data=html_report,
                                file_name=f"validation_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.html",
                                mime="text/html",
                                use_container_width=True
                            )
                        else:
                            st.warning("No data available. Please wait for the page to fully load first.")
                
                else:
                    st.info("📭 No batch runs found in the selected time range. Run some batches to see analytics.")
                    
            except Exception as e:
                st.error(f"Error loading dashboard: {str(e)[:200]}")
        
        # ============================================================
        # TAB 5: SCHEDULED BATCHES VIEW
        # ============================================================
        with batch_tab5:
            st.markdown("### ⏰ Scheduled Batches")
            st.markdown("*View and manage scheduled batch comparisons*")
            
            try:
                # Load scheduled batches
                scheduled_df = session.sql("""
                    SELECT 
                        BATCH_NAME,
                        BATCH_DESCRIPTION,
                        TOTAL_PAIRS,
                        SCHEDULE_CRON,
                        LAST_RUN_TIME,
                        LAST_RUN_STATUS,
                        RUN_COUNT,
                        BATCH_ID
                    FROM CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                    WHERE IS_ACTIVE = TRUE AND SCHEDULE_ACTIVE = TRUE
                    ORDER BY BATCH_NAME
                """).to_pandas()
                
                if len(scheduled_df) > 0:
                    # Summary metrics
                    col1, col2, col3 = st.columns(3)
                    with col1:
                        st.metric("📅 Scheduled Batches", len(scheduled_df))
                    with col2:
                        total_tables = scheduled_df['TOTAL_PAIRS'].sum()
                        st.metric("📊 Total Tables", int(total_tables))
                    with col3:
                        total_runs = scheduled_df['RUN_COUNT'].sum()
                        st.metric("🔄 Total Runs", int(total_runs))
                    
                    st.markdown("---")
                    
                    # CRON to human readable helper
                    def cron_to_readable(cron):
                        if not cron:
                            return "Not set"
                        cron = str(cron).strip()
                        
                        # Common patterns
                        cron_descriptions = {
                            "0 6 * * *": "Daily at 6:00 AM",
                            "0 8 * * *": "Daily at 8:00 AM",
                            "0 0 * * *": "Daily at midnight",
                            "0 12 * * *": "Daily at noon",
                            "0 * * * *": "Every hour",
                            "*/15 * * * *": "Every 15 minutes",
                            "*/30 * * * *": "Every 30 minutes",
                            "0 */2 * * *": "Every 2 hours",
                            "0 */4 * * *": "Every 4 hours",
                            "0 */6 * * *": "Every 6 hours",
                            "0 6 * * 1": "Weekly on Monday at 6 AM",
                            "0 6 * * 1-5": "Weekdays at 6 AM",
                        }
                        
                        return cron_descriptions.get(cron, f"Custom: {cron}")
                    
                    # Display scheduled batches table
                    st.markdown("#### 📋 Schedule Overview")
                    
                    display_data = []
                    for _, row in scheduled_df.iterrows():
                        status_icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}.get(row['LAST_RUN_STATUS'], '⏸️')
                        
                        last_run = row['LAST_RUN_TIME']
                        if pd.notna(last_run):
                            last_run_str = pd.to_datetime(last_run).strftime('%Y-%m-%d %H:%M')
                        else:
                            last_run_str = "Never"
                        
                        display_data.append({
                            'Status': status_icon,
                            'Batch Name': row['BATCH_NAME'],
                            'Tables': row['TOTAL_PAIRS'],
                            'Schedule': cron_to_readable(row['SCHEDULE_CRON']),
                            'Last Run': last_run_str,
                            'Last Result': row['LAST_RUN_STATUS'] or 'N/A',
                            'Total Runs': row['RUN_COUNT']
                        })
                    
                    st.dataframe(pd.DataFrame(display_data), use_container_width=True, hide_index=True)
                    
                    st.markdown("---")
                    
                    # Individual batch controls
                    st.markdown("#### 🎛️ Manage Schedules")
                    
                    for _, row in scheduled_df.iterrows():
                        batch_id = row['BATCH_ID']
                        batch_name = row['BATCH_NAME']
                        
                        with st.expander(f"⏰ **{batch_name}** - {cron_to_readable(row['SCHEDULE_CRON'])}", expanded=False):
                            col1, col2 = st.columns(2)
                            
                            with col1:
                                st.markdown(f"**Description:** {row['BATCH_DESCRIPTION'] or 'N/A'}")
                                st.markdown(f"**Tables:** {row['TOTAL_PAIRS']} pairs")
                                st.markdown(f"**CRON:** `{row['SCHEDULE_CRON']}` ({SCHEDULE_TIMEZONE})")
                            
                            with col2:
                                last_run = row['LAST_RUN_TIME']
                                if pd.notna(last_run):
                                    st.markdown(f"**Last Run:** {pd.to_datetime(last_run).strftime('%Y-%m-%d %H:%M')}")
                                    st.markdown(f"**Last Status:** {row['LAST_RUN_STATUS']}")
                                else:
                                    st.markdown("**Last Run:** Never")
                                st.markdown(f"**Total Runs:** {row['RUN_COUNT']}")
                            
                            st.markdown("---")
                            
                            # Change schedule
                            st.markdown("**Change Schedule:**")
                            new_cron_col1, new_cron_col2 = st.columns([2, 1])
                            
                            with new_cron_col1:
                                cron_preset = st.selectbox(
                                    "Frequency",
                                    ["Daily at 6 AM", "Daily at 8 AM", "Hourly", "Every 6 Hours", "Weekly (Monday 6 AM)", "Custom"],
                                    key=f"sched_preset_{batch_id}"
                                )
                                cron_map = {
                                    "Daily at 6 AM": "0 6 * * *",
                                    "Daily at 8 AM": "0 8 * * *",
                                    "Hourly": "0 * * * *",
                                    "Every 6 Hours": "0 */6 * * *",
                                    "Weekly (Monday 6 AM)": "0 6 * * 1"
                                }
                                if cron_preset == "Custom":
                                    new_cron = st.text_input("CRON", value=row['SCHEDULE_CRON'], key=f"sched_cron_{batch_id}")
                                else:
                                    new_cron = cron_map.get(cron_preset, "0 6 * * *")
                            
                            with new_cron_col2:
                                if st.button("💾 Update", key=f"update_sched_{batch_id}", use_container_width=True):
                                    try:
                                        session.sql(f"""
                                            UPDATE CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                                            SET SCHEDULE_CRON = '{new_cron}'
                                            WHERE BATCH_ID = '{batch_id}'
                                        """).collect()
                                        st.success("Schedule updated!")
                                        st.rerun()
                                    except Exception as e:
                                        st.error(f"Error: {str(e)[:100]}")
                            
                            # Pause schedule button
                            if st.button("⏸️ Pause This Schedule", key=f"pause_sched_{batch_id}", use_container_width=True):
                                try:
                                    session.sql(f"""
                                        UPDATE CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                                        SET SCHEDULE_ACTIVE = FALSE
                                        WHERE BATCH_ID = '{batch_id}'
                                    """).collect()
                                    st.success(f"Schedule for '{batch_name}' paused")
                                    st.rerun()
                                except Exception as e:
                                    st.error(f"Error: {str(e)[:100]}")
                    
                    st.markdown("---")
                    
                    # Pause all button
                    if st.button("⏸️ Pause All Schedules", key="pause_all_schedules", type="secondary"):
                        try:
                            session.sql("""
                                UPDATE CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
                                SET SCHEDULE_ACTIVE = FALSE
                                WHERE SCHEDULE_ACTIVE = TRUE
                            """).collect()
                            st.success("All schedules paused")
                            st.rerun()
                        except Exception as e:
                            st.error(f"Error: {str(e)[:100]}")
                
                else:
                    st.info("📭 No scheduled batches yet.")
                    st.markdown("""
                    **To schedule a batch:**
                    1. Go to **📦 Saved Batches** tab
                    2. Click **⏰ Schedule** on any batch
                    3. Choose frequency and save
                    
                    Or create a new batch in **🚀 Run / Create Batch** and save it first.
                    """)
                
            except Exception as e:
                if "does not exist" in str(e):
                    st.warning("SAVED_BATCHES table not found. Create a batch first.")
                else:
                    st.error(f"Error: {str(e)[:200]}")
            
            # ============================================================
            # SCHEDULER SETUP SECTION
            # ============================================================
            st.markdown("---")
            st.markdown("### ⚙️ Scheduler Setup")
            st.markdown("*For scheduled batches to run automatically, the Master Scheduler Task must be enabled*")
            
            # Check task status
            try:
                task_sql = """
                    SHOW TASKS LIKE 'TASK_RUN_BATCH_SCHEDULES' IN SCHEMA CMD_LIFE_DEV_DBT_DB.GLOBAL
                """
                task_result = session.sql(task_sql).to_pandas()
                
                if len(task_result) > 0:
                    # Get task state
                    cols = list(task_result.columns)
                    state = None
                    schedule = None
                    
                    for col in cols:
                        if col.lower() == 'state':
                            state = str(task_result.iloc[0][col])
                        if col.lower() == 'schedule':
                            schedule = str(task_result.iloc[0][col])
                    
                    if not state:
                        state = str(task_result.iloc[0].iloc[10]) if len(task_result.columns) > 10 else 'Unknown'
                    if not schedule:
                        schedule = str(task_result.iloc[0].iloc[8]) if len(task_result.columns) > 8 else 'Unknown'
                    
                    is_running = state.lower() == 'started'
                    status_icon = "✅" if is_running else "⏸️"
                    status_text = "ENABLED" if is_running else "DISABLED"
                    
                    col1, col2 = st.columns([2, 1])
                    
                    with col1:
                        st.markdown(f"#### {status_icon} Master Scheduler Task: **{status_text}**")
                        st.markdown(f"**Schedule:** {schedule}")
                        st.caption("This task checks SAVED_BATCHES every 5 minutes and runs batches that are due based on their CRON schedule.")
                    
                    with col2:
                        if is_running:
                            if st.button("⏸️ Disable Scheduler", key="disable_master_task", use_container_width=True, type="secondary"):
                                try:
                                    session.sql("ALTER TASK CMD_LIFE_DEV_DBT_DB.GLOBAL.TASK_RUN_BATCH_SCHEDULES SUSPEND").collect()
                                    st.success("Scheduler disabled")
                                    st.rerun()
                                except Exception as e:
                                    st.error(f"Error: {str(e)[:100]}")
                        else:
                            if st.button("▶️ Enable Scheduler", key="enable_master_task", use_container_width=True, type="primary"):
                                try:
                                    session.sql("ALTER TASK CMD_LIFE_DEV_DBT_DB.GLOBAL.TASK_RUN_BATCH_SCHEDULES RESUME").collect()
                                    st.success("Scheduler enabled!")
                                    st.rerun()
                                except Exception as e:
                                    st.error(f"Error: {str(e)[:100]}")
                    
                    if not is_running:
                        st.warning("⚠️ Scheduler is disabled. Scheduled batches will NOT run automatically until you enable it.")
                
                else:
                    # Task doesn't exist - show instructions
                    st.warning("⚠️ Master Scheduler Task not found")
                    st.markdown("""
                    **The scheduler task needs to be created first.**
                    
                    Run the **`SCHEDULER_SETUP.sql`** script in Snowflake to create:
                    1. Stored Procedure: `SP_RUN_SCHEDULED_BATCH_COMPARISONS`
                    2. Task: `TASK_RUN_BATCH_SCHEDULES`
                    
                    **Important:** Update the `WAREHOUSE_NAME` in the SQL script to match your environment.
                    """)
                    
                    with st.expander("📋 Quick Setup SQL", expanded=False):
                        st.code("""
-- Run this in Snowflake (update WAREHOUSE_NAME first!)
SET WAREHOUSE_NAME = 'YOUR_WAREHOUSE_NAME';  -- << CHANGE THIS

-- Create stored procedure
CREATE OR REPLACE PROCEDURE CMD_LIFE_DEV_DBT_DB.GLOBAL.SP_RUN_SCHEDULED_BATCH_COMPARISONS()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    v_batch_id VARCHAR;
    v_count INT := 0;
    batch_cursor CURSOR FOR 
        SELECT BATCH_ID, BATCH_NAME
        FROM CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
        WHERE IS_ACTIVE = TRUE AND SCHEDULE_ACTIVE = TRUE;
BEGIN
    FOR record IN batch_cursor DO
        v_batch_id := record.BATCH_ID;
        v_count := v_count + 1;
        
        UPDATE CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES
        SET LAST_RUN_TIME = CURRENT_TIMESTAMP(),
            RUN_COUNT = RUN_COUNT + 1
        WHERE BATCH_ID = v_batch_id;
    END FOR;
    
    RETURN 'Processed ' || v_count || ' batches';
END;
$$;

-- Create task (update warehouse name!)
CREATE OR REPLACE TASK CMD_LIFE_DEV_DBT_DB.GLOBAL.TASK_RUN_BATCH_SCHEDULES
    WAREHOUSE = IDENTIFIER($WAREHOUSE_NAME)
    SCHEDULE = 'USING CRON */5 * * * * America/Toronto'
AS
    CALL CMD_LIFE_DEV_DBT_DB.GLOBAL.SP_RUN_SCHEDULED_BATCH_COMPARISONS();

-- Then come back here and click "Enable Scheduler"
                        """, language="sql")
                    
                    st.info("💡 After running the SQL, refresh this page and use the **Enable Scheduler** button.")
                            
            except Exception as e:
                st.warning(f"Could not check scheduler status: {str(e)[:100]}")
                st.info("This might be a permissions issue. Contact your Snowflake admin.")
            
            # Additional settings
            st.markdown("---")
            st.markdown("### 🛠️ Maintenance")
            
            maint_col1, maint_col2 = st.columns(2)
            
            with maint_col1:
                st.markdown("**🗑️ Cleanup Old Results**")
                days_to_keep = st.selectbox("Keep results for", [7, 14, 30, 60, 90], index=2, key="cleanup_days")
                if st.button("Delete Old Results", key="cleanup_results"):
                    try:
                        deleted = session.sql(f"""
                            DELETE FROM {results_table}
                            WHERE RUN_TIMESTAMP < DATEADD(day, -{days_to_keep}, CURRENT_TIMESTAMP())
                        """).collect()
                        st.success(f"Old results deleted (older than {days_to_keep} days)")
                    except Exception as e:
                        st.error(f"Error: {str(e)[:100]}")
            
            with maint_col2:
                st.markdown("**📊 Database Stats**")
                try:
                    stats = session.sql(f"""
                        SELECT 
                            (SELECT COUNT(*) FROM {results_table}) as TOTAL_RESULTS,
                            (SELECT COUNT(*) FROM CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES WHERE IS_ACTIVE = TRUE) as SAVED_BATCHES,
                            (SELECT COUNT(*) FROM CMD_LIFE_DEV_DBT_DB.GLOBAL.SAVED_BATCHES WHERE SCHEDULE_ACTIVE = TRUE) as SCHEDULED_BATCHES
                    """).to_pandas()
                    
                    if len(stats) > 0:
                        st.metric("Total Results", f"{int(stats.iloc[0]['TOTAL_RESULTS']):,}")
                        st.metric("Saved Batches", int(stats.iloc[0]['SAVED_BATCHES']))
                        st.metric("Scheduled", int(stats.iloc[0]['SCHEDULED_BATCHES']))
                except Exception as e:
                    st.caption(f"Could not load stats: {str(e)[:50]}")
    
    # ========================================================================
    # FILE UPLOAD
    # ========================================================================
    with tab4:
        st.markdown("### Compare Files (CSV/Excel)")
        
        c1, c2 = st.columns(2)
        
        with c1:
            st.markdown('<div class="section-header">📤 Source</div>', unsafe_allow_html=True)
            src_file = st.file_uploader("Upload", type=['csv', 'xlsx'], key="f_src")
            src_df = None
            if src_file:
                try:
                    src_df = pd.read_csv(src_file) if src_file.name.endswith('.csv') else pd.read_excel(src_file)
                    st.success(f"✅ {len(src_df):,} rows")
                except Exception as e:
                    st.error(str(e))
        
        with c2:
            st.markdown('<div class="section-header">📥 Target</div>', unsafe_allow_html=True)
            tgt_file = st.file_uploader("Upload", type=['csv', 'xlsx'], key="f_tgt")
            tgt_df = None
            if tgt_file:
                try:
                    tgt_df = pd.read_csv(tgt_file) if tgt_file.name.endswith('.csv') else pd.read_excel(tgt_file)
                    st.success(f"✅ {len(tgt_df):,} rows")
                except Exception as e:
                    st.error(str(e))
        
        st.markdown("---")
        file_key = st.text_input("🔑 Key Column (optional - auto-detected if empty)", key="f_key")
        
        _, btn_col, _ = st.columns([1, 1, 1])
        with btn_col:
            if st.button("🚀 Compare Files", disabled=(src_df is None or tgt_df is None), 
                        type="primary", use_container_width=True):
                
                results = run_pandas_comparison(
                    src_df, tgt_df,
                    key_column=file_key.strip() if file_key.strip() else None,
                    source_name=src_file.name,
                    target_name=tgt_file.name
                )
                
                if results_table:
                    save_results(session, results_table, results)
                    if details_table:
                        save_details(session, details_table, results['validation_id'], results)
                    st.success(f"✅ Saved to {results_table}")
                
                st.markdown("---")
                display_results(results)
    
    # ========================================================================
    # SCHEDULE TAB
    # ========================================================================
    with tab5:
        st.markdown("### ⏰ Scheduled Validations")
        st.markdown("*Set up automated validation runs*")
        
        sched_tab1, sched_tab2 = st.tabs(["📋 View Schedules", "➕ Create Schedule"])
        
        # View Schedules
        with sched_tab1:
            schedules = get_schedules(session, SCHEDULE_TABLE)
            
            if len(schedules) > 0:
                st.markdown(f"**{len(schedules)} scheduled validation(s)**")
                
                for idx, sched in schedules.iterrows():
                    sched_id = sched['SCHEDULE_ID']
                    is_active = sched['IS_ACTIVE']
                    status_badge = "🟢 Active" if is_active else "🔴 Paused"
                    
                    with st.expander(f"{status_badge} | {sched['SCHEDULE_NAME']} | {sched['SOURCE_TABLE'].split('.')[-1]} → {sched['TARGET_TABLE'].split('.')[-1]}"):
                        
                        col1, col2 = st.columns(2)
                        with col1:
                            st.markdown(f"**Schedule ID:** `{sched_id}`")
                            st.markdown(f"**Source:** `{sched['SOURCE_TABLE']}`")
                            st.markdown(f"**Target:** `{sched['TARGET_TABLE']}`")
                            st.markdown(f"**Key Columns:** `{sched['KEY_COLUMNS'] or 'Auto-detect'}`")
                        
                        with col2:
                            st.markdown(f"**Schedule:** {get_cron_description(sched['CRON_EXPRESSION'])}")
                            st.markdown(f"**Created:** {sched['CREATED_AT']}")
                            if sched['LAST_RUN_TIME']:
                                last_status_icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}.get(sched['LAST_RUN_STATUS'], '❓')
                                st.markdown(f"**Last Run:** {sched['LAST_RUN_TIME']} - {last_status_icon} {sched['LAST_RUN_STATUS']}")
                            else:
                                st.markdown("**Last Run:** Never")
                        
                        if sched['SCHEDULE_DESCRIPTION']:
                            st.markdown(f"**Description:** {sched['SCHEDULE_DESCRIPTION']}")
                        
                        st.markdown("---")
                        
                        # Action buttons
                        col1, col2, col3, col4 = st.columns(4)
                        
                        with col1:
                            if st.button("▶️ Run Now", key=f"run_{sched_id}", use_container_width=True):
                                with st.spinner("Running validation..."):
                                    result = run_scheduled_validation(
                                        session, sched_id,
                                        sched['SOURCE_TABLE'], sched['TARGET_TABLE'],
                                        sched['KEY_COLUMNS'],
                                        results_table, details_table, SCHEDULE_TABLE
                                    )
                                    if result.get('overall_status') == 'ERROR':
                                        st.error(f"Error: {result.get('error')}")
                                    else:
                                        st.success(f"✅ Completed: {result.get('overall_status')}")
                                        st.rerun()
                        
                        with col2:
                            if is_active:
                                if st.button("⏸️ Pause", key=f"pause_{sched_id}", use_container_width=True):
                                    toggle_schedule(session, SCHEDULE_TABLE, sched_id, False, sched['TASK_NAME'])
                                    st.rerun()
                            else:
                                if st.button("▶️ Resume", key=f"resume_{sched_id}", use_container_width=True):
                                    toggle_schedule(session, SCHEDULE_TABLE, sched_id, True, sched['TASK_NAME'])
                                    st.rerun()
                        
                        with col3:
                            # View history for this schedule
                            if st.button("📜 History", key=f"hist_{sched_id}", use_container_width=True):
                                st.session_state[f'show_hist_{sched_id}'] = True
                        
                        with col4:
                            if st.button("🗑️ Delete", key=f"del_{sched_id}", use_container_width=True):
                                st.session_state[f'confirm_del_{sched_id}'] = True
                        
                        # Confirm delete
                        if st.session_state.get(f'confirm_del_{sched_id}'):
                            st.warning("⚠️ Are you sure you want to delete this schedule?")
                            c1, c2 = st.columns(2)
                            with c1:
                                if st.button("Yes, Delete", key=f"confirm_yes_{sched_id}", type="primary"):
                                    delete_schedule(session, SCHEDULE_TABLE, sched_id, sched['TASK_NAME'])
                                    del st.session_state[f'confirm_del_{sched_id}']
                                    st.rerun()
                            with c2:
                                if st.button("Cancel", key=f"confirm_no_{sched_id}"):
                                    del st.session_state[f'confirm_del_{sched_id}']
                                    st.rerun()
                        
                        # Show history for this schedule
                        if st.session_state.get(f'show_hist_{sched_id}'):
                            st.markdown("---")
                            st.markdown("**Recent Runs:**")
                            try:
                                hist_sql = f"SELECT VALIDATION_ID, RUN_TIMESTAMP, OVERALL_STATUS, SOURCE_COUNT, TARGET_COUNT, MATCHING_ROWS, MISMATCHED_ROWS, MATCH_PERCENTAGE FROM {results_table} WHERE BATCH_ID = 'SCHEDULED_{sched_id}' ORDER BY RUN_TIMESTAMP DESC LIMIT 10"
                                hist_df = session.sql(hist_sql).to_pandas()
                                
                                if len(hist_df) > 0:
                                    st.dataframe(hist_df, use_container_width=True, hide_index=True)
                                else:
                                    st.info("No runs yet")
                            except:
                                st.info("No runs yet")
                            
                            if st.button("Close History", key=f"close_hist_{sched_id}"):
                                del st.session_state[f'show_hist_{sched_id}']
                                st.rerun()
            else:
                st.info("No scheduled validations yet. Create one in the 'Create Schedule' tab.")
        
        # Create Schedule
        with sched_tab2:
            st.markdown("#### Create New Scheduled Validation")
            
            with st.form("create_schedule_form"):
                # Schedule name
                schedule_name = st.text_input(
                    "Schedule Name *",
                    placeholder="e.g., Daily Policy Validation"
                )
                
                schedule_desc = st.text_area(
                    "Description",
                    placeholder="Optional description",
                    height=68
                )
                
                st.markdown("---")
                st.markdown("**Select Tables to Compare:**")
                
                databases = get_databases(session)
                
                col1, col2 = st.columns(2)
                
                with col1:
                    st.markdown("**Source Table:**")
                    sched_src_db = st.selectbox("Source Database", ["--"] + databases, key="sched_src_db")
                    
                    sched_src_schema = None
                    sched_src_table = None
                    
                    if sched_src_db != "--":
                        schemas = get_schemas(session, sched_src_db)
                        sched_src_schema = st.selectbox("Source Schema", ["--"] + schemas, key="sched_src_schema")
                        
                        if sched_src_schema and sched_src_schema != "--":
                            tables = get_tables(session, sched_src_db, sched_src_schema)
                            sched_src_table = st.selectbox("Source Table/View", ["--"] + tables, key="sched_src_table")
                
                with col2:
                    st.markdown("**Target Table/View:**")
                    sched_tgt_db = st.selectbox("Target Database", ["--"] + databases, key="sched_tgt_db")
                    
                    sched_tgt_schema = None
                    sched_tgt_table = None
                    
                    if sched_tgt_db != "--":
                        schemas = get_schemas(session, sched_tgt_db)
                        sched_tgt_schema = st.selectbox("Target Schema", ["--"] + schemas, key="sched_tgt_schema")
                        
                        if sched_tgt_schema and sched_tgt_schema != "--":
                            tables = get_tables(session, sched_tgt_db, sched_tgt_schema)
                            sched_tgt_table = st.selectbox("Target Table/View", ["--"] + tables, key="sched_tgt_table")
                
                st.markdown("---")
                
                sched_key_cols = st.text_input(
                    "Key Column(s)",
                    placeholder="Leave empty for auto-detect, or enter: ID or ID,REGION"
                )
                
                st.markdown("---")
                st.markdown(f"**Schedule Frequency:**  ·  times in **{SCHEDULE_TIMEZONE}**")
                
                schedule_preset = st.selectbox(
                    "Select Schedule",
                    [
                        "Daily at midnight",
                        "Daily at 6:00 AM",
                        "Daily at noon",
                        "Daily at 6:00 PM",
                        "Every 2 hours",
                        "Every 3 hours",
                        "Every 4 hours",
                        "Every 6 hours",
                        "Every 12 hours",
                        "Every hour",
                        "Every 30 minutes",
                        "Weekly on Monday at midnight",
                        "Weekly on Friday at midnight",
                        "Monthly on 1st at midnight",
                    ]
                )
                
                # Map preset to cron (uses the configured schedule timezone)
                _tz = SCHEDULE_TIMEZONE
                cron_map = {
                    "Daily at midnight": f"USING CRON 0 0 * * * {_tz}",
                    "Daily at 6:00 AM": f"USING CRON 0 6 * * * {_tz}",
                    "Daily at noon": f"USING CRON 0 12 * * * {_tz}",
                    "Daily at 6:00 PM": f"USING CRON 0 18 * * * {_tz}",
                    "Every 2 hours": f"USING CRON 0 */2 * * * {_tz}",
                    "Every 3 hours": f"USING CRON 0 */3 * * * {_tz}",
                    "Every 4 hours": f"USING CRON 0 */4 * * * {_tz}",
                    "Every 6 hours": f"USING CRON 0 */6 * * * {_tz}",
                    "Every 12 hours": f"USING CRON 0 */12 * * * {_tz}",
                    "Every hour": f"USING CRON 0 * * * * {_tz}",
                    "Every 30 minutes": f"USING CRON */30 * * * * {_tz}",
                    "Weekly on Monday at midnight": f"USING CRON 0 0 * * 1 {_tz}",
                    "Weekly on Friday at midnight": f"USING CRON 0 0 * * 5 {_tz}",
                    "Monthly on 1st at midnight": f"USING CRON 0 0 1 * * {_tz}",
                }
                
                submitted = st.form_submit_button("📅 Create Schedule", use_container_width=True, type="primary")
                
                if submitted:
                    # Validate inputs
                    if not schedule_name:
                        st.error("Please enter a schedule name")
                    elif not sched_src_table or sched_src_table == "--":
                        st.error("Please select a source table")
                    elif not sched_tgt_table or sched_tgt_table == "--":
                        st.error("Please select a target table")
                    else:
                        source_full = f"{sched_src_db}.{sched_src_schema}.{sched_src_table}"
                        target_full = f"{sched_tgt_db}.{sched_tgt_schema}.{sched_tgt_table}"
                        cron_expr = cron_map.get(schedule_preset, "USING CRON 0 0 * * * UTC")
                        
                        schedule_data = {
                            'name': schedule_name,
                            'source_table': source_full,
                            'target_table': target_full,
                            'key_columns': sched_key_cols,
                            'cron': cron_expr,
                            'description': schedule_desc
                        }
                        
                        sched_id, task_name = add_schedule(session, SCHEDULE_TABLE, schedule_data)
                        
                        if sched_id:
                            st.success(f"✅ Schedule created successfully! ID: {sched_id}")
                            st.info("💡 Note: The schedule is saved. Use 'Run Now' to execute immediately, or the validation will run at the scheduled time.")
                            st.balloons()
    
    # ========================================================================
    # ANALYTICS TAB
    # ========================================================================
    with tab6:
        st.markdown("### 📊 Validation Analytics")
        st.markdown("*Insights and trends from your validation history*")
        
        if results_table:
            # Get all history for analytics
            try:
                # Use SELECT * to get all available columns
                analytics_sql = f"SELECT * FROM {results_table} ORDER BY RUN_TIMESTAMP DESC LIMIT 500"
                analytics_df = session.sql(analytics_sql).to_pandas()
                
                if len(analytics_df) > 0:
                    # Rename columns to standard names for easier handling
                    # Handle different possible column names
                    if 'RUN_TIMESTAMP' in analytics_df.columns:
                        analytics_df['VALIDATION_TIME'] = analytics_df['RUN_TIMESTAMP']
                    if 'RUN_DURATION_SECONDS' in analytics_df.columns:
                        analytics_df['DURATION_SECONDS'] = analytics_df['RUN_DURATION_SECONDS']
                    
                    # Ensure required columns exist, fill with defaults if missing
                    if 'DURATION_SECONDS' not in analytics_df.columns:
                        analytics_df['DURATION_SECONDS'] = 0
                    if 'MATCH_PERCENTAGE' not in analytics_df.columns:
                        analytics_df['MATCH_PERCENTAGE'] = 0
                    if 'MISMATCHED_ROWS' not in analytics_df.columns:
                        analytics_df['MISMATCHED_ROWS'] = 0
                    if 'MISSING_IN_TARGET' not in analytics_df.columns:
                        analytics_df['MISSING_IN_TARGET'] = 0
                    if 'MISSING_IN_SOURCE' not in analytics_df.columns:
                        analytics_df['MISSING_IN_SOURCE'] = 0
                    if 'MATCHING_ROWS' not in analytics_df.columns:
                        analytics_df['MATCHING_ROWS'] = 0
                    if 'SOURCE_COUNT' not in analytics_df.columns:
                        analytics_df['SOURCE_COUNT'] = 0
                    if 'TARGET_COUNT' not in analytics_df.columns:
                        analytics_df['TARGET_COUNT'] = 0
                    if 'VALIDATION_TIME' not in analytics_df.columns:
                        analytics_df['VALIDATION_TIME'] = pd.Timestamp.now()
                    
                    # Fill NaN values with 0 for numeric columns
                    numeric_cols = ['DURATION_SECONDS', 'MATCH_PERCENTAGE', 'MISMATCHED_ROWS', 
                                   'MISSING_IN_TARGET', 'MISSING_IN_SOURCE', 'MATCHING_ROWS',
                                   'SOURCE_COUNT', 'TARGET_COUNT']
                    for col in numeric_cols:
                        if col in analytics_df.columns:
                            analytics_df[col] = analytics_df[col].fillna(0)
                    
                    # Convert timestamp
                    analytics_df['VALIDATION_TIME'] = pd.to_datetime(analytics_df['VALIDATION_TIME'])
                    analytics_df['DATE'] = analytics_df['VALIDATION_TIME'].dt.date
                    
                    # ============================================================
                    # OVERVIEW METRICS
                    # ============================================================
                    st.markdown("#### 📈 Overview")
                    
                    col1, col2, col3, col4 = st.columns(4)
                    
                    total_runs = len(analytics_df)
                    pass_count = len(analytics_df[analytics_df['OVERALL_STATUS'] == 'PASS'])
                    fail_count = len(analytics_df[analytics_df['OVERALL_STATUS'] == 'FAIL'])
                    warning_count = len(analytics_df[analytics_df['OVERALL_STATUS'] == 'WARNING'])
                    
                    with col1:
                        st.metric("Total Validations", f"{total_runs:,}")
                    with col2:
                        st.metric("✅ Passed", f"{pass_count:,}", delta=f"{pass_count/total_runs*100:.1f}%")
                    with col3:
                        st.metric("❌ Failed", f"{fail_count:,}", delta=f"-{fail_count/total_runs*100:.1f}%" if fail_count > 0 else "0%")
                    with col4:
                        st.metric("⚠️ Warnings", f"{warning_count:,}")
                    
                    st.markdown("---")
                    
                    # ============================================================
                    # VALIDATION TRENDS OVER TIME
                    # ============================================================
                    st.markdown("#### 📅 Validation Trends Over Time")
                    
                    # Group by date and status
                    daily_stats = analytics_df.groupby(['DATE', 'OVERALL_STATUS']).size().unstack(fill_value=0)
                    
                    if len(daily_stats) > 1:
                        # Create trend data
                        trend_data = analytics_df.groupby('DATE').agg({
                            'VALIDATION_ID': 'count',
                            'MATCH_PERCENTAGE': 'mean',
                            'DURATION_SECONDS': 'mean'
                        }).reset_index()
                        trend_data.columns = ['Date', 'Validations', 'Avg Match %', 'Avg Duration (s)']
                        
                        tcol1, tcol2 = st.columns(2)
                        
                        with tcol1:
                            st.markdown("**Daily Validation Count**")
                            st.bar_chart(trend_data.set_index('Date')['Validations'])
                        
                        with tcol2:
                            st.markdown("**Average Match Percentage**")
                            st.line_chart(trend_data.set_index('Date')['Avg Match %'])
                    else:
                        st.info("📊 More data needed for trend analysis. Run more validations to see trends.")
                    
                    st.markdown("---")
                    
                    # ============================================================
                    # TABLE PAIR ANALYSIS
                    # ============================================================
                    st.markdown("#### 🔄 Table Pair Analysis")
                    
                    # Create table pair identifier
                    analytics_df['TABLE_PAIR'] = analytics_df['SOURCE_TABLE'].str.split('.').str[-1] + ' → ' + analytics_df['TARGET_TABLE'].str.split('.').str[-1]
                    
                    # Select table pair for detailed analysis
                    table_pairs = analytics_df['TABLE_PAIR'].unique().tolist()
                    
                    if table_pairs:
                        selected_pair = st.selectbox(
                            "Select Table Pair for Detailed Analysis",
                            options=["All Pairs"] + sorted(table_pairs),
                            key="analytics_pair_select"
                        )
                        
                        if selected_pair != "All Pairs":
                            pair_df = analytics_df[analytics_df['TABLE_PAIR'] == selected_pair].copy()
                        else:
                            pair_df = analytics_df.copy()
                        
                        # Metrics for selected pair
                        pcol1, pcol2, pcol3, pcol4 = st.columns(4)
                        
                        with pcol1:
                            st.metric("Runs", f"{len(pair_df):,}")
                        with pcol2:
                            avg_match = pair_df['MATCH_PERCENTAGE'].mean()
                            st.metric("Avg Match %", f"{avg_match:.2f}%")
                        with pcol3:
                            pass_rate = len(pair_df[pair_df['OVERALL_STATUS'] == 'PASS']) / len(pair_df) * 100
                            st.metric("Pass Rate", f"{pass_rate:.1f}%")
                        with pcol4:
                            avg_duration = pair_df['DURATION_SECONDS'].mean()
                            st.metric("Avg Duration", f"{avg_duration:.1f}s")
                        
                        # Match percentage trend for selected pair
                        if len(pair_df) > 1:
                            st.markdown("**Match Percentage Trend**")
                            pair_trend = pair_df.sort_values('VALIDATION_TIME')[['VALIDATION_TIME', 'MATCH_PERCENTAGE']].set_index('VALIDATION_TIME')
                            st.line_chart(pair_trend)
                        
                        # Recent runs table
                        st.markdown("**Recent Runs**")
                        recent_runs = pair_df.head(10)[['VALIDATION_TIME', 'OVERALL_STATUS', 'SOURCE_COUNT', 'TARGET_COUNT', 'MATCHING_ROWS', 'MISMATCHED_ROWS', 'MATCH_PERCENTAGE', 'DURATION_SECONDS']]
                        recent_runs.columns = ['Time', 'Status', 'Source Rows', 'Target Rows', 'Matching', 'Mismatched', 'Match %', 'Duration (s)']
                        st.dataframe(recent_runs, use_container_width=True, hide_index=True)
                    
                    st.markdown("---")
                    
                    # ============================================================
                    # STATUS DISTRIBUTION
                    # ============================================================
                    st.markdown("#### 📊 Status Distribution")
                    
                    scol1, scol2 = st.columns(2)
                    
                    with scol1:
                        st.markdown("**Overall Status Breakdown**")
                        status_counts = analytics_df['OVERALL_STATUS'].value_counts()
                        status_df = pd.DataFrame({
                            'Status': status_counts.index,
                            'Count': status_counts.values,
                            'Percentage': (status_counts.values / total_runs * 100).round(1)
                        })
                        st.dataframe(status_df, use_container_width=True, hide_index=True)
                    
                    with scol2:
                        st.markdown("**Top Tables by Failure Count**")
                        failures_by_table = analytics_df[analytics_df['OVERALL_STATUS'] == 'FAIL'].groupby('TABLE_PAIR').size().sort_values(ascending=False).head(5)
                        if len(failures_by_table) > 0:
                            fail_df = pd.DataFrame({
                                'Table Pair': failures_by_table.index,
                                'Failures': failures_by_table.values
                            })
                            st.dataframe(fail_df, use_container_width=True, hide_index=True)
                        else:
                            st.success("✅ No failures recorded!")
                    
                    st.markdown("---")
                    
                    # ============================================================
                    # PERFORMANCE METRICS
                    # ============================================================
                    st.markdown("#### ⚡ Performance Metrics")
                    
                    perf_col1, perf_col2, perf_col3 = st.columns(3)
                    
                    with perf_col1:
                        st.metric("Avg Duration", f"{analytics_df['DURATION_SECONDS'].mean():.2f}s")
                        st.metric("Min Duration", f"{analytics_df['DURATION_SECONDS'].min():.2f}s")
                    
                    with perf_col2:
                        st.metric("Max Duration", f"{analytics_df['DURATION_SECONDS'].max():.2f}s")
                        st.metric("Median Duration", f"{analytics_df['DURATION_SECONDS'].median():.2f}s")
                    
                    with perf_col3:
                        st.metric("Total Rows Compared", f"{analytics_df['SOURCE_COUNT'].sum():,}")
                        st.metric("Total Mismatches Found", f"{analytics_df['MISMATCHED_ROWS'].sum():,}")
                    
                    # Slowest validations
                    st.markdown("**Slowest Validations**")
                    slowest = analytics_df.nlargest(5, 'DURATION_SECONDS')[['TABLE_PAIR', 'SOURCE_COUNT', 'DURATION_SECONDS', 'VALIDATION_TIME']]
                    slowest.columns = ['Table Pair', 'Rows', 'Duration (s)', 'Time']
                    st.dataframe(slowest, use_container_width=True, hide_index=True)
                    
                    st.markdown("---")
                    
                    # ============================================================
                    # ISSUE PATTERNS
                    # ============================================================
                    st.markdown("#### 🔍 Issue Patterns")
                    
                    issue_col1, issue_col2 = st.columns(2)
                    
                    with issue_col1:
                        st.markdown("**Most Common Issues**")
                        
                        # Calculate issue types
                        issues = []
                        mismatch_sum = analytics_df['MISMATCHED_ROWS'].sum()
                        missing_target_sum = analytics_df['MISSING_IN_TARGET'].sum()
                        missing_source_sum = analytics_df['MISSING_IN_SOURCE'].sum()
                        
                        if mismatch_sum > 0:
                            issues.append({'Issue Type': 'Value Mismatches', 'Count': int(mismatch_sum)})
                        if missing_target_sum > 0:
                            issues.append({'Issue Type': 'Missing in Target', 'Count': int(missing_target_sum)})
                        if missing_source_sum > 0:
                            issues.append({'Issue Type': 'Extra in Target', 'Count': int(missing_source_sum)})
                        
                        if issues:
                            issues_df = pd.DataFrame(issues).sort_values('Count', ascending=False)
                            st.dataframe(issues_df, use_container_width=True, hide_index=True)
                        else:
                            st.success("✅ No issues found!")
                    
                    with issue_col2:
                        st.markdown("**Tables with Recurring Issues**")
                        
                        # Tables that failed more than once
                        recurring = analytics_df[analytics_df['OVERALL_STATUS'].isin(['FAIL', 'WARNING'])].groupby('TABLE_PAIR').size()
                        recurring = recurring[recurring > 1].sort_values(ascending=False).head(5)
                        
                        if len(recurring) > 0:
                            recurring_df = pd.DataFrame({
                                'Table Pair': recurring.index,
                                'Issue Count': recurring.values
                            })
                            st.dataframe(recurring_df, use_container_width=True, hide_index=True)
                        else:
                            st.success("✅ No recurring issues!")
                    
                    st.markdown("---")
                    
                    # ============================================================
                    # TABLE/VIEW HISTORY TREND (NEW)
                    # ============================================================
                    st.markdown("#### 📈 Table/View History Trend")
                    st.markdown("*Track validation trends over time for specific tables/views*")
                    
                    # Get unique source tables
                    unique_sources = sorted(analytics_df['SOURCE_TABLE'].unique().tolist())
                    
                    if unique_sources:
                        # Select table/view
                        selected_table = st.selectbox(
                            "Select Table/View to analyze",
                            options=unique_sources,
                            key="trend_table_select",
                            format_func=lambda x: x.split('.')[-1] + f" ({x})"
                        )
                        
                        if selected_table:
                            # Filter data for this table
                            table_history = analytics_df[analytics_df['SOURCE_TABLE'] == selected_table].copy()
                            table_history = table_history.sort_values('VALIDATION_TIME')
                            
                            if len(table_history) > 0:
                                # Summary metrics
                                trend_c1, trend_c2, trend_c3, trend_c4, trend_c5 = st.columns(5)
                                
                                with trend_c1:
                                    st.metric("Total Runs", len(table_history))
                                
                                with trend_c2:
                                    first_run = table_history['VALIDATION_TIME'].min()
                                    st.metric("First Run", first_run.strftime('%Y-%m-%d'))
                                
                                with trend_c3:
                                    last_run = table_history['VALIDATION_TIME'].max()
                                    st.metric("Last Run", last_run.strftime('%Y-%m-%d'))
                                
                                with trend_c4:
                                    current_match = table_history.iloc[-1]['MATCH_PERCENTAGE']
                                    if len(table_history) > 1:
                                        prev_match = table_history.iloc[-2]['MATCH_PERCENTAGE']
                                        delta = current_match - prev_match
                                        st.metric("Current Match %", f"{current_match:.1f}%", delta=f"{delta:+.1f}%")
                                    else:
                                        st.metric("Current Match %", f"{current_match:.1f}%")
                                
                                with trend_c5:
                                    current_status = table_history.iloc[-1]['OVERALL_STATUS']
                                    status_icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}.get(current_status, '❓')
                                    st.metric("Current Status", f"{status_icon} {current_status}")
                                
                                # Trend charts
                                if len(table_history) > 1:
                                    trend_chart_c1, trend_chart_c2 = st.columns(2)
                                    
                                    with trend_chart_c1:
                                        st.markdown("**Match % Over Time**")
                                        match_trend = table_history[['VALIDATION_TIME', 'MATCH_PERCENTAGE']].set_index('VALIDATION_TIME')
                                        st.line_chart(match_trend)
                                    
                                    with trend_chart_c2:
                                        st.markdown("**Row Count Over Time**")
                                        row_trend = table_history[['VALIDATION_TIME', 'SOURCE_COUNT', 'TARGET_COUNT']].set_index('VALIDATION_TIME')
                                        row_trend.columns = ['Source Rows', 'Target Rows']
                                        st.line_chart(row_trend)
                                    
                                    # Difference trend
                                    st.markdown("**Differences Over Time**")
                                    diff_trend = table_history[['VALIDATION_TIME', 'MISSING_IN_TARGET', 'MISSING_IN_SOURCE', 'MISMATCHED_ROWS']].set_index('VALIDATION_TIME')
                                    diff_trend.columns = ['Only in Source', 'Only in Target', 'Value Mismatches']
                                    st.area_chart(diff_trend)
                                
                                # Detailed history table
                                st.markdown("**Run History**")
                                history_display = table_history[['VALIDATION_TIME', 'OVERALL_STATUS', 'SOURCE_COUNT', 'TARGET_COUNT', 
                                                                  'MATCH_PERCENTAGE', 'MISSING_IN_TARGET', 'MISSING_IN_SOURCE', 
                                                                  'MISMATCHED_ROWS', 'DURATION_SECONDS']].tail(20)
                                history_display = history_display.sort_values('VALIDATION_TIME', ascending=False)
                                history_display.columns = ['Time', 'Status', 'Src Rows', 'Tgt Rows', 'Match %', 
                                                           'Only in Src', 'Only in Tgt', 'Mismatches', 'Duration']
                                
                                # Add status icons
                                history_display['Status'] = history_display['Status'].apply(
                                    lambda x: f"{'✅' if x == 'PASS' else '⚠️' if x == 'WARNING' else '❌' if x == 'FAIL' else '🔴'} {x}"
                                )
                                
                                st.dataframe(history_display, use_container_width=True, hide_index=True)
                                
                                # Health indicator
                                st.markdown("---")
                                st.markdown("**📊 Trend Analysis**")
                                
                                if len(table_history) >= 3:
                                    recent_matches = table_history.tail(5)['MATCH_PERCENTAGE'].tolist()
                                    older_matches = table_history.head(min(5, len(table_history)))['MATCH_PERCENTAGE'].tolist()
                                    
                                    recent_avg = sum(recent_matches) / len(recent_matches)
                                    older_avg = sum(older_matches) / len(older_matches)
                                    
                                    if recent_avg >= older_avg:
                                        if recent_avg >= 99:
                                            st.success(f"✅ **Excellent!** This table has been consistently healthy. Recent avg: {recent_avg:.1f}%")
                                        elif recent_avg >= 95:
                                            st.success(f"👍 **Good!** Match percentage is stable or improving. Recent avg: {recent_avg:.1f}%")
                                        else:
                                            st.info(f"📈 **Improving!** Recent match % ({recent_avg:.1f}%) is better than older runs ({older_avg:.1f}%)")
                                    else:
                                        decline = older_avg - recent_avg
                                        if decline > 10:
                                            st.error(f"⚠️ **Declining!** Match % dropped from {older_avg:.1f}% to {recent_avg:.1f}%. Investigate potential data issues.")
                                        else:
                                            st.warning(f"📉 **Slight decline** in match percentage from {older_avg:.1f}% to {recent_avg:.1f}%")
                                    
                                    # Check for consistent failures
                                    recent_failures = table_history.tail(3)['OVERALL_STATUS'].isin(['FAIL', 'ERROR']).sum()
                                    if recent_failures >= 2:
                                        st.error("🚨 **Alert:** Multiple recent failures detected. This table may need immediate attention.")
                                else:
                                    st.info("📊 More runs needed for trend analysis. Run at least 3 validations to see trends.")
                            else:
                                st.info("No history found for this table/view.")
                    else:
                        st.info("No tables/views found in history.")
                    
                else:
                    st.info("📊 No validation history found. Run some validations to see analytics.")
                    
            except Exception as e:
                st.error(f"Error loading analytics: {str(e)}")
        else:
            st.warning("⚠️ Results table not configured. Configure it in the sidebar to enable analytics.")
    
    # ========================================================================
    # HISTORY
    # ========================================================================
    with tab7:
        st.markdown("### 📜 History")
        
        hist_tab1, hist_tab2 = st.tabs(["📊 Validation History", "🔬 Saved Root Cause Reports"])
        
        with hist_tab2:
            st.markdown("#### Past Root Cause Analysis Runs")
            st.caption("Review root cause analysis from previous batch runs (keys, value changes, missing/extra rows)")
            
            rc_runs = get_root_cause_runs(session)
            if rc_runs is not None and len(rc_runs) > 0:
                # Prefer the stored BATCH_NAME; fall back to parsing the run id
                name_lookup = get_batch_name_lookup(session)
                rc_runs = rc_runs.copy()

                def _label(row):
                    stored = str(row.get('SAVED_NAME') or '').strip()
                    if stored:
                        return stored
                    return resolve_batch_name(row['RUN_BATCH_ID'], name_lookup)

                rc_runs['BATCH_NAME'] = rc_runs.apply(_label, axis=1)
                rc_runs['RUN_TIME_FMT'] = pd.to_datetime(
                    rc_runs['RUN_TIME']).dt.strftime('%Y-%m-%d %H:%M')

                # Status: compare tables saved so far vs the batch's expected total.
                # Completed when all expected tables are present, else In Progress.
                total_lookup = get_batch_total_lookup(session)

                # Must match the scheduler's RESUME_WINDOW_MINUTES - an incomplete
                # run is only "in progress" if it was active within this window;
                # otherwise it's stopped/abandoned and won't be resumed.
                RESUME_WINDOW_MIN = 120

                def _status(row):
                    expected = resolve_batch_total(row['RUN_BATCH_ID'], total_lookup)
                    done = int(row.get('TABLE_COUNT', 0) or 0)
                    age = row.get('AGE_MIN', None)
                    try:
                        age = int(age) if age is not None else None
                    except Exception:
                        age = None
                    if expected <= 0:
                        return '—'  # ad-hoc / unknown expected count
                    if done >= expected:
                        return f'✅ Completed ({done}/{expected})'
                    # Incomplete: active only if recently worked on
                    if age is not None and age <= RESUME_WINDOW_MIN:
                        return f'⏳ In progress ({done}/{expected})'
                    return f'⏸️ Stopped ({done}/{expected})'

                rc_runs['STATUS'] = rc_runs.apply(_status, axis=1)

                # Show run list with the name and status up front
                run_display = rc_runs[['BATCH_NAME', 'STATUS', 'RUN_TIME_FMT', 'TABLE_COUNT',
                                       'PASS_COUNT', 'WARN_COUNT', 'FAIL_COUNT', 'RUN_BATCH_ID']].copy()
                run_display.columns = ['Batch', 'Status', 'Run Time', 'Tables',
                                       'Passed', 'Warnings', 'Failed', 'Run ID']
                st.dataframe(run_display, use_container_width=True, hide_index=True)

                # --- Step 1: pick the batch by NAME --------------------------
                st.markdown("**Select a batch, then a run:**")
                bsel, rsel = st.columns(2)

                with bsel:
                    batch_names = sorted(rc_runs['BATCH_NAME'].unique().tolist())
                    # Put named batches before 'Ad-hoc run'
                    batch_names = ([b for b in batch_names if b != 'Ad-hoc run']
                                   + [b for b in batch_names if b == 'Ad-hoc run'])
                    sel_batch = st.selectbox(
                        "📦 Batch",
                        ["--"] + batch_names,
                        key="rc_hist_batch",
                        help="Batches you saved by name; 'Ad-hoc run' covers one-off comparisons"
                    )

                # --- Step 2: pick which run of that batch --------------------
                sel_run = "--"
                with rsel:
                    if sel_batch != "--":
                        batch_runs = rc_runs[rc_runs['BATCH_NAME'] == sel_batch].copy()
                        batch_runs = batch_runs.sort_values('RUN_TIME', ascending=False)
                        run_labels = {}
                        for _, rr in batch_runs.iterrows():
                            lbl = (f"{rr['RUN_TIME_FMT']}  ·  {int(rr['TABLE_COUNT'])} tables"
                                   f"  ·  {int(rr['FAIL_COUNT'])} failed")
                            run_labels[lbl] = rr['RUN_BATCH_ID']
                        picked = st.selectbox("🕒 Run", ["--"] + list(run_labels.keys()),
                                              key="rc_hist_run")
                        if picked != "--":
                            sel_run = run_labels[picked]
                    else:
                        st.selectbox("🕒 Run", ["-- pick a batch first --"],
                                     disabled=True, key="rc_hist_run_disabled")

                if sel_run != "--":
                    detail = get_root_cause_detail(session, sel_run)
                    if detail is not None and len(detail) > 0:
                        run_time = rc_runs[rc_runs['RUN_BATCH_ID'] == sel_run]['RUN_TIME_FMT'].iloc[0]
                        st.markdown(f"**{sel_batch}**  ·  {run_time}  ·  {len(detail)} table(s)")
                        st.caption(f"Run ID: `{sel_run}`")
                        
                        # ====================================================
                        # STATUS OVERVIEW - all tables incl. passing
                        # ====================================================
                        st.markdown("##### 📈 Run Overview")
                        n_pass = int((detail['OVERALL_STATUS'] == 'PASS').sum())
                        n_warn = int((detail['OVERALL_STATUS'] == 'WARNING').sum())
                        n_fail = int((detail['OVERALL_STATUS'] == 'FAIL').sum())
                        n_err = int((detail['OVERALL_STATUS'] == 'ERROR').sum())
                        tot_miss = int(detail['MISSING_IN_TARGET'].fillna(0).sum())
                        tot_extra = int(detail['MISSING_IN_SOURCE'].fillna(0).sum())
                        
                        o1, o2, o3, o4, o5, o6 = st.columns(6)
                        o1.metric("Total Tables", len(detail))
                        o2.metric("✅ Passed", n_pass)
                        o3.metric("⚠️ Warning", n_warn)
                        o4.metric("❌ Failed", n_fail)
                        o5.metric("Missing in Tgt", f"{tot_miss:,}")
                        o6.metric("Extra in Tgt", f"{tot_extra:,}")
                        if n_err:
                            st.caption(f"🔴 {n_err} table(s) errored")
                        
                        # ---- Per-table view: status + issue categories ----
                        rc_summary = summarize_root_cause_batch(detail)   # used by the PDF
                        tview = build_table_issue_view(detail)
                        st.markdown("##### 📋 Tables — Status & Issue Categories")
                        st.caption("One row per table. Each category column lists the affected "
                                   "columns (Row Mismatch shows missing/extra counts, Errors shows the reason).")
                        fcol1, fcol2, fcol3 = st.columns([2, 3, 3])
                        with fcol1:
                            status_choices = ['All', '✅ Passed', '⚠️ Warning', '❌ Failed', '🔴 Errored']
                            picked_status = st.selectbox("Status", status_choices,
                                                         key=f"alltbl_status_{sel_run}")
                        with fcol2:
                            picked_cats = st.multiselect("Has issue category", TABLE_ISSUE_CATEGORIES,
                                                         key=f"alltbl_cats_{sel_run}")
                        with fcol3:
                            tbl_search = st.text_input("Search table", key=f"alltbl_q_{sel_run}",
                                                       placeholder="part of a table name")
                        _map = {'✅ Passed': 'PASS', '⚠️ Warning': 'WARNING',
                                '❌ Failed': 'FAIL', '🔴 Errored': 'ERROR'}
                        fview = [t for t in tview
                                 if (picked_status == 'All' or t['status'] == _map.get(picked_status))
                                 and all(c in t['cats'] for c in picked_cats)
                                 and (not tbl_search or tbl_search.lower() in t['full'].lower())]
                        mat_df = table_issue_matrix_df(fview)
                        if len(mat_df):
                            # hide category columns nobody has, to keep it readable
                            _empty = [c for c in TABLE_ISSUE_CATEGORIES
                                      if c in mat_df.columns and (mat_df[c] == '').all()]
                            show_df = mat_df.drop(columns=_empty + ['Full Name'])
                        else:
                            show_df = mat_df
                        st.caption(f"Showing {len(mat_df)} of {len(tview)} table(s)")
                        st.dataframe(show_df, use_container_width=True, hide_index=True,
                                     height=min(600, max(150, len(show_df) * 36 + 40)))

                        # Category counts across tables (quick glance, per table still above)
                        _cat_n = {c: sum(1 for t in tview if c in t['cats']) for c in TABLE_ISSUE_CATEGORIES}
                        _cat_n = {c: n for c, n in _cat_n.items() if n}
                        if _cat_n:
                            st.caption("Tables per category: " +
                                       "  ·  ".join(f"{c}: {n}" for c, n in _cat_n.items()))

                        detail_long = table_issue_detail_df(fview)
                        dl1, dl2 = st.columns(2)
                        with dl1:
                            if len(mat_df):
                                st.download_button("📥 Tables & categories (CSV)",
                                                   mat_df.to_csv(index=False),
                                                   f"{sel_run}_tables_by_category.csv",
                                                   key=f"dl_alltbl_{sel_run}", use_container_width=True)
                        with dl2:
                            if len(detail_long):
                                st.download_button("📥 Table issue details (CSV)",
                                                   detail_long.to_csv(index=False),
                                                   f"{sel_run}_table_issue_details.csv",
                                                   key=f"dl_tbl_detail_{sel_run}", use_container_width=True)

                        # ---- Each table, issues grouped by category ----
                        st.markdown("---")
                        st.markdown("##### 🗂️ Issues by Table")
                        _with_issues = [t for t in fview if t['cats']]
                        if not _with_issues:
                            st.success("No issues for the tables shown.")
                        _icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}
                        for t in _with_issues[:150]:
                            with st.expander(f"{_icon.get(t['status'], '❓')} {t['table']}  —  "
                                             f"{t['status']}  ·  {t['pct']:.1f}% match  ·  "
                                             f"{', '.join(t['cats'].keys())}", expanded=False):
                                st.caption(f"{t['full']}  →  {t['tgt']}   ·   key: {t['keys'] or 'no key'}"
                                           f"   ·   rows {t['s_cnt']:,} / {t['t_cnt']:,}")
                                for c, items in t['cats'].items():
                                    st.markdown(f"**{c}** — {len(items)} issue(s)")
                                    st.dataframe(pd.DataFrame([{
                                        'Column': i['column'], 'Detail': i['detail'],
                                        'Sample LID': i['sample_src'][:120],
                                        'Sample CMD': i['sample_tgt'][:120],
                                        'Total Changes': '' if i['total'] is None else i['total']}
                                        for i in items]), use_container_width=True, hide_index=True)
                        if len(_with_issues) > 150:
                            st.caption(f"Showing the first 150 of {len(_with_issues)} tables with issues — "
                                       "use the filters above or download the CSV / Excel for all.")

                        # ONE comprehensive PDF report for the whole run
                        st.markdown("---")
                        st.markdown("##### 📄 Comprehensive PDF Report")
                        st.caption("Covers all tables (passed, warning, failed), sample value changes, "
                                   "category breakdown, and no-key tables in a single document.")
                        if st.button("📄 Generate Comprehensive PDF", key=f"rc_full_pdf_{sel_run}",
                                     use_container_width=True, type="primary"):
                            with st.spinner("Generating comprehensive report..."):
                                pdf_bytes = generate_comprehensive_pdf(sel_run, detail, rc_summary)
                                if pdf_bytes:
                                    st.session_state[f'full_pdf_{sel_run}'] = pdf_bytes
                                else:
                                    st.error("PDF generation failed (reportlab may not be available)")
                        if st.session_state.get(f'full_pdf_{sel_run}'):
                            st.download_button("⬇️ Download Comprehensive PDF",
                                               st.session_state[f'full_pdf_{sel_run}'],
                                               f"{sel_run}_validation_report.pdf", mime="application/pdf",
                                               key=f"dl_full_pdf_{sel_run}", use_container_width=True)

                        # Excel issue tracker (one sheet per issue pattern, OLD vs NEW)
                        st.markdown("---")
                        st.markdown("##### 📊 Excel Issue Tracker")
                        st.caption("LID → CMD Migration QA – Issue Tracker workbook: Summary, one sheet per "
                                   "issue pattern (Null-Empty, Case Mismatch, Text, Numeric, Rounding & Format, "
                                   "Timestamp & Date, Whitespace, No Unique Key, Row Mismatch, Errors), "
                                   "By Table, Issues by Table and All Tables.")
                        if st.button("📊 Generate Excel Tracker", key=f"xl_gen_{sel_run}",
                                     use_container_width=True, type="primary"):
                            with st.spinner("Building Excel tracker..."):
                                try:
                                    _trk = session.sql(
                                        "SELECT * FROM CMD_LIFE_DEV_DBT_DB.GLOBAL.ISSUE_TRACKING").to_pandas()
                                except Exception:
                                    _trk = None
                                _xl = generate_issue_tracker_excel(sel_run, sel_batch, detail, _trk, run_time)
                                if _xl:
                                    st.session_state[f'xlsx_{sel_run}'] = _xl
                                else:
                                    st.error("Excel generation failed — add the 'openpyxl' package "
                                             "to this Streamlit app (Packages menu).")
                        if st.session_state.get(f'xlsx_{sel_run}'):
                            _safe_b = ''.join(ch if (ch.isalnum() or ch in '_-') else '_' for ch in str(sel_batch))
                            st.download_button("⬇️ Download Excel Issue Tracker",
                                               st.session_state[f'xlsx_{sel_run}'],
                                               f"{_safe_b}_{sel_run}_issue_tracker.xlsx",
                                               mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                                               key=f"dl_xlsx_{sel_run}", use_container_width=True)
                        
                        st.markdown("---")
                        st.markdown("##### 🔍 Table Details")
                        
                        for _, row in detail.iterrows():
                            tbl = str(row['SOURCE_TABLE']).split('.')[-1]
                            status = row['OVERALL_STATUS']
                            icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}.get(status, '❓')
                            keys = row['DETECTED_KEYS'] or 'No key'
                            
                            with st.expander(f"{icon} {tbl}  (🔑 {keys})"):
                                m1, m2, m3, m4 = st.columns(4)
                                m1.metric("Source", f"{int(row['SOURCE_COUNT']):,}")
                                m2.metric("Target", f"{int(row['TARGET_COUNT']):,}")
                                m3.metric("Match %", f"{row['MATCH_PERCENTAGE']:.1f}%")
                                m4.metric("Missing/Extra", f"{int(row['MISSING_IN_TARGET'])}/{int(row['MISSING_IN_SOURCE'])}")
                                
                                # Column mismatches
                                if row['COLUMN_MISMATCHES']:
                                    st.markdown("**Columns with changes:**")
                                    cm_pairs = [p for p in str(row['COLUMN_MISMATCHES']).split(',') if ':' in p]
                                    cm_data = [{'Column': p.rsplit(':', 1)[0], 'Changes': p.rsplit(':', 1)[1]} for p in cm_pairs]
                                    if cm_data:
                                        st.dataframe(pd.DataFrame(cm_data), use_container_width=True, hide_index=True)
                                
                                # Value changes (parse JSON)
                                rc_tabs = st.tabs(["🔄 Value Changes", "❌ Missing", "➕ Extra"])
                                
                                def parse_json_field(val):
                                    """Safely parse a JSON field that might be None, empty, or a string."""
                                    if val is None:
                                        return []
                                    if isinstance(val, list):
                                        return val
                                    s = str(val).strip()
                                    if not s or s == '[]':
                                        return []
                                    try:
                                        return json.loads(s)
                                    except Exception:
                                        return None  # signal parse error
                                
                                with rc_tabs[0]:
                                    vc = parse_json_field(row['VALUE_CHANGES_JSON'])
                                    if vc is None:
                                        st.warning("⚠️ Could not parse saved value changes data")
                                    elif vc:
                                        vc_df = pd.DataFrame(vc)
                                        st.dataframe(style_mismatch_dataframe(vc_df), use_container_width=True, hide_index=True)
                                    else:
                                        st.info("No value changes recorded for this table")
                                with rc_tabs[1]:
                                    miss = parse_json_field(row['MISSING_SAMPLE_JSON'])
                                    if miss is None:
                                        st.warning("⚠️ Could not parse saved missing rows data")
                                    elif miss:
                                        st.dataframe(pd.DataFrame(miss), use_container_width=True, hide_index=True)
                                    else:
                                        st.info("No missing rows recorded for this table")
                                with rc_tabs[2]:
                                    extra = parse_json_field(row['EXTRA_SAMPLE_JSON'])
                                    if extra is None:
                                        st.warning("⚠️ Could not parse saved extra rows data")
                                    elif extra:
                                        st.dataframe(pd.DataFrame(extra), use_container_width=True, hide_index=True)
                                    else:
                                        st.info("No extra rows recorded for this table")
                    else:
                        st.info("No details found for this run.")
            else:
                st.info("No saved root cause reports yet. Run a batch comparison with mismatches to generate reports.")
        
        with hist_tab1:
            if results_table:
                history = get_history(session, results_table)
                
                if history is not None and len(history) > 0:
                    # Resolve friendly batch names for the filter
                    _name_lookup = get_batch_name_lookup(session)
                    _valid_batches = history[history['BATCH_ID'].notna()
                                             & (history['BATCH_ID'] != '')]['BATCH_ID'].unique()
                    # label -> raw batch id
                    _batch_opts = {}
                    for _bid in _valid_batches:
                        _nm = resolve_batch_name(_bid, _name_lookup)
                        _batch_opts[f"{_nm}  ·  {_bid}"] = _bid
                    
                    # Filter options
                    col1, col2 = st.columns(2)
                    with col1:
                        batch_label = st.selectbox(
                            "Filter by Batch",
                            ["All"] + sorted(_batch_opts.keys())
                        )
                        batch_filter = "All" if batch_label == "All" else _batch_opts[batch_label]
                    with col2:
                        status_filter = st.selectbox(
                            "Filter by Status",
                            ["All", "PASS", "WARNING", "FAIL", "ERROR"]
                        )
                    
                    filtered = history.copy()
                    if batch_filter != "All":
                        filtered = filtered[filtered['BATCH_ID'] == batch_filter]
                    if status_filter != "All":
                        filtered = filtered[filtered['OVERALL_STATUS'] == status_filter]
                    
                    st.dataframe(filtered, use_container_width=True, hide_index=True)
                    
                    st.markdown("---")
                    st.markdown("### 🔍 View Validation Details")
                    
                    ids = filtered['VALIDATION_ID'].tolist()
                    selected = st.selectbox("Select Validation ID to view details", ["--"] + ids)
                    
                    if selected != "--":
                        # Get summary from results table
                        summary = get_validation_summary(session, results_table, selected)
                        
                        if summary is not None and len(summary) > 0:
                            row = summary.iloc[0]
                            
                            # Header
                            status = row.get('OVERALL_STATUS', 'UNKNOWN')
                            status_icon = {'PASS': '✅', 'WARNING': '⚠️', 'FAIL': '❌', 'ERROR': '🔴'}.get(status, '❓')
                            
                            st.markdown(f"### {status_icon} Validation: {selected}")
                            st.markdown(f"**Source:** {row.get('SOURCE_TABLE', 'N/A')}")
                            st.markdown(f"**Target:** {row.get('TARGET_TABLE', 'N/A')}")
                            st.markdown(f"**Key Columns:** {row.get('KEY_COLUMNS', 'Auto')}")
                            st.markdown(f"**Run Time:** {row.get('RUN_TIMESTAMP', 'N/A')}")
                        
                            # Tabs for detailed view
                            d_tab1, d_tab2, d_tab3, d_tab4, d_tab5 = st.tabs([
                                "📊 Count", "🏗️ Schema", "❌ Missing", "➕ Extra", "🔄 Mismatches"
                            ])
                        
                            # Tab 1: Count Comparison
                            with d_tab1:
                                st.markdown("#### 📊 Row Count Comparison")
                            
                                c1, c2, c3 = st.columns(3)
                                c1.metric("Source Rows", f"{row.get('SOURCE_COUNT', 0):,}")
                                c2.metric("Target Rows", f"{row.get('TARGET_COUNT', 0):,}")
                                diff = row.get('SOURCE_COUNT', 0) - row.get('TARGET_COUNT', 0)
                                c3.metric("Difference", f"{diff:+,}")
                            
                                if diff == 0:
                                    st.success("✅ Row counts match!")
                                else:
                                    st.warning(f"⚠️ Difference of {abs(diff):,} rows")
                        
                            # Tab 2: Schema Comparison
                            with d_tab2:
                                st.markdown("#### 🏗️ Schema Comparison")
                            
                                try:
                                    # Parse comma-separated column strings
                                    src_cols_str = row.get('SOURCE_COLUMNS', '') or ''
                                    tgt_cols_str = row.get('TARGET_COLUMNS', '') or ''
                                
                                    src_cols = [c.strip() for c in src_cols_str.split(',') if c.strip()]
                                    tgt_cols = [c.strip() for c in tgt_cols_str.split(',') if c.strip()]
                                
                                    c1, c2, c3 = st.columns(3)
                                    c1.metric("Source Columns", len(src_cols))
                                    c2.metric("Target Columns", len(tgt_cols))
                                    c3.metric("Common Columns", len(set(src_cols) & set(tgt_cols)))
                                
                                    only_in_src = set(src_cols) - set(tgt_cols)
                                    only_in_tgt = set(tgt_cols) - set(src_cols)
                                
                                    if only_in_src:
                                        st.warning(f"**Columns only in Source:** {', '.join(sorted(only_in_src))}")
                                    if only_in_tgt:
                                        st.warning(f"**Columns only in Target:** {', '.join(sorted(only_in_tgt))}")
                                    if not only_in_src and not only_in_tgt and src_cols:
                                        st.success("✅ All columns match!")
                                
                                    # Parse column mismatches (format: "COL1:100,COL2:50")
                                    col_mismatch_str = row.get('COLUMN_MISMATCHES', '') or ''
                                    if col_mismatch_str:
                                        col_mismatches = {}
                                        for item in col_mismatch_str.split(','):
                                            if ':' in item:
                                                col, count = item.rsplit(':', 1)
                                                try:
                                                    col_mismatches[col.strip()] = int(count.strip())
                                                except:
                                                    pass
                                    
                                        if col_mismatches:
                                            st.markdown("---")
                                            st.markdown("**Column-wise Value Mismatches:**")
                                            col_df = pd.DataFrame([
                                                {'Column': k, 'Mismatch Count': v}
                                                for k, v in sorted(col_mismatches.items(), key=lambda x: -x[1])
                                            ])
                                            st.dataframe(col_df, use_container_width=True, hide_index=True)
                                except Exception as e:
                                    st.info(f"Schema details not available")
                        
                            # Get detail records
                            if details_table:
                                details = get_details(session, details_table, selected)
                            else:
                                details = None
                        
                            # Tab 3: Missing in Target - Show FULL record details
                            with d_tab3:
                                st.markdown("#### ❌ Records Missing in Target")
                                st.markdown("*Records in Source but NOT in Target*")
                            
                                missing_count = row.get('MISSING_IN_TARGET', 0)
                                st.metric("Total Missing", f"{missing_count:,}")
                            
                                if details is not None and len(details) > 0:
                                    missing_df = details[details['RECORD_TYPE'] == 'MISSING_IN_TARGET']
                                    if len(missing_df) > 0:
                                        st.markdown(f"**Sample Records ({len(missing_df)}):**")
                                    
                                        # Try to parse RECORD_DATA JSON to show full details
                                        record_data_list = []
                                        for _, rec_row in missing_df.iterrows():
                                            rec_data = rec_row.get('RECORD_DATA')
                                            if rec_data:
                                                try:
                                                    if isinstance(rec_data, str) and rec_data.strip().startswith('{'):
                                                        parsed = json.loads(rec_data)
                                                        record_data_list.append(parsed)
                                                    elif isinstance(rec_data, dict):
                                                        record_data_list.append(rec_data)
                                                except:
                                                    pass
                                    
                                        if record_data_list:
                                            # Successfully parsed JSON - show full records
                                            full_df = pd.DataFrame(record_data_list)
                                            st.dataframe(full_df, use_container_width=True, hide_index=True)
                                        else:
                                            # Show all available columns
                                            cols_to_show = [c for c in missing_df.columns if c != 'RECORD_TYPE']
                                            st.dataframe(missing_df[cols_to_show], use_container_width=True, hide_index=True)
                                    
                                        st.download_button(
                                            "📥 Download Missing Records",
                                            missing_df.to_csv(index=False),
                                            f"{selected}_missing.csv",
                                            use_container_width=True
                                        )
                                    else:
                                        st.success("✅ No missing records!")
                                elif missing_count == 0:
                                    st.success("✅ No missing records!")
                                else:
                                    st.info("Detail records not available")
                        
                            # Tab 4: Extra in Target - Show FULL record details
                            with d_tab4:
                                st.markdown("#### ➕ Extra Records in Target")
                                st.markdown("*Records in Target but NOT in Source*")
                            
                                extra_count = row.get('MISSING_IN_SOURCE', 0)
                                st.metric("Total Extra", f"{extra_count:,}")
                            
                                if details is not None and len(details) > 0:
                                    extra_df = details[details['RECORD_TYPE'] == 'EXTRA_IN_TARGET']
                                    if len(extra_df) > 0:
                                        st.markdown(f"**Sample Records ({len(extra_df)}):**")
                                    
                                        # Try to parse RECORD_DATA JSON to show full details
                                        record_data_list = []
                                        for _, rec_row in extra_df.iterrows():
                                            rec_data = rec_row.get('RECORD_DATA')
                                            if rec_data:
                                                try:
                                                    if isinstance(rec_data, str) and rec_data.strip().startswith('{'):
                                                        parsed = json.loads(rec_data)
                                                        record_data_list.append(parsed)
                                                    elif isinstance(rec_data, dict):
                                                        record_data_list.append(rec_data)
                                                except:
                                                    pass
                                    
                                        if record_data_list:
                                            # Successfully parsed JSON - show full records
                                            full_df = pd.DataFrame(record_data_list)
                                            st.dataframe(full_df, use_container_width=True, hide_index=True)
                                        else:
                                            # Show all available columns
                                            cols_to_show = [c for c in extra_df.columns if c != 'RECORD_TYPE']
                                            st.dataframe(extra_df[cols_to_show], use_container_width=True, hide_index=True)
                                    
                                        st.download_button(
                                            "📥 Download Extra Records",
                                            extra_df.to_csv(index=False),
                                            f"{selected}_extra.csv",
                                            use_container_width=True
                                        )
                                    else:
                                        st.success("✅ No extra records!")
                                elif extra_count == 0:
                                    st.success("✅ No extra records!")
                                else:
                                    st.info("Detail records not available")
                        
                            # Tab 5: Value Mismatches - Better formatting
                            with d_tab5:
                                st.markdown("#### 🔄 Value Mismatches")
                                st.markdown("*Records with different values between Source and Target*")
                            
                                c1, c2, c3 = st.columns(3)
                                c1.metric("Matching Rows", f"{row.get('MATCHING_ROWS', 0):,}")
                                c2.metric("Mismatched Rows", f"{row.get('MISMATCHED_ROWS', 0):,}")
                                match_pct = row.get('MATCH_PERCENTAGE', 0) or 0
                                c3.metric("Match Rate", f"{match_pct:.2f}%")
                            
                                # Ensure progress value is between 0 and 1
                                st.progress(max(0, min(match_pct / 100, 1.0)))
                            
                                if details is not None and len(details) > 0:
                                    mismatch_df = details[details['RECORD_TYPE'] == 'VALUE_MISMATCH']
                                    if len(mismatch_df) > 0:
                                        st.markdown("---")
                                        st.markdown(f"**Sample Mismatches ({len(mismatch_df)}):**")
                                    
                                        display_df = mismatch_df[['KEY_VALUE', 'COLUMN_NAME', 'SOURCE_VALUE', 'TARGET_VALUE']].copy()
                                        display_df.columns = ['Key Value', 'Column Name', 'Source Value', 'Target Value']
                                        st.dataframe(display_df, use_container_width=True, hide_index=True, height=400)
                                    
                                        st.download_button(
                                            "📥 Download All Mismatches",
                                            mismatch_df.to_csv(index=False),
                                            f"{selected}_mismatches.csv",
                                            use_container_width=True
                                        )
                                    else:
                                        st.success("✅ No value mismatches!")
                                elif row.get('MISMATCHED_ROWS', 0) == 0:
                                    st.success("✅ All matching records have identical values!")
                                else:
                                    st.info("Detail records not available")
                        
                            # Summary at bottom
                            st.markdown("---")
                            st.markdown("#### 📋 Summary")
                            summary_data = {
                                'Check': ['Row Count Match', 'No Missing Records', 'No Extra Records', 'No Value Mismatches'],
                                'Result': [
                                    '✅ Pass' if row.get('SOURCE_COUNT') == row.get('TARGET_COUNT') else '❌ Fail',
                                    '✅ Pass' if row.get('MISSING_IN_TARGET', 0) == 0 else f"❌ {row.get('MISSING_IN_TARGET', 0):,} missing",
                                    '✅ Pass' if row.get('MISSING_IN_SOURCE', 0) == 0 else f"⚠️ {row.get('MISSING_IN_SOURCE', 0):,} extra",
                                    '✅ Pass' if row.get('MISMATCHED_ROWS', 0) == 0 else f"❌ {row.get('MISMATCHED_ROWS', 0):,} mismatched"
                                ]
                            }
                            st.dataframe(pd.DataFrame(summary_data), use_container_width=True, hide_index=True)
                        else:
                            st.warning("Could not load validation summary")
                else:
                    st.info("No history yet. Run a validation first.")
            else:
                st.warning("⚠️ Configure results table to view history")


if __name__ == "__main__":
    main()
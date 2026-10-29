import os
import json
import time
import logging
import smtplib
import traceback
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime

import gspread
from google.oauth2.service_account import Credentials

# ─────────────────────────────────────────────
# LOGGING
# ─────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s  %(levelname)-8s  %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
log = logging.getLogger(__name__)

# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────
CHUNK_SIZE = 5000   # rows per read/write batch

# Each job carries its own source spreadsheet ID.
SYNC_JOBS = [
    {
        'name':                  'IMPORT RAW',
        'source_spreadsheet_id': '1VfbKcNo8In9poUbsKKnZ-xjD3WZ3u0iXV6fKiR8OU6o',
        'source_sheet':          'Merged Raw',       # ← verify exact tab name
        'destination_sheet':     'IMPORT RAW',
        'start_row':             2,                 # 1-indexed, inclusive (row 1 = header)
        'columns': [
            'B:E', 'I:J', 'M:O', 'T:V',
            'AC', 'AF', 'AH', 'AL:AO',
            'AR:AT', 'AW:AX', 'BX', 'CA', 'S', 'AY', 'CY'
        ]
    },
    {
        'name':                  'DETAILS',
        'source_spreadsheet_id': '1l7C4peJzC9tyv9ZP96mNPPbVibqDP53r3uL6tzA-xW8',
        'source_sheet':          'Merged Operating Details',
        'destination_sheet':     'DETAILS',
        'start_row':             2,
        'columns':               ['A:G']
    }
]

# ─────────────────────────────────────────────
# GOOGLE SHEETS CLIENT
# ─────────────────────────────────────────────
def build_client():
    """
    Builds an authenticated gspread client from the service account JSON
    stored in the GOOGLE_SERVICE_ACCOUNT_JSON GitHub secret.
    """
    scopes = [
        'https://www.googleapis.com/auth/spreadsheets',
        'https://www.googleapis.com/auth/drive.readonly'
    ]
    raw = os.environ['GOOGLE_SERVICE_ACCOUNT_JSON']
    info = json.loads(raw)
    creds = Credentials.from_service_account_info(info, scopes=scopes)
    return gspread.authorize(creds)

# ─────────────────────────────────────────────
# COLUMN HELPERS
# ─────────────────────────────────────────────
def col_letter_to_index(letter: str) -> int:
    """
    Converts a column letter to a 0-based index.
    A -> 0, B -> 1, Z -> 25, AA -> 26, etc.
    """
    letter = letter.strip().upper()
    idx = 0
    for ch in letter:
        idx = idx * 26 + (ord(ch) - ord('A') + 1)
    return idx - 1


def parse_column_blocks(columns: list) -> list:
    """
    Parses column spec like ['B:E', 'I:J', 'AC'] into a list of
    (start_idx, end_idx) tuples, both 0-based inclusive.
    """
    blocks = []
    for item in columns:
        item = item.strip()
        if ':' in item:
            left, right = item.split(':')
            blocks.append((col_letter_to_index(left), col_letter_to_index(right)))
        else:
            idx = col_letter_to_index(item)
            blocks.append((idx, idx))
    return blocks


def get_envelope(blocks: list) -> tuple:
    """
    Returns (min_col_idx, max_col_idx) covering all blocks.
    Used to read one wide range per batch instead of one call per block.
    """
    min_col = min(b[0] for b in blocks)
    max_col = max(b[1] for b in blocks)
    return min_col, max_col


def slice_wide_rows(wide_rows: list, blocks: list, min_col: int) -> list:
    """
    Given rows fetched from the envelope range, slices out only the
    columns specified in blocks (in config order) and assembles them
    into the final output rows.
    """
    result = []
    for row in wide_rows:
        out_row = []
        for (start, end) in blocks:
            offset_start = start - min_col
            offset_end   = end   - min_col
            for i in range(offset_start, offset_end + 1):
                # Pad gracefully if the row is shorter than expected
                val = row[i] if i < len(row) else ''
                out_row.append(val if val is not None else '')
        result.append(out_row)
    return result

# ─────────────────────────────────────────────
# SYNC ONE JOB
# ─────────────────────────────────────────────
def sync_job(src_ss, dst_ss, job: dict):
    name            = job['name']
    source_name     = job['source_sheet']
    dest_name       = job['destination_sheet']
    start_row       = job['start_row']       # 1-indexed
    columns         = job['columns']

    log.info(f'─── Job: {name} ───')

    # ── Open source sheet with helpful error on mismatch ──
    try:
        src_sheet = src_ss.worksheet(source_name)
    except gspread.exceptions.WorksheetNotFound:
        available = [ws.title for ws in src_ss.worksheets()]
        log.error(
            f'Sheet "{source_name}" not found in source spreadsheet. '
            f'Available sheets: {available}'
        )
        raise

    dst_sheet = dst_ss.worksheet(dest_name)

    blocks          = parse_column_blocks(columns)
    min_col, max_col = get_envelope(blocks)
    envelope_width  = max_col - min_col + 1
    needed_cols     = sum(end - start + 1 for start, end in blocks)

    log.info(
        f'Envelope: col index {min_col}–{max_col} (width {envelope_width}), '
        f'keeping {needed_cols} cols across {len(blocks)} blocks — '
        f'read as ONE range per batch'
    )

    # ── Read header (row 1) ──
    t0 = time.time()
    header_wide = src_sheet.get(
        rowcol_to_a1(1, min_col + 1) + ':' + rowcol_to_a1(1, max_col + 1)
    )
    header_row = slice_wide_rows(
        header_wide if header_wide else [[]],
        blocks, min_col
    )[0]
    log.info(f'Header read in {time.time() - t0:.2f}s — {len(header_row)} columns')

    # ── Determine total rows to scan ──
    # We use the sheet's grid row_count (metadata, no data transfer) instead
    # of col_values(1), because column A may have blanks before the true end
    # of data (e.g. missing Record IDs in later rows). Trailing empty rows
    # are trimmed after assembly, and the read loop stops early as soon as
    # the API returns an empty chunk.
    total_rows_in_sheet = src_sheet.row_count
    log.info(f'Sheet grid row count: {total_rows_in_sheet}')

    if total_rows_in_sheet < start_row:
        log.info('No data rows found. Skipping.')
        return

    total_data_rows = total_rows_in_sheet - start_row + 1
    log.info(f'Max data rows to scan: {total_data_rows}')

    # ── Read source data in chunks, assemble all rows ──
    all_output_rows = []
    rows_read = 0

    while rows_read < total_data_rows:
        chunk_size  = min(CHUNK_SIZE, total_data_rows - rows_read)
        src_row     = start_row + rows_read          # 1-indexed
        src_row_end = src_row + chunk_size - 1

        a1_start = rowcol_to_a1(src_row,     min_col + 1)
        a1_end   = rowcol_to_a1(src_row_end, max_col + 1)
        a1_range = f'{a1_start}:{a1_end}'

        t0 = time.time()
        wide_rows = src_sheet.get(a1_range, value_render_option='UNFORMATTED_VALUE')
        read_ms = (time.time() - t0) * 1000

        if not wide_rows:
            # The API returned nothing — we've gone past all real data.
            log.info(
                f'  No data returned for rows {src_row}–{src_row_end} '
                f'— stopping early.'
            )
            break

        output_rows = slice_wide_rows(wide_rows, blocks, min_col)

        # Pad any short rows (trailing empty cells that Sheets omits)
        expected_width = len(header_row)
        for r in output_rows:
            while len(r) < expected_width:
                r.append('')

        all_output_rows.extend(output_rows)
        rows_read += chunk_size

        log.info(
            f'  Read chunk rows {src_row}–{src_row_end} '
            f'({len(wide_rows)} returned) in {read_ms:.0f}ms'
        )

    # Trim trailing all-empty rows (artefact of using grid row_count)
    trimmed = 0
    while all_output_rows and all(cell == '' for cell in all_output_rows[-1]):
        all_output_rows.pop()
        trimmed += 1
    if trimmed:
        log.info(f'Trimmed {trimmed} trailing empty rows')

    log.info(f'Source read complete: {len(all_output_rows)} data rows assembled')

    # ── Write to destination in chunks ──
    log.info(f'Clearing destination sheet "{dest_name}"...')
    t0 = time.time()
    dst_sheet.clear()
    log.info(f'Cleared in {time.time() - t0:.2f}s')

    # Write header (named args to avoid deprecation warning)
    dst_sheet.update(
        values=[header_row],
        range_name='A1',
        value_input_option='RAW'
    )
    log.info('Header written to destination')

    # Write data in chunks
    rows_written = 0
    while rows_written < len(all_output_rows):
        chunk        = all_output_rows[rows_written : rows_written + CHUNK_SIZE]
        dest_row     = 2 + rows_written     # row 1 is header
        a1_start     = f'A{dest_row}'

        t0 = time.time()
        dst_sheet.update(
            values=chunk,
            range_name=a1_start,
            value_input_option='RAW'
        )
        write_ms = (time.time() - t0) * 1000

        log.info(
            f'  Wrote rows {dest_row}–{dest_row + len(chunk) - 1} '
            f'in {write_ms:.0f}ms'
        )

        rows_written += len(chunk)

    log.info(f'✅ Job "{name}" complete — {len(all_output_rows)} rows → "{dest_name}"')

# ─────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────
def main():
    start = datetime.now()
    log.info(f'=== Sync started: {start.strftime("%Y-%m-%d %H:%M:%S")} ===')

    errors = []

    try:
        client = build_client()
        dst_ss = client.open_by_key(os.environ['DEST_SPREADSHEET_ID'])
    except Exception as e:
        log.error(f'Failed to open destination spreadsheet: {e}')
        send_failure_email('Could not open destination spreadsheet', traceback.format_exc())
        raise

    # Cache source spreadsheets by ID so we don't re-open if two jobs
    # happen to share the same source.
    src_cache = {}

    for job in SYNC_JOBS:
        try:
            src_id = job['source_spreadsheet_id']
            if src_id not in src_cache:
                log.info(f'Opening source spreadsheet {src_id} …')
                src_cache[src_id] = client.open_by_key(src_id)
            src_ss = src_cache[src_id]

            sync_job(src_ss, dst_ss, job)
        except Exception as e:
            msg = f'Job "{job["name"]}" failed: {e}'
            log.error(msg)
            log.error(traceback.format_exc())
            errors.append(msg)
            # Continue with remaining jobs even if one fails

    elapsed = (datetime.now() - start).total_seconds()
    log.info(f'=== Sync finished in {elapsed:.1f}s ===')

    if errors:
        send_failure_email(
            subject=f'{len(errors)} sync job(s) failed',
            body='\n\n'.join(errors)
        )
        raise RuntimeError('One or more sync jobs failed. See logs above.')

# ─────────────────────────────────────────────
# EMAIL ALERT
# ─────────────────────────────────────────────
def send_failure_email(subject: str, body: str):
    """
    Sends a failure alert via Gmail.
    Requires ALERT_EMAIL_FROM, ALERT_EMAIL_PASSWORD (App Password),
    and ALERT_EMAIL_TO to be set as GitHub secrets.
    """
    sender    = os.environ.get('ALERT_EMAIL_FROM')
    password  = os.environ.get('ALERT_EMAIL_PASSWORD')
    recipient = os.environ.get('ALERT_EMAIL_TO')

    if not all([sender, password, recipient]):
        log.warning('Email alert secrets not configured — skipping email.')
        return

    try:
        msg = MIMEMultipart()
        msg['From']    = sender
        msg['To']      = recipient
        msg['Subject'] = f'[Sheets Sync] ❌ {subject}'

        full_body = (
            f'Sync run at {datetime.now().strftime("%Y-%m-%d %H:%M:%S")} failed.\n\n'
            f'{body}\n\n'
            f'Check the full run log at:\n'
            f'https://github.com/YOUR_GITHUB_USERNAME/YOUR_REPO_NAME/actions'
        )
        msg.attach(MIMEText(full_body, 'plain'))

        with smtplib.SMTP_SSL('smtp.gmail.com', 465) as server:
            server.login(sender, password)
            server.sendmail(sender, recipient, msg.as_string())

        log.info(f'Failure email sent to {recipient}')
    except Exception as e:
        log.error(f'Failed to send alert email: {e}')

# ─────────────────────────────────────────────
# UTILITY
# ─────────────────────────────────────────────
def rowcol_to_a1(row: int, col: int) -> str:
    """
    Converts 1-based (row, col) to A1 notation.
    e.g. (1, 1) -> 'A1', (2, 27) -> 'AA2'
    """
    col_str = ''
    c = col
    while c > 0:
        c, remainder = divmod(c - 1, 26)
        col_str = chr(65 + remainder) + col_str
    return f'{col_str}{row}'


if __name__ == '__main__':
    main()

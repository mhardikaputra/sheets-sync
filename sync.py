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
            'AR:AT', 'AW:AX', 'BX', 'CA', 'S', 'AY'
        ]
    },
    {
        'name':                  'DETAILS',
        'source_spreadsheet_id': '1l7C4peJzC9tyv9ZP96mNPPbVibqDP53r3uL6tzA-xW8',
        

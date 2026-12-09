from flask import Flask, render_template, request, redirect, url_for, session, flash, jsonify
from werkzeug.security import generate_password_hash, check_password_hash
from functools import wraps
from pathlib import Path
from datetime import datetime
import subprocess
import threading
import uuid
import shlex
import sys
import json
import os
import re
from config import S3_BASE


try:
    import pymysql
except ImportError:
    pymysql = None


BASE_DIR = Path(__file__).resolve().parent
UPLOAD_DIR = BASE_DIR / "uploads"
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)


app = Flask(__name__)
app.secret_key = os.getenv("FLASK_SECRET_KEY", "")
app.config["MAX_CONTENT_LENGTH"] = 50 * 1024 * 1024


DB_CONFIG = {
    # Keep credentials outside the repository. Set these in the service
    # environment (or its systemd/supervisor configuration) before startup.
    "host": os.getenv("CPA_DB_HOST", ""),
    "user": os.getenv("CPA_DB_USER", ""),
    "password": os.getenv("CPA_DB_PASSWORD", ""),
    "database": os.getenv("CPA_DB_NAME", "CUST_TECH_DB"),
    "charset": "utf8mb4",
    "autocommit": True,
}


SCRIPT_NAME = os.getenv("SUPPRESSION_SCRIPT_PATH", str(BASE_DIR / "main.py"))
PYTHON_BIN = os.getenv("APP_PYTHON_BIN", "python3.9")

# Subprocess timeout in seconds for background jobs (default 2 hours)
JOB_TIMEOUT = int(os.getenv("JOB_TIMEOUT_SECONDS", "7200"))

# Per-channel DB columns that can be updated
_CHANNEL_COLUMNS = {
    "GREEN_STATUS", "BLUE_STATUS", "ARCAMAX_STATUS", "ORANGE_STATUS", "APPTNESS_STATUS",
    "GREEN_FTP",    "BLUE_FTP",    "ARCAMAX_FTP",    "ORANGE_FTP",    "APPTNESS_FTP",
    "GREEN_FILECOUNT",  "BLUE_FILECOUNT",  "ARCAMAX_FILECOUNT",  "ORANGE_FILECOUNT",  "APPTNESS_FILECOUNT",
    "GREEN_FILENAME",   "BLUE_FILENAME",   "ARCAMAX_FILENAME",   "ORANGE_FILENAME",   "APPTNESS_FILENAME",
    # absolute local file path for each channel output file
    "GREEN_FILEPATH",   "BLUE_FILEPATH",   "ARCAMAX_FILEPATH",   "ORANGE_FILEPATH",   "APPTNESS_FILEPATH",
    # file size in bytes for each channel output file
    "GREEN_FILESIZE",   "BLUE_FILESIZE",   "ARCAMAX_FILESIZE",   "ORANGE_FILESIZE",   "APPTNESS_FILESIZE",
    "DOORDASH_EMAIL_FTP", "DOORDASH_MD5HASH_FTP",
    "DOORDASH_EMAIL_FILECOUNT", "DOORDASH_MD5HASH_FILECOUNT",
}

# All recognised channel names (excluding ALL)
_ALL_CHANNELS = ("GREEN", "BLUE", "ARCAMAX", "ORANGE", "APPTNESS")
_PRIVILEGED_USERS = {"admin", "jaideep"}
_DB_NOW = object()



def get_db():
    if pymysql is None:
        raise RuntimeError("PyMySQL is not installed. Run: pip install pymysql")
    missing = [key for key in ("host", "user", "password") if not DB_CONFIG[key]]
    if missing:
        raise RuntimeError(
            "Missing database configuration: set "
            + ", ".join("CPA_DB_" + key.upper() for key in missing)
            + "."
        )
    return pymysql.connect(**DB_CONFIG)



def now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")



def login_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if "user_id" not in session:
            return redirect(url_for("login"))
        return fn(*args, **kwargs)
    return wrapper



def init_db():
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    username VARCHAR(100) NOT NULL UNIQUE,
                    password_hash VARCHAR(255) NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS requests (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    request_uuid    VARCHAR(64)  NOT NULL UNIQUE,
                    request_name    VARCHAR(255) NOT NULL UNIQUE,
                    request_type    ENUM('Suppression','Mailing','Doordash') NOT NULL DEFAULT 'Suppression',
                    client_name     VARCHAR(255) NOT NULL DEFAULT '',
                    created_by      INT NOT NULL,
                    criteria_type   VARCHAR(50) NOT NULL,
                    comp_type       VARCHAR(20) NOT NULL DEFAULT 'include',
                    channel         VARCHAR(100) NOT NULL DEFAULT 'ALL',
                    criteria_value  VARCHAR(500) NULL,
                    zip_file_path   VARCHAR(500) NULL,
                    criteria_json   MEDIUMTEXT NULL,
                    merge_source_request_id BIGINT NULL,
                    responder_match TINYINT(1) NOT NULL DEFAULT 0,
                    responder_days  INT NULL,
                    zip_radius      INT NULL,
                    doordash_orange_email_only TINYINT(1) NOT NULL DEFAULT 0,
                    GREEN_MERGE_STATUS VARCHAR(20) NULL,
                    BLUE_MERGE_STATUS VARCHAR(20) NULL,
                    ARCAMAX_MERGE_STATUS VARCHAR(20) NULL,
                    ORANGE_MERGE_STATUS VARCHAR(20) NULL,
                    ORANGE_MERGE_SOURCE_FILEPATH VARCHAR(500) NULL,
                    APPTNESS_MERGE_STATUS VARCHAR(20) NULL,
                    DOORDASH_EMAIL_FILEPATH VARCHAR(500) NULL,
                    DOORDASH_MD5HASH_FILEPATH VARCHAR(500) NULL,
                    DOORDASH_EMAIL_MERGE_STATUS VARCHAR(20) NULL,
                    DOORDASH_MD5HASH_MERGE_STATUS VARCHAR(20) NULL,
                    output_dir      VARCHAR(255) NOT NULL,
                    overall_status  ENUM('inprogress','completed','failed') NOT NULL DEFAULT 'inprogress',
                    GREEN_STATUS    VARCHAR(50)  NULL,
                    BLUE_STATUS     VARCHAR(50)  NULL,
                    ARCAMAX_STATUS  VARCHAR(50)  NULL,
                    ORANGE_STATUS   VARCHAR(50)  NULL,
                    APPTNESS_STATUS VARCHAR(50)  NULL,
                    GREEN_FTP       VARCHAR(500) NULL,
                    BLUE_FTP        VARCHAR(500) NULL,
                    ARCAMAX_FTP     VARCHAR(500) NULL,
                    ORANGE_FTP      VARCHAR(500) NULL,
                    APPTNESS_FTP    VARCHAR(500) NULL,
                    GREEN_FILECOUNT VARCHAR(50)  NULL,
                    BLUE_FILECOUNT  VARCHAR(50)  NULL,
                    ARCAMAX_FILECOUNT VARCHAR(50) NULL,
                    ORANGE_FILECOUNT VARCHAR(50) NULL,
                    APPTNESS_FILECOUNT VARCHAR(50) NULL,
                    GREEN_FILENAME  VARCHAR(500) NULL,
                    BLUE_FILENAME   VARCHAR(500) NULL,
                    ARCAMAX_FILENAME VARCHAR(500) NULL,
                    ORANGE_FILENAME VARCHAR(500) NULL,
                    APPTNESS_FILENAME VARCHAR(500) NULL,
                    GREEN_FILEPATH  VARCHAR(500) NULL,
                    BLUE_FILEPATH   VARCHAR(500) NULL,
                    ARCAMAX_FILEPATH VARCHAR(500) NULL,
                    ORANGE_FILEPATH VARCHAR(500) NULL,
                    APPTNESS_FILEPATH VARCHAR(500) NULL,
                    GREEN_FILESIZE  BIGINT       NULL,
                    BLUE_FILESIZE   BIGINT       NULL,
                    ARCAMAX_FILESIZE BIGINT      NULL,
                    ORANGE_FILESIZE BIGINT       NULL,
                    APPTNESS_FILESIZE BIGINT      NULL,
                    command_text    TEXT NULL,
                    log_file        VARCHAR(500) NULL,
                    stdout_text     MEDIUMTEXT NULL,
                    stderr_text     MEDIUMTEXT NULL,
                    return_code     INT NULL,
                    created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    started_at      DATETIME NULL,
                    finished_at     DATETIME NULL,
                    FOREIGN KEY (created_by) REFERENCES users(id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
            """)

            # ── Migrate existing installs ──────────────────────────────────
            # Fix channel: ENUM -> VARCHAR so 'GREEN,ORANGE' is stored correctly
            _modify_column_if_enum(cur, "requests", "channel",
                                   "VARCHAR(100) NOT NULL DEFAULT 'ALL'")
            _modify_column_if_enum(cur, "requests", "criteria_type",
                                   "VARCHAR(50) NOT NULL")
            _modify_column_if_enum(cur, "requests", "comp_type",
                                   "VARCHAR(20) NOT NULL DEFAULT 'include'")
            _add_column_if_missing(cur, "requests", "criteria_json", "MEDIUMTEXT NULL")
            _add_column_if_missing(cur, "requests", "merge_source_request_id", "BIGINT NULL")
            _add_column_if_missing(cur, "requests", "responder_match", "TINYINT(1) NOT NULL DEFAULT 0")
            _add_column_if_missing(cur, "requests", "responder_days", "INT NULL")
            _add_column_if_missing(cur, "requests", "zip_radius", "INT NULL")
            _add_column_if_missing(cur, "requests", "doordash_orange_email_only", "TINYINT(1) NOT NULL DEFAULT 0")
            for channel_name in _ALL_CHANNELS:
                _add_column_if_missing(cur, "requests", channel_name + "_MERGE_STATUS", "VARCHAR(20) NULL")
            _add_column_if_missing(cur, "requests", "ORANGE_MERGE_SOURCE_FILEPATH", "VARCHAR(500) NULL")

            _add_column_if_missing(cur, "requests", "APPTNESS_STATUS", "VARCHAR(50) NULL")
            _add_column_if_missing(cur, "requests", "APPTNESS_FTP", "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "APPTNESS_FILECOUNT", "VARCHAR(50) NULL")
            _add_column_if_missing(cur, "requests", "APPTNESS_FILENAME", "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "APPTNESS_FILEPATH", "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "APPTNESS_FILESIZE", "BIGINT NULL")
            _add_column_if_missing(cur, "requests", "GREEN_FTP",        "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "BLUE_FTP",         "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "ARCAMAX_FTP",      "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "ORANGE_FTP",       "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "GREEN_FILECOUNT",  "VARCHAR(50) NULL")
            _add_column_if_missing(cur, "requests", "BLUE_FILECOUNT",   "VARCHAR(50) NULL")
            _add_column_if_missing(cur, "requests", "ARCAMAX_FILECOUNT","VARCHAR(50) NULL")
            _add_column_if_missing(cur, "requests", "ORANGE_FILECOUNT", "VARCHAR(50) NULL")
            _add_column_if_missing(cur, "requests", "GREEN_FILENAME",   "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "BLUE_FILENAME",    "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "ARCAMAX_FILENAME", "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "ORANGE_FILENAME",  "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "GREEN_FILEPATH",   "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "BLUE_FILEPATH",    "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "ARCAMAX_FILEPATH", "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "ORANGE_FILEPATH",  "VARCHAR(500) NULL")
            # ── NEW: file size columns (bytes) ─────────────────────────────
            _add_column_if_missing(cur, "requests", "GREEN_FILESIZE",   "BIGINT NULL")
            _add_column_if_missing(cur, "requests", "BLUE_FILESIZE",    "BIGINT NULL")
            _add_column_if_missing(cur, "requests", "ARCAMAX_FILESIZE", "BIGINT NULL")
            _add_column_if_missing(cur, "requests", "ORANGE_FILESIZE",  "BIGINT NULL")
            _add_column_if_missing(cur, "requests", "DOORDASH_EMAIL_FTP", "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "DOORDASH_MD5HASH_FTP", "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "DOORDASH_EMAIL_FILECOUNT", "BIGINT NULL")
            _add_column_if_missing(cur, "requests", "DOORDASH_MD5HASH_FILECOUNT", "BIGINT NULL")
            _add_column_if_missing(cur, "requests", "DOORDASH_EMAIL_FILEPATH", "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "DOORDASH_MD5HASH_FILEPATH", "VARCHAR(500) NULL")
            _add_column_if_missing(cur, "requests", "DOORDASH_EMAIL_MERGE_STATUS", "VARCHAR(20) NULL")
            _add_column_if_missing(cur, "requests", "DOORDASH_MD5HASH_MERGE_STATUS", "VARCHAR(20) NULL")

            cur.execute("""
                CREATE TABLE IF NOT EXISTS filedetails (
                    id           INT AUTO_INCREMENT PRIMARY KEY,
                    requestid    VARCHAR(64)  NOT NULL,
                    requestname  VARCHAR(255) NOT NULL,
                    filespath    VARCHAR(500) NULL,
                    jsondata     MEDIUMTEXT   NULL,
                    created_at   TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at   TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                                             ON UPDATE CURRENT_TIMESTAMP,
                    UNIQUE KEY uq_requestid (requestid)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS request_criteria (
                    id BIGINT AUTO_INCREMENT PRIMARY KEY,
                    request_id INT NOT NULL,
                    criteria_type VARCHAR(50) NOT NULL,
                    comparison_type VARCHAR(50) NOT NULL,
                    criteria_value MEDIUMTEXT NULL,
                    zip_file_path VARCHAR(500) NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (request_id) REFERENCES requests(id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
            """)
            admin_user = os.getenv("APP_DEFAULT_ADMIN", "admin")
            admin_pass = os.getenv("APP_DEFAULT_ADMIN_PASSWORD", "")
            cur.execute("SELECT id FROM users WHERE username=%s", (admin_user,))
            if not cur.fetchone():
                cur.execute(
                    "INSERT INTO users (username, password_hash) VALUES (%s, %s)",
                    (admin_user, generate_password_hash(admin_pass)),
                )
    finally:
        conn.close()



def _add_column_if_missing(cur, table, column, column_def):
    try:
        cur.execute(
            f"ALTER TABLE `{table}` ADD COLUMN `{column}` {column_def}"
        )
    except Exception as exc:
        if "1060" not in str(exc) and "Duplicate column" not in str(exc):
            raise


def _modify_column_if_enum(cur, table, column, new_def):
    """
    Check whether `column` in `table` is currently an ENUM type.
    If so, ALTER it to the new definition (VARCHAR).
    This is idempotent — safe to call on every startup.
    """
    try:
        cur.execute(
            """
            SELECT DATA_TYPE
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = DATABASE()
              AND TABLE_NAME   = %s
              AND COLUMN_NAME  = %s
            """,
            (table, column),
        )
        row = cur.fetchone()
        if row and row[0].lower() == "enum":
            cur.execute(
                f"ALTER TABLE `{table}` MODIFY COLUMN `{column}` {new_def}"
            )
    except Exception as exc:
        import logging as _log
        _log.getLogger(__name__).warning(
            f"_modify_column_if_enum({table}.{column}): {exc}"
        )



# ─── DB helpers ─────────────────────────────────────────────────────


def get_user_by_username(username):
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT id, username, password_hash FROM users WHERE username=%s", (username,))
            row = cur.fetchone()
            if not row:
                return None
            return {"id": row[0], "username": row[1], "password_hash": row[2]}
    finally:
        conn.close()



def is_request_name_taken(name):
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT id FROM requests WHERE request_name=%s", (name,))
            return cur.fetchone() is not None
    finally:
        conn.close()


def is_client_name_taken_today(client_name):
    """Return whether the client name is already used on the DB server's current day."""
    normalized_name = client_name.strip()
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id
                FROM requests
                WHERE LOWER(TRIM(client_name)) = LOWER(TRIM(%s))
                  AND created_at >= CURDATE()
                  AND created_at < CURDATE() + INTERVAL 1 DAY
                LIMIT 1
                """,
                (normalized_name,),
            )
            return cur.fetchone() is not None
    finally:
        conn.close()



def _resolve_channel_statuses(channel_str):
    """
    Given a comma-separated channel string (e.g. "GREEN,ORANGE" or "ALL"),
    return a dict of initial per-channel STATUS values:
      - selected channels   -> None           (updated after job finishes)
      - unselected channels -> 'NOT_SELECTED'
    When channel_str is 'ALL', every channel is considered selected.
    """
    if channel_str.upper() == "ALL":
        selected = set(_ALL_CHANNELS)
    else:
        selected = {ch.strip().upper() for ch in channel_str.split(",") if ch.strip()}

    statuses = {}
    for ch in _ALL_CHANNELS:
        statuses[f"{ch}_STATUS"] = None if ch in selected else "NOT_SELECTED"
    return statuses



def insert_request(record):
    """Insert a new request row and return the auto-increment DB id."""
    conn = get_db()
    try:
        with conn.cursor() as cur:
            # Normalise channel: store as comma-separated string (e.g. "GREEN,ORANGE")
            channel_val = record["channel"]
            if isinstance(channel_val, list):
                channel_val = ",".join(channel_val)

            # Pre-compute initial per-channel STATUS values
            ch_statuses = _resolve_channel_statuses(channel_val)

            cur.execute(
                """
                INSERT INTO requests (
                    request_uuid, request_name, request_type, client_name,
                    created_by, criteria_type, comp_type, channel,
                    criteria_value, zip_file_path, criteria_json, merge_source_request_id,
                    responder_match, responder_days, zip_radius, doordash_orange_email_only,
                    output_dir, overall_status,
                    command_text, log_file, stdout_text, stderr_text,
                    return_code, started_at, finished_at,
                    GREEN_STATUS, BLUE_STATUS, ARCAMAX_STATUS, ORANGE_STATUS,
                    APPTNESS_STATUS
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                """,
                (
                    record["request_uuid"], record["request_name"], record["request_type"],
                    record["client_name"], record["created_by"], record["criteria_type"],
                    record["comp_type"], channel_val, record.get("criteria_value"),
                    record.get("zip_file_path"), record.get("criteria_json"),
                    record.get("merge_source_request_id"), int(bool(record.get("responder_match"))),
                    record.get("responder_days"), record.get("zip_radius"),
                    int(bool(record.get("doordash_orange_email_only"))),
                    record["output_dir"], record["overall_status"],
                    record.get("command_text"), record.get("log_file"),
                    record.get("stdout_text", ""), record.get("stderr_text", ""),
                    record.get("return_code"), record.get("started_at"), record.get("finished_at"),
                    ch_statuses["GREEN_STATUS"], ch_statuses["BLUE_STATUS"],
                    ch_statuses["ARCAMAX_STATUS"], ch_statuses["ORANGE_STATUS"],
                    ch_statuses["APPTNESS_STATUS"],
                )
            )
            return cur.lastrowid
    finally:
        conn.close()



def upsert_filedetails(request_uuid, request_name, filespath, file_details):
    jsondata = json.dumps(file_details, indent=2)
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO filedetails (requestid, requestname, filespath, jsondata)
                VALUES (%s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE
                    requestname = VALUES(requestname),
                    filespath   = VALUES(filespath),
                    jsondata    = VALUES(jsondata)
                """,
                (request_uuid, request_name, filespath, jsondata)
            )
    finally:
        conn.close()



def fetch_filedetails(request_uuid):
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT jsondata FROM filedetails WHERE requestid=%s",
                (request_uuid,)
            )
            row = cur.fetchone()
            if not row or not row[0]:
                return []
            return json.loads(row[0])
    finally:
        conn.close()



def update_request_db(request_uuid, **kwargs):
    """Update request row. Accepts both core columns and per-channel columns."""
    if not kwargs:
        return
    _core_allowed = {
        "overall_status", "command_text", "log_file", "stdout_text",
        "stderr_text", "return_code", "started_at", "finished_at",
    }
    allowed = _core_allowed | _CHANNEL_COLUMNS
    fields, values = [], []
    for key, value in kwargs.items():
        if key in allowed:
            if key in ("started_at", "finished_at") and value is _DB_NOW:
                fields.append(f"`{key}`=NOW()")
            else:
                fields.append(f"`{key}`=%s")
                values.append(value)
    if not fields:
        return
    values.append(request_uuid)
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(f"UPDATE requests SET {', '.join(fields)} WHERE request_uuid=%s", values)
    finally:
        conn.close()



def get_request_overall_status(request_uuid):
    """Return the status already set by a request processor, if any."""
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT overall_status FROM requests WHERE request_uuid=%s",
                (request_uuid,),
            )
            row = cur.fetchone()
            return row[0] if row else None
    finally:
        conn.close()


def _request_scope(username):
    """Return SQL scope and parameters for the current user's request data."""
    if (username or "").lower() in _PRIVILEGED_USERS:
        return "", []
    return "WHERE u.username=%s", [username]


def _criteria_display(criteria_type, criteria_value, comp_type, criteria_json):
    """Return human-readable criterion values for the request registry.

    Multi-criterion rows retain their one-column database summary for backwards
    compatibility, but the UI should show each saved criterion and comparison
    rather than the generic "Multiple criteria (OR)" text.
    """
    if str(criteria_type or '').lower() != 'multi':
        return criteria_value or '-', comp_type or '-'

    try:
        items = json.loads(criteria_json or '[]')
    except (TypeError, ValueError):
        return criteria_value or '-', comp_type or '-'
    if not isinstance(items, list) or not items:
        return criteria_value or '-', comp_type or '-'

    labels = {
        'age': 'Age',
        'state': 'State',
        'zips': 'ZIP',
        'zip': 'ZIP',
        'gender': 'Gender',
    }
    comparison_labels = {
        'greater': 'Greater Than',
        'less': 'Lesser Than',
        'between': 'Between',
        'include': 'Include',
        'exclude': 'Exclude',
    }
    value_parts = []
    comparison_parts = []
    for item in items:
        if not isinstance(item, dict):
            continue
        kind = str(item.get('type') or '').lower()
        label = labels.get(kind, kind.title() or 'Criterion')
        comparison = str(item.get('comparison') or '').lower()
        if kind == 'age' and comparison == 'between':
            value = '{0}-{1}'.format(item.get('from', ''), item.get('to', ''))
        elif kind in {'state', 'gender'}:
            values = item.get('values') or []
            if isinstance(values, str):
                values = [value.strip() for value in values.split(',')]
            value = ', '.join(str(value) for value in values if str(value).strip())
        elif kind in {'zip', 'zips'}:
            value = 'Uploaded ZIP file'
        else:
            value = str(item.get('value') or '-')
        value_parts.append('{0}: {1}'.format(label, value or '-'))
        comparison_parts.append('{0}: {1}'.format(
            label, comparison_labels.get(comparison, comparison or '-')
        ))
    return (' | '.join(value_parts) or criteria_value or '-',
            ' | '.join(comparison_parts) or comp_type or '-')


def fetch_all_requests(limit=200, username=None):
    """Fetch all requests including per-channel statuses and file details."""
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT
                    r.request_uuid, r.request_name, r.request_type, r.client_name,
                    r.criteria_type, r.comp_type, r.channel, r.criteria_value,
                    r.zip_file_path, r.output_dir, r.overall_status,
                    r.created_at, r.started_at, r.finished_at, r.return_code,
                    u.username,
                    r.GREEN_STATUS, r.BLUE_STATUS, r.ARCAMAX_STATUS, r.ORANGE_STATUS,
                    r.APPTNESS_STATUS,
                    r.GREEN_FTP,    r.BLUE_FTP,    r.ARCAMAX_FTP,    r.ORANGE_FTP,    r.APPTNESS_FTP,
                    r.GREEN_FILECOUNT, r.BLUE_FILECOUNT, r.ARCAMAX_FILECOUNT, r.ORANGE_FILECOUNT, r.APPTNESS_FILECOUNT,
                    r.GREEN_FILEPATH,  r.BLUE_FILEPATH,  r.ARCAMAX_FILEPATH,  r.ORANGE_FILEPATH, r.APPTNESS_FILEPATH,
                    r.GREEN_FILESIZE,  r.BLUE_FILESIZE,  r.ARCAMAX_FILESIZE,  r.ORANGE_FILESIZE, r.APPTNESS_FILESIZE,
                    r.DOORDASH_EMAIL_FTP, r.DOORDASH_MD5HASH_FTP,
                    r.DOORDASH_EMAIL_FILECOUNT, r.DOORDASH_MD5HASH_FILECOUNT,
                    r.GREEN_MERGE_STATUS, r.BLUE_MERGE_STATUS, r.ARCAMAX_MERGE_STATUS,
                    r.ORANGE_MERGE_STATUS, r.APPTNESS_MERGE_STATUS,
                    r.DOORDASH_EMAIL_FILEPATH, r.DOORDASH_MD5HASH_FILEPATH,
                    r.DOORDASH_EMAIL_MERGE_STATUS, r.DOORDASH_MD5HASH_MERGE_STATUS,
                    r.criteria_json, r.responder_match, r.responder_days,
                    r.merge_source_request_id,
                    merge_source.request_name AS merge_source_request_name,
                    r.zip_radius, r.doordash_orange_email_only
                FROM requests r
                JOIN users u ON u.id = r.created_by
                LEFT JOIN requests merge_source ON merge_source.id = r.merge_source_request_id
                {scope}
                ORDER BY r.id DESC LIMIT %s
            """.format(scope=_request_scope(username)[0]), tuple(_request_scope(username)[1] + [limit]))
            rows = cur.fetchall()
            results = []
            for row in rows:
                merge_only_names = []
                if row[4] == 'merge_only':
                    try:
                        metadata = json.loads(row[54] or '{}')
                        if isinstance(metadata, dict) and isinstance(metadata.get('merge_source_names'), list):
                            merge_only_names = [str(n) for n in metadata['merge_source_names']]
                    except (TypeError, ValueError):
                        pass
                criteria_value_display, comp_type_display = _criteria_display(
                    row[4], row[7], row[5], row[54]
                )
                results.append({
                    "request_uuid":     row[0],
                    "request_name":     row[1],
                    "request_type":     row[2],
                    "client_name":      row[3],
                    "criteria_type":    row[4],
                    "comp_type":        row[5],
                    "channel":          row[6],
                    "criteria_value":   row[7],
                    "criteria_value_display": criteria_value_display,
                    "comp_type_display": comp_type_display,
                    "zip_file_path":    row[8],
                    "output_dir":       row[9],
                    "overall_status":   row[10],
                    "created_at":       str(row[11]),
                    "started_at":       str(row[12]) if row[12] else None,
                    "finished_at":      str(row[13]) if row[13] else None,
                    "return_code":      row[14],
                    "username":         row[15],
                    "GREEN_STATUS":     row[16] or "",
                    "BLUE_STATUS":      row[17] or "",
                    "ARCAMAX_STATUS":   row[18] or "",
                    "ORANGE_STATUS":    row[19] or "",
                    "APPTNESS_STATUS":  row[20] or "",
                    "GREEN_FTP":        row[21] or "",
                    "BLUE_FTP":         row[22] or "",
                    "ARCAMAX_FTP":      row[23] or "",
                    "ORANGE_FTP":       row[24] or "",
                    "APPTNESS_FTP":     row[25] or "",
                    "GREEN_FILECOUNT":  row[26] or "",
                    "BLUE_FILECOUNT":   row[27] or "",
                    "ARCAMAX_FILECOUNT":row[28] or "",
                    "ORANGE_FILECOUNT": row[29] or "",
                    "APPTNESS_FILECOUNT": row[30] or "",
                    "GREEN_FILEPATH":   row[31] or "", "BLUE_FILEPATH": row[32] or "",
                    "ARCAMAX_FILEPATH": row[33] or "", "ORANGE_FILEPATH": row[34] or "",
                    "APPTNESS_FILEPATH": row[35] or "", "GREEN_FILESIZE": row[36],
                    "BLUE_FILESIZE": row[37], "ARCAMAX_FILESIZE": row[38],
                    "ORANGE_FILESIZE": row[39], "APPTNESS_FILESIZE": row[40],
                    "DOORDASH_EMAIL_FTP": row[41] or "", "DOORDASH_MD5HASH_FTP": row[42] or "",
                    "DOORDASH_EMAIL_FILECOUNT": row[43], "DOORDASH_MD5HASH_FILECOUNT": row[44],
                    "GREEN_MERGE_STATUS": row[45] or "", "BLUE_MERGE_STATUS": row[46] or "",
                    "ARCAMAX_MERGE_STATUS": row[47] or "", "ORANGE_MERGE_STATUS": row[48] or "",
                    "APPTNESS_MERGE_STATUS": row[49] or "",
                    "DOORDASH_EMAIL_FILEPATH": row[50] or "", "DOORDASH_MD5HASH_FILEPATH": row[51] or "",
                    "DOORDASH_EMAIL_MERGE_STATUS": row[52] or "", "DOORDASH_MD5HASH_MERGE_STATUS": row[53] or "",
                    "criteria_json": row[54],
                    "responder_match": bool(row[55]),
                    "responder_days": row[56],
                    "merge_source_request_id": row[57],
                    "merge_source_request_name": row[58] or "",
                    "zip_radius": row[59],
                    "doordash_orange_email_only": (None if row[60] is None else bool(row[60])),
                    "merge_only_sources": merge_only_names,
                })
            return results
    finally:
        conn.close()



def fetch_dashboard_stats(username=None):
    conn = get_db()
    try:
        with conn.cursor() as cur:
            where, params = _request_scope(username)
            cur.execute("""
                SELECT
                    COUNT(*) AS total,
                    SUM(overall_status='completed') AS completed,
                    SUM(overall_status='failed') AS failed,
                    SUM(overall_status='inprogress') AS inprogress,
                    COUNT(DISTINCT request_type) AS types
                FROM requests r JOIN users u ON u.id=r.created_by {where}
            """.format(where=where), tuple(params))
            row = cur.fetchone()
            total = row[0] or 0
            completed = int(row[1] or 0)
            failed = int(row[2] or 0)
            inprogress = int(row[3] or 0)


            cur.execute("""
                SELECT request_type,
                       SUM(overall_status='completed') AS completed,
                       SUM(overall_status='failed') AS failed,
                       COUNT(*) AS total
                FROM requests r JOIN users u ON u.id=r.created_by {where} GROUP BY request_type
            """.format(where=where), tuple(params))
            by_type = {}
            for r in cur.fetchall():
                by_type[r[0]] = {"completed": int(r[1] or 0), "failed": int(r[2] or 0), "total": int(r[3] or 0)}


            cur.execute("""
                SELECT criteria_type, COUNT(*) AS total
                FROM requests r JOIN users u ON u.id=r.created_by {where} GROUP BY criteria_type
            """.format(where=where), tuple(params))
            by_criteria = {r[0]: int(r[1] or 0) for r in cur.fetchall()}


            cur.execute("""
                SELECT channel, COUNT(*) AS total
                FROM requests r JOIN users u ON u.id=r.created_by {where} GROUP BY channel
            """.format(where=where), tuple(params))
            by_channel = {r[0]: int(r[1] or 0) for r in cur.fetchall()}


            return {
                "total": total,
                "completed": completed,
                "failed": failed,
                "inprogress": inprogress,
                "completed_pct": round(completed / total * 100) if total else 0,
                "failed_pct": round(failed / total * 100) if total else 0,
                "by_type": by_type,
                "by_criteria": by_criteria,
                "by_channel": by_channel,
            }
    finally:
        conn.close()



def build_chart_data(stats):
    by_type     = stats.get("by_type", {})
    by_criteria = stats.get("by_criteria", {})
    by_channel  = stats.get("by_channel", {})


    type_labels    = list(by_type.keys())
    type_values    = [v["total"]     for v in by_type.values()]
    type_completed = [v["completed"] for v in by_type.values()]
    type_failed    = [v["failed"]    for v in by_type.values()]


    return {
        "type_labels":      type_labels    if type_labels    else ["No data"],
        "type_values":      type_values    if type_values    else [0],
        "type_completed":   type_completed if type_completed else [0],
        "type_failed":      type_failed    if type_failed    else [0],
        "criteria_labels":  list(by_criteria.keys())   if by_criteria else ["No data"],
        "criteria_values":  list(by_criteria.values()) if by_criteria else [0],
        "channel_labels":   list(by_channel.keys())    if by_channel  else ["No data"],
        "channel_values":   list(by_channel.values())  if by_channel  else [0],
    }



def find_latest_log(output_dir):
    log_dir = Path(output_dir) / "logs"
    if not log_dir.exists():
        return None
    files = sorted(log_dir.glob("*.log"), key=lambda p: p.stat().st_mtime, reverse=True)
    return str(files[0]) if files else None



def build_command(payload, db_id, uploaded_zip=None):
    """
    Build the subprocess command list for main.py.

    The --channel flag is repeated once per channel so argparse (action='append')
    receives individual valid choices instead of a comma-joined string.

    Example:
        channels_raw = "GREEN,ORANGE"
        -> [..., '--channel', 'GREEN', '--channel', 'ORANGE', ...]
    """
    criteria = payload["criteria_type"]

    # Split comma-separated channels, strip whitespace, deduplicate
    raw_channels = payload["channel"].upper()
    channels = list(dict.fromkeys(
        ch.strip() for ch in raw_channels.split(",") if ch.strip()
    ))

    cmd = [
        PYTHON_BIN, SCRIPT_NAME,
        "--request-type",  payload["request_type"],
        "--criteria-type", criteria,
        "--comp-type",     payload["comp_type"],
        "--output-dir",    payload["output_dir"],
    ]

    # Append one --channel flag per channel value
    for ch in channels:
        cmd.extend(["--channel", ch])

    # The processor reads the authoritative criteria JSON from the request
    # row.  Keeping only the request ID here avoids parsing a Between age
    # value such as "45,60" as a single integer in argparse.
    cmd.extend(["--request-id", str(db_id)])
    if uploaded_zip:
        cmd.extend(["--zip-file", str(uploaded_zip)])

    return cmd


def _fetch_notification_request(request_uuid):
    """Read the same request metadata used by processor notifications."""
    conn = get_db()
    try:
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(
                """
                SELECT r.id, r.request_name, r.client_name, r.request_type,
                       r.criteria_type, r.criteria_value, r.comp_type,
                       r.criteria_json, r.channel, r.output_dir,
                       r.responder_match, r.responder_days, r.zip_radius,
                       r.merge_source_request_id, u.username,
                       source.request_name AS merge_source_request_name
                  FROM requests r
                  JOIN users u ON u.id=r.created_by
             LEFT JOIN requests source ON source.id=r.merge_source_request_id
                 WHERE r.request_uuid=%s
                """,
                (request_uuid,),
            )
            return cur.fetchone()
    finally:
        conn.close()


def _send_failure_notification_if_needed(request_uuid, error_message, output_dir):
    """Guarantee one concise failure mail even when a processor exits early."""
    import logging as _log
    try:
        from utils import error_notification_sent, send_error_email

        latest_log = find_latest_log(output_dir)
        run_dir = Path(latest_log).parent.parent if latest_log else Path(output_dir)
        if error_notification_sent(run_dir):
            _log.getLogger(__name__).info(
                "Failure email already sent by processor for %s; fallback skipped.",
                request_uuid,
            )
            return
        request_details = _fetch_notification_request(request_uuid)
        if not request_details:
            _log.getLogger(__name__).error(
                "Unable to send failure email: request %s was not found.", request_uuid
            )
            return
        send_error_email(request_details, error_message, run_dir)
    except Exception as exc:
        # Notification failure must never hide the original request failure.
        _log.getLogger(__name__).exception(
            "Failure-notification fallback failed for %s: %s", request_uuid, exc
        )



def run_job(request_uuid, request_name, cmd, output_dir):
    import logging as _log
    update_request_db(
        request_uuid,
        overall_status="inprogress",
        started_at=_DB_NOW,
        command_text=" ".join(shlex.quote(c) for c in cmd)
    )
    try:
        proc = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(BASE_DIR),
            timeout=JOB_TIMEOUT,
        )
        stdout_text = proc.stdout.decode("utf-8", "ignore") if proc.stdout else ""
        stderr_text = proc.stderr.decode("utf-8", "ignore") if proc.stderr else ""
        log_file    = find_latest_log(output_dir)
        final_status = "failed" if proc.returncode != 0 else "completed"

        # Channel processors can set overall_status=failed before returning.
        # Never replace that explicit failure merely because the command exits 0.
        if proc.returncode == 0 and get_request_overall_status(request_uuid) == "failed":
            final_status = "failed"

        update_request_db(
            request_uuid,
            overall_status=final_status,
            finished_at=_DB_NOW,
            return_code=proc.returncode,
            stdout_text=stdout_text[-20000:],
            stderr_text=stderr_text[-20000:],
            log_file=log_file,
        )

        if final_status == "completed":
            _persist_filedetails_to_db(request_uuid, request_name, output_dir)
        else:
            _send_failure_notification_if_needed(
                request_uuid, stderr_text or stdout_text or
                "Request process exited with code {0}.".format(proc.returncode),
                output_dir,
            )

    except subprocess.TimeoutExpired:
        _log.getLogger(__name__).error(
            f"run_job timeout ({JOB_TIMEOUT}s) for {request_uuid}"
        )
        update_request_db(
            request_uuid,
            overall_status="failed",
            finished_at=_DB_NOW,
            return_code=-2,
            stderr_text=f"Job timed out after {JOB_TIMEOUT} seconds.",
            log_file=find_latest_log(output_dir),
        )
        _send_failure_notification_if_needed(
            request_uuid, "Job timed out after {0} seconds.".format(JOB_TIMEOUT), output_dir
        )
    except Exception as exc:
        update_request_db(
            request_uuid,
            overall_status="failed",
            finished_at=_DB_NOW,
            return_code=-1,
            stderr_text=str(exc),
            log_file=find_latest_log(output_dir),
        )
        _send_failure_notification_if_needed(request_uuid, str(exc), output_dir)


def launch_job(request_uuid, request_name, cmd, output_dir):
    """Run the job supervisor outside the lifetime of the Gunicorn worker."""
    runner_dir = Path(output_dir)
    runner_dir.mkdir(parents=True, exist_ok=True)
    runner_log = runner_dir / "job_runner.log"
    args = [sys.executable, str(BASE_DIR / "job_runner.py"), request_uuid,
            request_name, output_dir, json.dumps(cmd)]
    with runner_log.open("ab") as log_stream:
        proc = subprocess.Popen(
            args, cwd=str(BASE_DIR), stdin=subprocess.DEVNULL,
            stdout=log_stream, stderr=subprocess.STDOUT,
            start_new_session=True, close_fds=True,
        )
    # Reap the supervisor if this worker remains alive. A worker restart does
    # not stop the supervisor; its new parent reaps it when it exits.
    try:
        threading.Thread(target=proc.wait, daemon=True).start()
    except RuntimeError:
        pass  # The supervisor has already started and must not be resubmitted.
    return proc.pid



def _persist_filedetails_to_db(request_uuid, request_name, output_dir):
    """
    Read filedetails.json produced by send_success_email, upsert it into
    the filedetails table, AND update the per-channel columns on the
    requests table (GREEN_STATUS, GREEN_FILENAME, GREEN_FILECOUNT,
    GREEN_FILEPATH, GREEN_FILESIZE, etc.) so the UI shows real values.

    Only channels that are NOT already 'NOT_SELECTED' are overwritten,
    preserving the NOT_SELECTED sentinel for channels that were never run.
    """
    import logging as _log
    out_path   = Path(output_dir)
    json_files = sorted(
        out_path.glob("**/logs/filedetails.json"),
        key=lambda p: p.stat().st_mtime,
        reverse=True
    )
    if not json_files:
        return
    latest_json = json_files[0]
    try:
        with open(str(latest_json), "r") as jf:
            file_details = json.load(jf)

        # ── 1. Upsert into filedetails table ─────────────────────────────
        upsert_filedetails(request_uuid, request_name, str(latest_json), file_details)

        # ── 2. Fetch current channel statuses to guard NOT_SELECTED ──
        conn = get_db()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT GREEN_STATUS, BLUE_STATUS, ARCAMAX_STATUS, ORANGE_STATUS, APPTNESS_STATUS
                    FROM requests WHERE request_uuid=%s
                    """,
                    (request_uuid,),
                )
                row = cur.fetchone()
        finally:
            conn.close()

        existing_statuses = {}
        if row:
            for i, ch in enumerate(_ALL_CHANNELS):
                existing_statuses[ch] = row[i] or ""

        conn = get_db()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT request_type, request_name, DATE(created_at) FROM requests WHERE request_uuid=%s",
                    (request_uuid,),
                )
                request_meta = cur.fetchone()
        finally:
            conn.close()

        # ── 3. Aggregate per-channel output metadata ───────────────────
        # A channel may have multiple delivery artifacts. Aggregate them
        # before updating the one-row-per-channel fields in the requests table.
        channel_details = {}
        for fd in file_details:
            ch = (fd.get("channel") or "").upper().strip()

            # If channel field is blank, derive it from the filename
            if ch not in {"GREEN", "BLUE", "ARCAMAX", "ORANGE", "APPTNESS"}:
                fname = fd.get("filename", "")
                for possible_ch in ("GREEN", "BLUE", "ARCAMAX", "ORANGE", "APPTNESS"):
                    if possible_ch in fname.upper():
                        ch = possible_ch
                        break

            if not ch or ch not in {"GREEN", "BLUE", "ARCAMAX", "ORANGE", "APPTNESS"}:
                continue

            # Never overwrite NOT_SELECTED — that channel was intentionally skipped
            if existing_statuses.get(ch) == "NOT_SELECTED":
                continue

            row_count = fd.get("file_count") or fd.get("row_count") or 0
            filepath = fd.get("final_s3_path") or fd.get("s3_path", "")
            if not filepath and request_meta:
                request_type, db_request_name, created_date = request_meta
                path_date = created_date.strftime("%Y%m%d")
                export = "COMPLETE" if request_type == "Doordash" else "FINAL"
                base = f"{S3_BASE}/{request_type}/{path_date}/{db_request_name}"
                if request_type == "Doordash":
                    base = f"{S3_BASE}/Doordash/{path_date}/{db_request_name}"
                filepath = f"{base}/{ch}_{export}/"

            detail = channel_details.setdefault(ch, {
                "count": 0, "size": 0, "filepath": filepath,
                "filenames": [],
            })
            try:
                detail["count"] += int(row_count)
            except (TypeError, ValueError):
                pass
            try:
                detail["size"] += int(fd.get("file_size_bytes") or 0)
            except (TypeError, ValueError):
                pass
            if filepath:
                detail["filepath"] = filepath
            if fd.get("filename"):
                detail["filenames"].append(str(fd["filename"]))

        channel_updates = {}
        for ch, detail in channel_details.items():
            channel_updates[f"{ch}_STATUS"] = "completed"
            channel_updates[f"{ch}_FILECOUNT"] = str(detail["count"])
            channel_updates[f"{ch}_FILEPATH"] = detail["filepath"]
            channel_updates[f"{ch}_FILESIZE"] = detail["size"] or None
            channel_updates[f"{ch}_FILENAME"] = " | ".join(detail["filenames"])

        if channel_updates:
            update_request_db(request_uuid, **channel_updates)

    except Exception as exc:
        _log.getLogger(__name__).error(
            f"_persist_filedetails_to_db failed for {request_uuid}: {exc}"
        )



# ─── Auth routes ─────────────────────────────────────────────────────


@app.route('/login', methods=['GET', 'POST'])
def login():
    if request.method == 'POST':
        username = request.form.get('username', '').strip()
        password = request.form.get('password', '')
        user = get_user_by_username(username)
        if user and check_password_hash(user['password_hash'], password):
            session['user_id'] = user['id']
            session['username'] = user['username']
            return redirect(url_for('dashboard'))
        flash('Invalid username or password', 'error')
    return render_template('login.html')



@app.route('/logout')
@login_required
def logout():
    session.clear()
    return redirect(url_for('login'))



# ─── Page routes ──────────────────────────────────────────────────


@app.route('/')
@login_required
def dashboard():
    stats = fetch_dashboard_stats(session.get('username'))
    recent = fetch_all_requests(limit=10, username=session.get('username'))
    chart_data = build_chart_data(stats)
    return render_template('dashboard_home.html',
                           stats=stats,
                           recent=recent,
                           chart_data=chart_data,
                           username=session.get('username'),
                           active_page='dashboard')



@app.route('/new-request')
@login_required
def new_request():
    recent = fetch_all_requests(limit=20, username=session.get('username'))
    return render_template('new_request.html',
                           recent=recent,
                           username=session.get('username'),
                           active_page='new_request')



@app.route('/requests')
@login_required
def requests_list():
    all_reqs = fetch_all_requests(limit=500, username=session.get('username'))
    return render_template('requests_list.html',
                           requests=all_reqs,
                           username=session.get('username'),
                           active_page='requests')



@app.route('/home')
@login_required
def home():
    return redirect(url_for('dashboard'))



# ─── API routes ──────────────────────────────────────────────────


@app.route('/api/check-name')
@login_required
def api_check_name():
    name = request.args.get('name', '').strip()
    if not name:
        return jsonify({'available': False, 'error': 'Name is empty'})
    if not re.fullmatch(r'[A-Za-z0-9_]+', name):
        return jsonify({'available': False, 'error': 'Enter a valid request name: letters, numbers and underscores only.'})
    taken = is_request_name_taken(name)
    return jsonify({'available': not taken})


@app.route('/api/check-client-name')
@login_required
def api_check_client_name():
    client_name = request.args.get('client_name', '').strip()
    if not client_name:
        return jsonify({'available': False, 'error': 'Client Name is empty'})
    if not re.fullmatch(r'[A-Za-z0-9_]+', client_name):
        return jsonify({'available': False, 'error': 'Enter a valid client name: letters, numbers and underscores only.'})
    taken = is_client_name_taken_today(client_name)
    return jsonify({'available': not taken})


@app.route('/api/check-merge-source')
@login_required
def api_check_merge_source():
    """Validate a completed request selected as the merge source.

    This is UI feedback only. ``submit_request`` repeats the same validation
    before it creates a request, so a modified browser request cannot bypass it.
    """
    source_name = request.args.get('name', '').strip()
    current_type = request.args.get('request_type', '').strip()

    if not source_name:
        return jsonify({
            'available': False,
            'message': 'Enter the completed previous request name.'
        })
    if current_type not in {'Suppression', 'Mailing', 'Doordash'}:
        return jsonify({
            'available': False,
            'message': 'Select a valid request type first.'
        })

    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT request_type, doordash_orange_email_only FROM requests "
                "WHERE request_name=%s AND overall_status='completed'",
                (source_name,),
            )
            previous = cur.fetchone()
    finally:
        conn.close()

    if not previous:
        return jsonify({
            'available': False,
            'message': 'Previous Request Name must be a completed request.'
        })

    previous_type = previous[0]
    if previous_type != current_type:
        return jsonify({
            'available': False,
            'message': 'Previous merged request type should be {0}.'.format(current_type)
        })

    if current_type == 'Doordash':
        selected = request.args.get('doordash_orange_email_only', '0') == '1'
        if bool(previous[1]) != selected:
            previous_format = 'email-only' if previous[1] else 'ESP-wise'
            return jsonify({'available': False, 'message':
                'Previous DoorDash request uses {0} Orange output. Select the same output format to merge.'.format(previous_format)})

    label = (
        'Eligible completed DoorDash request.'
        if current_type == 'Doordash'
        else 'Eligible completed previous request.'
    )
    return jsonify({'available': True, 'message': label})



@app.route('/api/requests')
@login_required
def api_requests():
    return jsonify({'items': fetch_all_requests(username=session.get('username'))})


def _merge_only_sources(names, request_type, username):
    """Resolve visible, completed sources in the exact user-selected order."""
    if not isinstance(names, list) or not 2 <= len(names) <= 4:
        raise ValueError('Select between two and four previous requests.')
    if any(not isinstance(n, str) or not n.strip() for n in names):
        raise ValueError('Select a previous request for each entry.')
    names = [n.strip() for n in names]
    if len({n.casefold() for n in names}) != len(names):
        raise ValueError('Select a different previous request in each entry.')
    if request_type not in {'Suppression', 'Mailing', 'Doordash'}:
        raise ValueError('Select a valid request type.')
    scope, params = _request_scope(username)
    visibility = (' AND ' + scope[6:]) if scope else ''
    conn = get_db()
    try:
        with conn.cursor() as cur:
            records = []
            for name in names:
                cur.execute('SELECT r.id, r.request_name, r.request_type, r.overall_status, '
                            'r.channel, r.doordash_orange_email_only FROM requests r '
                            'JOIN users u ON u.id=r.created_by WHERE r.request_name=%s' + visibility,
                            tuple([name] + params))
                row = cur.fetchone()
                if not row or row[3] != 'completed':
                    raise ValueError('Previous request "{0}" is not an accessible completed request.'.format(name))
                if row[2] != request_type:
                    raise ValueError('Previous request "{0}" must have type {1}.'.format(name, request_type))
                records.append(row)
            if request_type == 'Doordash' and len({bool(row[5]) for row in records}) != 1:
                raise ValueError('DoorDash source requests must all use the same Orange output format.')
            return records
    finally:
        conn.close()


@app.route('/api/merge-only-sources')
@login_required
def api_merge_only_sources():
    request_type = request.args.get('request_type', '')
    if request_type not in {'Suppression', 'Mailing', 'Doordash'}:
        return jsonify({'items': []})
    scope, params = _request_scope(session.get('username'))
    visibility = (' AND ' + scope[6:]) if scope else ''
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT r.request_name, r.doordash_orange_email_only FROM requests r "
                        "JOIN users u ON u.id=r.created_by WHERE r.request_type=%s "
                        "AND r.overall_status='completed'" + visibility + " ORDER BY r.id DESC LIMIT 500",
                        tuple([request_type] + params))
            return jsonify({'items': [{'name': row[0], 'email_only': bool(row[1])} for row in cur.fetchall()]})
    finally:
        conn.close()


@app.route('/api/submit-merge-only', methods=['POST'])
@login_required
def submit_merge_only():
    data = request.get_json(silent=True) or {}
    name = str(data.get('request_name') or '').strip()
    client = str(data.get('client_name') or '').strip()
    request_type = str(data.get('request_type') or '').strip()
    if not re.fullmatch(r'[A-Za-z0-9_]+', name):
        return jsonify({'ok': False, 'error': 'Enter a valid request name: letters, numbers and underscores only.'}), 400
    if is_request_name_taken(name):
        return jsonify({'ok': False, 'error': 'Request name is already taken.'}), 400
    if not re.fullmatch(r'[A-Za-z0-9_]+', client):
        return jsonify({'ok': False, 'error': 'Enter a valid client name: letters, numbers and underscores only.'}), 400
    if is_client_name_taken_today(client):
        return jsonify({'ok': False, 'error': 'Client name was already used today.'}), 400
    try:
        sources = _merge_only_sources(data.get('sources'), request_type, session.get('username'))
    except ValueError as exc:
        return jsonify({'ok': False, 'error': str(exc)}), 400
    allowed_channels = ('GREEN', 'BLUE', 'ARCAMAX', 'ORANGE', 'APPTNESS') if request_type == 'Doordash' else ('GREEN', 'BLUE', 'ARCAMAX', 'ORANGE')
    selected = set()
    for row in sources:
        channel_names = {ch.strip().upper() for ch in (row[4] or '').split(',')}
        selected.update(allowed_channels if 'ALL' in channel_names else channel_names.intersection(allowed_channels))
    if not selected:
        return jsonify({'ok': False, 'error': 'The source requests have no selected channels.'}), 400
    # DoorDash delivers combined Email/MD5 and Orange artifacts; individual
    # channel extracts are not regenerated by this merge-only workflow.
    channels = ('ORANGE' if 'ORANGE' in selected else '') if request_type == 'Doordash' else ','.join(ch for ch in allowed_channels if ch in selected)
    output_dir = str(BASE_DIR / 'output' / name)
    request_uuid = uuid.uuid4().hex
    source_data = json.dumps({'merge_source_ids': [row[0] for row in sources],
                              'merge_source_names': [row[1] for row in sources]})
    record = {'request_uuid': request_uuid, 'request_name': name, 'request_type': request_type,
              'client_name': client, 'created_by': session['user_id'], 'criteria_type': 'merge_only',
              'comp_type': 'include', 'channel': channels, 'criteria_value': 'Previous requests',
              'criteria_json': source_data, 'doordash_orange_email_only': bool(sources[0][5]),
              'output_dir': output_dir, 'overall_status': 'inprogress'}
    try:
        db_id = insert_request(record)
    except Exception:
        app.logger.exception('Failed to save merge-only request')
        return jsonify({'ok': False, 'error': 'Unable to save the request. Check that its name is unique.'}), 400
    cmd = [PYTHON_BIN, str(BASE_DIR / 'merge_only_runner.py'), str(db_id)]
    try:
        launch_job(request_uuid, name, cmd, output_dir)
    except Exception as exc:
        app.logger.exception('Failed to launch merge-only job')
        update_request_db(request_uuid, overall_status='failed', finished_at=_DB_NOW,
                          return_code=-1, stderr_text='Unable to start job: ' + str(exc))
        return jsonify({'ok': False, 'error': 'Request was saved but the job could not be started.'}), 500
    return jsonify({'ok': True, 'request_uuid': request_uuid, 'request_name': name})



@app.route('/api/analytics')
@login_required
def api_analytics():
    stats = fetch_dashboard_stats()
    recent = fetch_all_requests(limit=10)
    stats['recent_requests'] = recent
    return jsonify(stats)



@app.route('/api/filedetails/<request_uuid>')
@login_required
def api_filedetails(request_uuid):
    """Return file details for a given request UUID from the DB table."""
    if session.get("username", "").lower() not in _PRIVILEGED_USERS:
        conn = get_db()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT 1 FROM requests r JOIN users u ON u.id=r.created_by WHERE r.request_uuid=%s AND u.username=%s",
                    (request_uuid, session.get("username")),
                )
                if not cur.fetchone():
                    return jsonify({'items': []}), 403
        finally:
            conn.close()
    return jsonify({'items': fetch_filedetails(request_uuid)})



@app.route('/api/submit', methods=['POST'])
@login_required
def submit_request():
    form = request.form
    zip_file_upload = request.files.get('zip_file')

    request_name   = form.get('request_name', '').strip()
    request_type   = form.get('request_type', '').strip()
    client_name    = form.get('client_name', '').strip()
    doordash_orange_email_only = request_type == 'Doordash' and form.get('doordash_orange_email_only') in {'1', 'true', 'on'}
    criteria_type  = form.get('criteria_type', '').strip().lower()
    comp_type      = form.get('comp_type', '').strip().lower()
    criteria_value = form.get('criteria_value', '').strip()
    criteria_items = []
    criteria_json_raw = form.get('criteria_json', '').strip()
    merge_enabled = form.get('merge_enabled') in {'1', 'true', 'on'}
    merge_source_name = form.get('merge_source_request_name', '').strip()
    responder_match = form.get('responder_match') in {'1', 'true', 'on'}
    responder_days_raw = form.get('responder_days', '').strip()
    responder_days = None
    zip_radius_enabled = form.get('zip_radius_enabled') in {'1', 'true', 'on'}
    zip_radius_raw = form.get('zip_radius', '').strip()
    zip_radius = None

    if responder_match:
        if not responder_days_raw.isdigit() or not 1 <= int(responder_days_raw) <= 120:
            return jsonify({'ok': False, 'error': 'Responder Match requires a whole number of days between 1 and 120.'}), 400
        responder_days = int(responder_days_raw)

    if criteria_json_raw:
        try:
            criteria_items = json.loads(criteria_json_raw)
        except (TypeError, ValueError):
            return jsonify({'ok': False, 'error': 'Criteria definition is invalid.'}), 400
        if not isinstance(criteria_items, list) or not criteria_items:
            return jsonify({'ok': False, 'error': 'Add at least one criterion.'}), 400

    # ── Read channel(s) ─────────────────────────────────────────────
    # The JS sends each selected channel as a separate field:
    #   channel=GREEN&channel=BLUE&channel=ARCAMAX
    # form.getlist('channel') collects them all into a list.
    # Fallback: accept a legacy comma-string via 'channels' field.
    channel_list = form.getlist('channel')   # e.g. ['GREEN', 'BLUE', 'ARCAMAX']
    if not channel_list:
        # Backward-compat: single comma-joined string from older clients
        channels_fallback = form.get('channels', '').strip().upper()
        channel_list = [ch.strip() for ch in channels_fallback.split(',') if ch.strip()]
    else:
        channel_list = [ch.strip().upper() for ch in channel_list if ch.strip()]

    if not request_name:
        return jsonify({'ok': False, 'error': 'Request Name is required.'}), 400
    if not re.fullmatch(r'[A-Za-z0-9_]+', request_name):
        return jsonify({'ok': False, 'error': 'Enter a valid request name: letters, numbers and underscores only.'}), 400
    if is_request_name_taken(request_name):
        return jsonify({'ok': False, 'error': f'Request name "{request_name}" is already taken.'}), 400
    if request_type not in {'Suppression', 'Mailing', 'Doordash'}:
        return jsonify({'ok': False, 'error': 'Invalid request type.'}), 400
    if request_type == 'Doordash':
        criteria_type = 'zips'
        comp_type     = 'include'
        channel_list  = ['ALL']
        # DoorDash owns its ZIP-only input.  Ignore any stale browser JSON
        # so it cannot be routed into the non-DoorDash criteria processor.
        criteria_items = []
    if criteria_items:
        allowed_criteria = {'age', 'state', 'zips', 'gender'}
        if any(not isinstance(item, dict) for item in criteria_items):
            return jsonify({'ok': False, 'error': 'Criteria definition is invalid.'}), 400
        criteria_types = [item.get('type') for item in criteria_items]
        if len(criteria_items) > 4 or len(set(criteria_types)) != len(criteria_types):
            return jsonify({
                'ok': False,
                'error': 'Use each criterion only once: Age, State, ZIP, and Gender (maximum four).'
            }), 400
        invalid_criteria = [item for item in criteria_items if item.get('type') not in allowed_criteria]
        if invalid_criteria:
            return jsonify({'ok': False, 'error': 'Criteria can use only Age, State, ZIP, or Gender.'}), 400
        if len(criteria_items) == 1:
            criteria_type = criteria_items[0].get('type', '')
            comp_type = criteria_items[0].get('comparison', '')
        else:
            criteria_type = 'multi'
            comp_type = 'include'
    if criteria_type not in {'age', 'state', 'zips', 'gender', 'multi'}:
        return jsonify({'ok': False, 'error': 'Criteria type must be age, state, ZIP, or gender.'}), 400

    if zip_radius_enabled:
        zip_selected = request_type == 'Doordash' or criteria_type == 'zips' or any(
            item.get('type') == 'zips' for item in criteria_items
        )
        if not zip_selected:
            return jsonify({'ok': False, 'error': 'ZIP Radius requires a ZIP criterion or a DoorDash request.'}), 400
        if not zip_radius_raw.isdigit() or not 1 <= int(zip_radius_raw) <= 100:
            return jsonify({'ok': False, 'error': 'ZIP Radius must be a whole number of miles between 1 and 100.'}), 400
        zip_radius = int(zip_radius_raw)

    if not client_name:
        return jsonify({'ok': False, 'error': 'Client Name is required.'}), 400
    if not re.fullmatch(r'[A-Za-z0-9_]+', client_name):
        return jsonify({'ok': False, 'error': 'Enter a valid client name: letters, numbers and underscores only.'}), 400
    if is_client_name_taken_today(client_name):
        return jsonify({
            'ok': False,
            'error': f'Client name "{client_name}" was already used today. Please use a different client name.'
        }), 400

    if criteria_type == 'age' and comp_type not in {'greater', 'less', 'between'}:
        return jsonify({'ok': False, 'error': 'Age criteria requires comp type greater or less.'}), 400
    if criteria_type in {'state', 'zips'} and comp_type not in {'include', 'exclude'}:
        return jsonify({'ok': False, 'error': 'State and ZIP criteria require Include or Exclude.'}), 400
    if criteria_type == 'gender' and comp_type != 'include':
        return jsonify({'ok': False, 'error': 'Gender requires Include and exactly one of Male or Female.'}), 400

    # Validate each channel
    valid_channels = {'ALL', 'GREEN', 'BLUE', 'ORANGE', 'ARCAMAX', 'APPTNESS'}
    submitted_channels = list(dict.fromkeys(channel_list))   # deduplicate, preserve order
    if not submitted_channels:
        return jsonify({'ok': False, 'error': 'At least one channel must be selected.'}), 400
    invalid = [ch for ch in submitted_channels if ch not in valid_channels]
    if invalid:
        return jsonify({'ok': False, 'error': f'Invalid channel(s): {", ".join(invalid)}. Choose from {sorted(valid_channels)}.'}), 400

    if criteria_items:
        zip_items = [item for item in criteria_items if item.get('type') == 'zips']
        for item in criteria_items:
            item_type = item.get('type')
            comparison = item.get('comparison', '')
            if item_type == 'age':
                if comparison == 'between':
                    if not str(item.get('from', '')).isdigit() or not str(item.get('to', '')).isdigit():
                        return jsonify({'ok': False, 'error': 'Age Between requires From Age and To Age.'}), 400
                elif comparison in {'greater', 'less'}:
                    if not str(item.get('value', '')).isdigit():
                        return jsonify({'ok': False, 'error': 'Age value must be a number.'}), 400
                else:
                    return jsonify({'ok': False, 'error': 'Age must be Greater Than, Lesser Than, or Between.'}), 400
            elif item_type == 'state':
                if item.get('comparison') not in {'include', 'exclude'} or not item.get('values'):
                    return jsonify({'ok': False, 'error': 'State requires Include/Exclude and at least one value.'}), 400
            elif item_type == 'gender':
                gender_values = item.get('values')
                if (comparison != 'include' or not isinstance(gender_values, list)
                        or len(gender_values) != 1
                        or not isinstance(gender_values[0], str)
                        or gender_values[0].strip().upper() not in {'MALE', 'FEMALE'}):
                    return jsonify({'ok': False, 'error': 'Select exactly one Gender: Male or Female.'}), 400
                item['values'] = [gender_values[0].strip().upper()]
            elif item_type == 'zips' and item.get('comparison') not in {'include', 'exclude'}:
                return jsonify({'ok': False, 'error': 'ZIP requires Include or Exclude.'}), 400
        if len(criteria_items) == 1:
            item = criteria_items[0]
            criteria_type = item['type']
            comp_type = item['comparison']
            if criteria_type == 'age':
                criteria_value = (
                    '{0},{1}'.format(item['from'], item['to'])
                    if comp_type == 'between' else str(item['value'])
                )
            elif criteria_type in {'state', 'gender'}:
                criteria_value = ','.join(item['values'])
            else:
                criteria_value = None
        else:
            criteria_value = 'Multiple criteria (OR)'
    elif criteria_type == 'age':
        if not criteria_value.isdigit():
            return jsonify({'ok': False, 'error': 'Valid age number is required.'}), 400
    elif criteria_type == 'state':
        values = [s.strip() for s in criteria_value.split(',') if s.strip()]
        if not values:
            return jsonify({'ok': False, 'error': 'At least one state value is required.'}), 400
        criteria_value = ','.join(s.upper() for s in values)
    elif criteria_type == 'gender':
        if criteria_value.strip().upper() not in {'MALE', 'FEMALE'}:
            return jsonify({'ok': False, 'error': 'Select exactly one Gender: Male or Female.'}), 400
        criteria_value = criteria_value.strip().upper()
    else:
        criteria_value = None

    merge_source_request_id = None
    if merge_enabled:
        if not merge_source_name:
            return jsonify({'ok': False, 'error': 'Previous Request Name is required when Merge Previous Output is selected.'}), 400
        conn = get_db()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT id, request_type, doordash_orange_email_only FROM requests WHERE request_name=%s AND overall_status='completed'",
                    (merge_source_name,),
                )
                previous = cur.fetchone()
                if not previous:
                    return jsonify({'ok': False, 'error': 'Previous Request Name must be a completed request.'}), 400
                if previous[1] != request_type:
                    return jsonify({'ok': False, 'error': 'Previous merged request type should be {0}.'.format(request_type)}), 400
                if request_type == 'Doordash' and bool(previous[2]) != doordash_orange_email_only:
                    previous_format = 'email-only' if previous[2] else 'ESP-wise'
                    return jsonify({'ok': False, 'error': 'Previous DoorDash request uses {0} Orange output. Select the same output format to merge.'.format(previous_format)}), 400
                merge_source_request_id = previous[0]
        finally:
            conn.close()

    saved_zip = None
    if criteria_type == 'zips' or (criteria_items and any(item.get('type') == 'zips' for item in criteria_items)):
        if not zip_file_upload or not zip_file_upload.filename:
            return jsonify({'ok': False, 'error': 'A ZIP codes file is required for zips/Doordash requests.'}), 400
        suffix = Path(zip_file_upload.filename).suffix or '.csv'
        saved_zip = UPLOAD_DIR / f"{uuid.uuid4().hex}{suffix}"
        zip_file_upload.save(saved_zip)
        for item in criteria_items:
            if item.get('type') == 'zips':
                item['file_path'] = str(saved_zip)

    safe_name  = "".join(c if c.isalnum() or c in '-_' else '_' for c in request_name)
    output_dir = str(BASE_DIR / "output" / safe_name)

    # Build the final comma-separated channel string stored in DB
    channel_str = ",".join(submitted_channels)   # e.g. "GREEN,BLUE,ARCAMAX"

    payload = {
        "request_type":   request_type,
        "criteria_type":  criteria_type,
        "comp_type":      comp_type,
        "channel":        channel_str,
        "criteria_value": criteria_value,
        "criteria_json":  json.dumps(criteria_items) if criteria_items else None,
        "output_dir":     output_dir,
    }

    request_uuid = uuid.uuid4().hex

    db_id = insert_request({
        "request_uuid":   request_uuid,
        "request_name":   request_name,
        "request_type":   request_type,
        "client_name":    client_name,
        "created_by":     session['user_id'],
        "criteria_type":  criteria_type,
        "comp_type":      comp_type,
        "channel":        channel_str,
        "criteria_value": criteria_value,
        "zip_file_path":  str(saved_zip) if saved_zip else None,
        "criteria_json":  json.dumps(criteria_items) if criteria_items else None,
        "merge_source_request_id": merge_source_request_id,
        "responder_match": responder_match,
        "responder_days": responder_days,
        "zip_radius": zip_radius,
        "doordash_orange_email_only": doordash_orange_email_only,
        "output_dir":     output_dir,
        "overall_status": "inprogress",
        "command_text":   None,
        "log_file":       None,
        "stdout_text":    "",
        "stderr_text":    "",
        "return_code":    None,
        "started_at":     None,
        "finished_at":    None,
    })

    if criteria_items:
        conn = get_db()
        try:
            with conn.cursor() as cur:
                for item in criteria_items:
                    value = item.get('values') or item.get('value') or {
                        'from': item.get('from'), 'to': item.get('to')
                    }
                    cur.execute(
                        "INSERT INTO request_criteria (request_id, criteria_type, comparison_type, criteria_value, zip_file_path) VALUES (%s,%s,%s,%s,%s)",
                        (db_id, item.get('type'), item.get('comparison'), json.dumps(value), item.get('file_path')),
                    )
            conn.commit()
        finally:
            conn.close()

    cmd = build_command(payload, db_id, saved_zip)
    update_request_db(request_uuid, command_text=" ".join(shlex.quote(c) for c in cmd))

    try:
        launch_job(request_uuid, request_name, cmd, output_dir)
    except Exception as exc:
        app.logger.exception("Failed to launch job for request %s", request_uuid)
        update_request_db(request_uuid, overall_status="failed", finished_at=_DB_NOW,
                          return_code=-1, stderr_text="Unable to start job: " + str(exc))
        return jsonify({'ok': False, 'error': 'Request was saved but the job could not be started.'}), 500
    return jsonify({'ok': True, 'request_uuid': request_uuid, 'request_name': request_name})



@app.route('/health')
def health():
    return jsonify({'ok': True, 'time': now_str()})



if __name__ == '__main__':
    init_db()
    app.run(host='0.0.0.0', port=5000, debug=False, use_reloader=False)


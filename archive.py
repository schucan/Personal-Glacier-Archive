#!/usr/bin/env python3
"""
Personal S3 Glacier Deep Archive  --  version 2.0 (directory archives)

A deliberately simple, append-only personal archive system.

Since version 2.0 the unit of archival is a DIRECTORY: all files stored
directly in one directory are packed into one ZIP, and that ZIP is uploaded
as ONE S3 object (Deep Archive by default). Large directories are split into
several ZIP "parts" on file boundaries. Objects uploaded by version 1.x (one
S3 object per file) remain fully supported and restorable.

Dependencies:
    boto3          (Python 3.9+)

Files created automatically next to this script:

    archive-config.json       configuration
    archive.sqlite3           local catalogue (schema 3)
    archive.log               log file
    archive.lock              process lock (prevents concurrent runs)
    manifests/                local copies of every batch manifest
    archive-cache/            temporary ZIP builds and downloaded ZIPs
                              (safe to empty with 'cache-clean')

The program never deletes or modifies source files, and never deletes
anything in S3.

Typical workflow:

    python archive.py init
    python archive.py doctor
    python archive.py scan
    python archive.py upload
    python archive.py verify

Later:

    python archive.py scan
    python archive.py upload

Catalogue references:

    A12      archive part (one ZIP object)          e.g. info A12
    F345     a file stored inside a ZIP             e.g. download F345
    L67, 67  legacy (v1.x) per-file object          e.g. restore 67

Catalogue:

    python archive.py list                 current archive units
    python archive.py list --all           including historical versions
    python archive.py list --files         files inside archives
    python archive.py list --legacy        legacy per-file entries
    python archive.py search "holiday"
    python archive.py info A123
    python archive.py info F4567
    python archive.py history "Documents/Work/ProjectA"

Restore a directory (resumable: simply run the same command again):

    python archive.py restore-dir "Documents/Work/ProjectA" --output ./restored
    python archive.py restore-status-dir "Documents/Work/ProjectA"
    python archive.py restore-all --output ./restored
    python archive.py restore-dir "Photos" --snapshot 3f2a9c1b    (old version)

    The first run submits Glacier restore requests; later runs download,
    verify and extract whatever is ready. Files already restored and
    verified are skipped.

Restore one archive part or one file:

    python archive.py restore F345
    python archive.py restore-status F345
    python archive.py download F345 --output D:\\Restored

    --output is always a DIRECTORY. Files are written to
    <output>/<original relative path>. Default: ./restored

Test restore:

    python archive.py test-restore A12

Simulation:

    python archive.py scan --dry-run
    python archive.py upload --dry-run
    python archive.py restore-dir Photos --dry-run

Diagnostics / verification:

    python archive.py doctor
    python archive.py verify               S3 metadata + checksum (no download)
    python archive.py verify --full        restore (if needed), download,
                                           SHA-256 the ZIP and every file
    python archive.py verify --limit 10

Recovery:

    python archive.py rebuild-catalogue --from-s3
    python archive.py rebuild-catalogue            (from local manifests/)
    python archive.py retry-manifests
    python archive.py verify

Rebuilt entries are marked 'recovered' until 'verify' confirms them in S3.
Both v1/v2 (per-file) and v3 (directory ZIP) manifests are understood.

Cache:

    python archive.py cache-clean          delete downloaded/temporary ZIPs

IAM console JSON:

{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "BucketAccess",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:CreateBucket",
        "s3:GetBucketLocation",
        "s3:GetBucketVersioning",
        "s3:GetEncryptionConfiguration",
        "s3:GetBucketPublicAccessBlock",
        "s3:PutBucketPublicAccessBlock",
        "s3:PutEncryptionConfiguration"
      ],
      "Resource": "arn:aws:s3:::my-private-glacier"
    },
    {
      "Sid": "ArchiveObjectAccess",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:AbortMultipartUpload",
        "s3:RestoreObject"
      ],
      "Resource": "arn:aws:s3:::my-private-glacier/*"
    }
  ]
}

"""

from __future__ import annotations

import argparse
import base64
import collections
import dataclasses
import datetime as dt
import email.utils
import hashlib
import json
import logging
import os
import pathlib
import re
import shutil
import sqlite3
import stat
import struct
import sys
import time
import uuid
import zipfile
import zlib
from typing import Optional

try:
    import boto3
    from botocore.config import Config as BotoConfig
    from botocore.exceptions import BotoCoreError, ClientError
except ImportError:
    print()
    print("ERROR: boto3 is not installed.")
    print()
    print("Install it with:")
    print()
    print("    python -m pip install boto3")
    print()
    sys.exit(1)


# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------

SCRIPT_DIR = pathlib.Path(__file__).resolve().parent

CONFIG_FILE = SCRIPT_DIR / "archive-config.json"
DATABASE_FILE = SCRIPT_DIR / "archive.sqlite3"
LOG_FILE = SCRIPT_DIR / "archive.log"
LOCK_FILE = SCRIPT_DIR / "archive.lock"
MANIFEST_DIR = SCRIPT_DIR / "manifests"   # local copies of every batch manifest


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

PROGRAM_VERSION = "2.0"

# 1: initial, 2: files.s3_checksum, 3: directory archives.
SCHEMA_VERSION = 3

MIB = 1024 * 1024

DEFAULT_CHUNK_SIZE = 16 * MIB

HASH_ALGORITHM = "sha256"

S3_STORAGE_CLASS = "DEEP_ARCHIVE"

# Manifests are your recovery catalogue. They must be readable instantly,
# without a Glacier restore or the 180-day Deep Archive minimum.
MANIFEST_STORAGE_CLASS = "STANDARD"

MANIFEST_PREFIX = "_archive-manifests/"
OBJECT_PREFIX = "objects/"       # legacy v1.x per-file objects
ARCHIVE_PREFIX = "archives/"     # v2.x directory ZIP objects

# Version 2: per-file entries with 's3_checksum' (legacy, still readable).
# Version 3: directory ZIP archive units with per-file contents.
MANIFEST_VERSION = 3
LEGACY_MANIFEST_VERSIONS = (1, 2)

OBJECT_TYPE_LEGACY = "legacy-file"
OBJECT_TYPE_ZIP = "directory-zip"
ZIP_LAYOUT = "archive.py/directory-zip/1"

ARCHIVED_STATUSES = ("uploaded", "recovered")

VALID_STORAGE_CLASSES = {
    "STANDARD",
    "STANDARD_IA",
    "ONEZONE_IA",
    "INTELLIGENT_TIERING",
    "GLACIER",
    "GLACIER_IR",
    "DEEP_ARCHIVE",
    "REDUCED_REDUNDANCY",
}

ARCHIVAL_STORAGE_CLASSES = {
    "GLACIER",
    "DEEP_ARCHIVE",
}

# Already-compressed formats: stored without compression in 'auto' mode.
COMPRESSED_EXTENSIONS = {
    ".jpg", ".jpeg", ".png", ".gif", ".webp", ".heic", ".heif", ".avif",
    ".jxl", ".mp4", ".m4v", ".mov", ".mkv", ".avi", ".webm", ".mts", ".m2ts",
    ".mp3", ".m4a", ".aac", ".ogg", ".opus", ".flac", ".zip", ".7z", ".rar",
    ".gz", ".tgz", ".bz2", ".xz", ".zst", ".lz4", ".pdf", ".docx", ".xlsx",
    ".pptx", ".odt", ".ods", ".odp", ".epub", ".jar", ".apk", ".dng", ".cr2",
    ".cr3", ".nef", ".arw", ".raf", ".orf", ".rw2",
}

SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
S3_CHECKSUM_RE = re.compile(r"^[A-Za-z0-9+/]{43}=(-[1-9][0-9]{0,4})?$")
SAFE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
DRIVE_RE = re.compile(r"^[A-Za-z]:")
REF_RE = re.compile(r"^([AaFfLl]?)([0-9]+)$")

MANIFEST_UPLOAD_ATTEMPTS = 5

MIN_PART_SIZE = 5 * MIB
MAX_PART_SIZE = 5 * 1024 * MIB
MAX_PARTS = 10000

MAX_RESTORE_DAYS = 365

READ_ONLY_COMMANDS = {
    "list",
    "search",
    "info",
    "history",
    "doctor",
    "manifests",
    "restore-status",
    "restore-status-dir",
}

BINDING_COMMANDS = {
    "scan",
    "upload",
    "verify",
    "retry-manifests",
    "rebuild-catalogue",
    "restore",
    "restore-status",
    "download",
    "test-restore",
    "download-manifests",
    "restore-dir",
    "restore-status-dir",
    "restore-all",
}


class SourceChangedError(RuntimeError):
    """A source file no longer matches what the scan recorded."""


class IntegrityError(RuntimeError):
    """A checksum / size check failed."""


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logger = logging.getLogger("archive")


def setup_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logger.setLevel(level)

    file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    )
    file_handler.setLevel(logging.DEBUG if verbose else logging.INFO)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(logging.Formatter("%(levelname)s: %(message)s"))
    # The console stays readable: per-file INFO events go to the log file.
    console_handler.setLevel(logging.DEBUG if verbose else logging.WARNING)

    logger.handlers.clear()
    logger.addHandler(file_handler)
    logger.addHandler(console_handler)


# ---------------------------------------------------------------------------
# Utility functions
# ---------------------------------------------------------------------------

def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def human_size(value: int) -> str:
    value = float(value or 0)
    units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"]
    for unit in units:
        if value < 1024 or unit == units[-1]:
            return f"{value:.2f} {unit}"
        value /= 1024
    return f"{value:.2f} PiB"


def ask(question: str, default: Optional[str] = None) -> str:
    prompt = f"{question} [{default}]: " if default is not None else f"{question}: "
    answer = input(prompt).strip()
    if not answer and default is not None:
        return default
    return answer


def ask_yes_no(question: str, default: bool = False) -> bool:
    suffix = "Y/n" if default else "y/N"
    while True:
        answer = input(f"{question} [{suffix}]: ").strip().lower()
        if not answer:
            return default
        if answer in ("y", "yes", "j", "ja"):
            return True
        if answer in ("n", "no", "nein"):
            return False
        print("Please answer yes or no.")


def iso_from_timestamp(value: float) -> str:
    try:
        return dt.datetime.fromtimestamp(value, tz=dt.timezone.utc).replace(
            microsecond=0
        ).isoformat()
    except (OverflowError, OSError, ValueError):
        return ""


def _iso_to_timestamp(value: str) -> float:
    try:
        return dt.datetime.fromisoformat(value).timestamp()
    except (TypeError, ValueError):
        return 0.0


def safe_relative_path(path: pathlib.Path, root: pathlib.Path) -> str:
    """Portable relative path using '/' on every platform."""
    return path.relative_to(root).as_posix()


def row_value(row, key: str, default=None):
    try:
        return row[key]
    except (KeyError, IndexError):
        return default


def sha256_file(path: pathlib.Path, chunk_size: int = DEFAULT_CHUNK_SIZE) -> tuple[str, int]:
    """Calculate SHA-256 and size in one streaming pass."""
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def sha256_b64(sha256_hex: str) -> str:
    """Hex SHA-256 -> base64 form used by S3 ChecksumSHA256."""
    return base64.b64encode(bytes.fromhex(sha256_hex)).decode("ascii")


def composite_checksum_from_digests(digests: list[bytes]) -> str:
    """S3 composite checksum: base64(sha256(concat(part digests))) + '-N'."""
    combined = hashlib.sha256(b"".join(digests)).digest()
    return base64.b64encode(combined).decode("ascii") + f"-{len(digests)}"


def compute_composite_checksum(path: pathlib.Path, part_size: int) -> tuple[str, str, int]:
    digests: list[bytes] = []
    whole = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(part_size)
            if not chunk:
                break
            digests.append(hashlib.sha256(chunk).digest())
            whole.update(chunk)
            size += len(chunk)
    return composite_checksum_from_digests(digests), whole.hexdigest(), size


def compute_part_size(size: int, configured_part_size: int) -> int:
    """Choose a multipart part size that respects S3 limits."""
    part_size = max(configured_part_size, MIN_PART_SIZE)
    while size > part_size * MAX_PARTS:
        part_size *= 2
    if part_size > MAX_PART_SIZE:
        raise RuntimeError(
            f"file is too large for S3 multipart upload ({human_size(size)})"
        )
    return part_size


def validate_restore_days(days: int) -> int:
    if (
        not isinstance(days, int)
        or isinstance(days, bool)
        or days < 1
        or days > MAX_RESTORE_DAYS
    ):
        raise RuntimeError(
            f"Restore days must be an integer between 1 and "
            f"{MAX_RESTORE_DAYS} (tool limit)."
        )
    return days


def validate_restore_tier(tier: str) -> str:
    tier = str(tier).capitalize()
    if tier not in ("Standard", "Bulk"):
        raise RuntimeError("Restore tier must be Standard or Bulk.")
    return tier


def like_pattern(term: str) -> str:
    escaped = term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


# ---------------------------------------------------------------------------
# Process lock
# ---------------------------------------------------------------------------

class ProcessLock:
    """OS-level exclusive lock. Released automatically if the process dies."""

    def __init__(self, path: pathlib.Path) -> None:
        self.path = path
        self.handle = None

    def acquire(self) -> None:
        handle = open(self.path, "a+b")
        try:
            handle.seek(0)
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            handle.close()
            raise RuntimeError(
                "Another archive.py command is already running "
                f"(lock file: {self.path}). Wait for it to finish "
                "and try again."
            )
        self.handle = handle

    def release(self) -> None:
        if self.handle is None:
            return
        try:
            if os.name == "nt":
                import msvcrt
                self.handle.seek(0)
                try:
                    msvcrt.locking(self.handle.fileno(), msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
            else:
                import fcntl
                fcntl.flock(self.handle.fileno(), fcntl.LOCK_UN)
        finally:
            self.handle.close()
            self.handle = None


# ---------------------------------------------------------------------------
# Key / prefix / path helpers
# ---------------------------------------------------------------------------

def normalize_prefix(prefix: Optional[str]) -> str:
    prefix = (prefix or "").strip().strip("/")
    return prefix + "/" if prefix else ""


def object_key_suffix(sha256: str) -> str:
    """Legacy per-file object key suffix."""
    return f"{OBJECT_PREFIX}{sha256[:2]}/{sha256}"


def build_object_key(config: dict, sha256: str) -> str:
    return f"{config.get('s3_prefix', '')}{object_key_suffix(sha256)}"


def archive_key_suffix(sha256: str) -> str:
    """Directory-ZIP object key suffix (content addressed by ZIP SHA-256)."""
    return f"{ARCHIVE_PREFIX}{sha256[:2]}/{sha256}.zip"


def build_archive_key(config: dict, sha256: str) -> str:
    return f"{config.get('s3_prefix', '')}{archive_key_suffix(sha256)}"


def full_manifest_prefix(config: dict) -> str:
    return f"{config.get('s3_prefix', '')}{MANIFEST_PREFIX}"


def build_manifest_key(config: dict, batch_id: str) -> str:
    return f"{full_manifest_prefix(config)}{batch_id}.json"


def is_safe_relative_path(relative_path: str) -> bool:
    """
    Accept only canonical, relative POSIX paths that cannot escape a base
    directory: no absolute paths, no '..' or '.', no backslashes, no NUL,
    no drive letters, no empty components.
    """
    if not isinstance(relative_path, str) or not relative_path:
        return False
    if "\\" in relative_path or "\x00" in relative_path:
        return False
    if DRIVE_RE.match(relative_path):
        return False
    pure = pathlib.PurePosixPath(relative_path)
    if pure.is_absolute() or not pure.parts:
        return False
    if pure.as_posix() != relative_path:
        return False
    for part in pure.parts:
        if part in ("..", "."):
            return False
    return True


def is_safe_relative_directory(value: str) -> bool:
    return value == "" or is_safe_relative_path(value)


def parent_directory(relative_path: str) -> str:
    parent = pathlib.PurePosixPath(relative_path).parent.as_posix()
    return "" if parent == "." else parent


def path_in_tree(path: str, directory: str) -> bool:
    return directory == "" or path == directory or path.startswith(directory + "/")


def normalize_directory_argument(value: Optional[str]) -> str:
    text = (value or "").strip().replace("\\", "/").strip("/")
    while text.startswith("./"):
        text = text[2:]
    if text in ("", "."):
        return ""
    text = re.sub(r"/+", "/", text)
    if not is_safe_relative_path(text):
        raise RuntimeError(f"Invalid directory: {value!r}")
    return text


def normalized_source(config: dict) -> str:
    return str(pathlib.Path(config["source_directory"]).expanduser().resolve())


def require_source_root(config: dict) -> pathlib.Path:
    root = pathlib.Path(config["source_directory"]).expanduser().resolve()
    if not root.exists():
        raise RuntimeError(f"Source directory does not exist: {root}")
    if not root.is_dir():
        raise RuntimeError(f"Source is not a directory: {root}")
    return root


def cache_directory(config: dict) -> pathlib.Path:
    path = pathlib.Path(config.get("archive_cache_directory") or "archive-cache").expanduser()
    if not path.is_absolute():
        path = SCRIPT_DIR / path
    return path.resolve()


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

def default_config() -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "program_version": PROGRAM_VERSION,
        "aws_region": "",
        "bucket": "",
        "source_directory": "",
        "storage_class": S3_STORAGE_CLASS,
        "upload_part_size_mb": 16,
        "s3_prefix": "",
        "exclude_directories": [".git", ".thumbnails", "Thumbs.db", "$RECYCLE.BIN"],
        "exclude_extensions": [],
        "restore": {"default_days": 7, "default_tier": "Standard"},
        # --- added in 2.0 ---
        "archive_format": "zip",
        "archive_target_size_mb": 250,
        "archive_max_size_mb": 1000,
        "archive_compression": "auto",
        "archive_cache_directory": "archive-cache",
        "verify_files_after_extraction": True,
        "preserve_empty_directories": True,
        "trust_mtime_cache": True,
        "consolidate_legacy": False,
    }


def validate_config(config: object) -> dict:
    if not isinstance(config, dict):
        raise RuntimeError("Configuration must contain a JSON object.")
    for key in ("aws_region", "bucket", "source_directory"):
        value = config.get(key)
        if not isinstance(value, str) or not value.strip():
            raise RuntimeError(f"Configuration key '{key}' must be a non-empty string.")
    # The source directory is only required to exist for scan/upload, so
    # that restore and disaster recovery work on a machine without it.
    return config


def _config_positive_int(config: dict, key: str, default: int) -> int:
    value = config.get(key, default)
    if isinstance(value, bool):
        raise RuntimeError(f"Configuration key '{key}' must be a positive integer.")
    try:
        value = int(value)
    except (TypeError, ValueError):
        raise RuntimeError(f"Configuration key '{key}' must be a positive integer.")
    if value < 1:
        raise RuntimeError(f"Configuration key '{key}' must be a positive integer.")
    return value


def normalize_config(config: dict) -> dict:
    """Fill in optional keys and validate values. Keeps older files working."""
    defaults = default_config()
    for key, value in defaults.items():
        config.setdefault(key, value)

    storage_class = str(config.get("storage_class") or S3_STORAGE_CLASS).strip().upper()
    if storage_class not in VALID_STORAGE_CLASSES:
        raise RuntimeError(
            f"Configuration key 'storage_class' is invalid: "
            f"{config.get('storage_class')!r}. "
            f"Valid values: {', '.join(sorted(VALID_STORAGE_CLASSES))}."
        )
    config["storage_class"] = storage_class
    config["s3_prefix"] = normalize_prefix(config.get("s3_prefix", ""))

    try:
        part_size = int(config.get("upload_part_size_mb", 16))
        if part_size < 5:
            raise ValueError
    except (TypeError, ValueError):
        part_size = 16
    config["upload_part_size_mb"] = part_size

    if not isinstance(config.get("exclude_directories"), list):
        config["exclude_directories"] = defaults["exclude_directories"]
    if not isinstance(config.get("exclude_extensions"), list):
        config["exclude_extensions"] = defaults["exclude_extensions"]

    restore = config.get("restore")
    if not isinstance(restore, dict):
        restore = {}
    try:
        restore_days = int(restore.get("default_days", 7))
    except (TypeError, ValueError):
        raise RuntimeError("Configuration key 'restore.default_days' must be an integer.")
    restore["default_days"] = validate_restore_days(restore_days)
    restore["default_tier"] = validate_restore_tier(restore.get("default_tier", "Standard"))
    config["restore"] = restore

    if str(config.get("archive_format", "zip")).lower() != "zip":
        raise RuntimeError("Configuration key 'archive_format' must be 'zip'.")
    config["archive_format"] = "zip"

    target = _config_positive_int(config, "archive_target_size_mb", 250)
    maximum = _config_positive_int(config, "archive_max_size_mb", 1000)
    if maximum < target:
        raise RuntimeError(
            "Configuration key 'archive_max_size_mb' must be >= 'archive_target_size_mb'."
        )
    config["archive_target_size_mb"] = target
    config["archive_max_size_mb"] = maximum

    compression = str(config.get("archive_compression", "auto")).lower()
    if compression not in ("auto", "store", "deflate"):
        raise RuntimeError("Configuration key 'archive_compression' must be auto, store or deflate.")
    config["archive_compression"] = compression

    if not isinstance(config.get("archive_cache_directory"), str) or not config["archive_cache_directory"].strip():
        config["archive_cache_directory"] = defaults["archive_cache_directory"]

    for key in ("verify_files_after_extraction", "preserve_empty_directories",
                "trust_mtime_cache", "consolidate_legacy"):
        if not isinstance(config.get(key), bool):
            raise RuntimeError(f"Configuration key '{key}' must be true or false.")

    cache = cache_directory(config)
    source = pathlib.Path(config["source_directory"]).expanduser().resolve()
    if cache == source or cache.is_relative_to(source) or source.is_relative_to(cache):
        raise RuntimeError(
            f"The archive cache directory ({cache}) must not be inside the "
            f"source directory ({source}) or contain it."
        )
    return config


def load_config() -> dict:
    if not CONFIG_FILE.exists():
        raise RuntimeError("Configuration does not exist. Run 'init' first.")
    try:
        with CONFIG_FILE.open("r", encoding="utf-8") as handle:
            config = json.load(handle)
    except json.JSONDecodeError as exc:
        raise RuntimeError(
            f"Configuration is not valid JSON: {exc.msg} "
            f"(line {exc.lineno}, column {exc.colno})."
        ) from exc
    except OSError as exc:
        raise RuntimeError(f"Could not read configuration: {exc}") from exc
    validate_config(config)
    return normalize_config(config)


def save_config(config: dict) -> None:
    temporary = CONFIG_FILE.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8") as handle:
        json.dump(config, handle, indent=2, ensure_ascii=False)
        handle.write("\n")
    temporary.replace(CONFIG_FILE)


# ---------------------------------------------------------------------------
# SQLite: connection, schema, migration
# ---------------------------------------------------------------------------

def db_connect() -> sqlite3.Connection:
    connection = sqlite3.connect(DATABASE_FILE, timeout=60)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=FULL")
    connection.execute("PRAGMA foreign_keys=ON")
    return connection


SCHEMA_STATEMENTS = [
    """CREATE TABLE IF NOT EXISTS metadata (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL)""",

    # Legacy (v1.x) per-file objects. Kept unchanged.
    """CREATE TABLE IF NOT EXISTS files (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        relative_path TEXT NOT NULL,
        absolute_path TEXT NOT NULL,
        filename TEXT NOT NULL,
        size INTEGER NOT NULL,
        modified_time REAL NOT NULL,
        modified_time_iso TEXT NOT NULL,
        sha256 TEXT NOT NULL,
        s3_key TEXT NOT NULL,
        status TEXT NOT NULL,
        first_seen TEXT NOT NULL,
        last_seen TEXT NOT NULL,
        uploaded_at TEXT,
        s3_version_id TEXT,
        upload_batch TEXT,
        error TEXT,
        s3_checksum TEXT,
        UNIQUE(relative_path, sha256))""",
    "CREATE INDEX IF NOT EXISTS idx_files_sha256 ON files(sha256)",
    "CREATE INDEX IF NOT EXISTS idx_files_path ON files(relative_path)",
    "CREATE INDEX IF NOT EXISTS idx_files_status ON files(status)",

    """CREATE TABLE IF NOT EXISTS batches (
        id TEXT PRIMARY KEY,
        created_at TEXT NOT NULL,
        source_directory TEXT NOT NULL,
        file_count INTEGER NOT NULL,
        total_bytes INTEGER NOT NULL,
        uploaded_count INTEGER NOT NULL,
        failed_count INTEGER NOT NULL,
        manifest_key TEXT,
        completed_at TEXT)""",

    # One row per S3 object holding a directory ZIP (content addressed).
    """CREATE TABLE IF NOT EXISTS archive_objects (
        s3_key TEXT PRIMARY KEY,
        object_type TEXT NOT NULL,
        sha256 TEXT NOT NULL,
        size INTEGER NOT NULL,
        s3_checksum TEXT,
        s3_version_id TEXT,
        storage_class TEXT,
        uploaded_at TEXT,
        upload_batch TEXT,
        status TEXT NOT NULL,
        verified_at TEXT,
        full_verified_at TEXT,
        error TEXT,
        restore_requested_at TEXT,
        restore_tier TEXT,
        restore_days INTEGER)""",
    "CREATE INDEX IF NOT EXISTS idx_objects_sha256 ON archive_objects(sha256)",

    # One row per archive part. All parts of one directory version share a
    # snapshot_id. Several rows may reference the same S3 object.
    """CREATE TABLE IF NOT EXISTS archives (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        archive_uuid TEXT NOT NULL UNIQUE,
        snapshot_id TEXT NOT NULL,
        object_type TEXT NOT NULL,
        relative_directory TEXT NOT NULL,
        part_number INTEGER NOT NULL,
        part_count INTEGER NOT NULL,
        archive_filename TEXT NOT NULL,
        fingerprint TEXT NOT NULL,
        archive_size INTEGER,
        archive_sha256 TEXT,
        s3_key TEXT REFERENCES archive_objects(s3_key),
        s3_checksum TEXT,
        s3_version_id TEXT,
        status TEXT NOT NULL,
        currency TEXT NOT NULL,
        first_seen TEXT NOT NULL,
        last_seen TEXT NOT NULL,
        created_at TEXT NOT NULL,
        uploaded_at TEXT,
        upload_batch TEXT,
        file_count INTEGER NOT NULL,
        original_total_bytes INTEGER NOT NULL,
        error TEXT)""",
    "CREATE INDEX IF NOT EXISTS idx_archives_dir ON archives(relative_directory)",
    "CREATE INDEX IF NOT EXISTS idx_archives_snapshot ON archives(snapshot_id)",
    "CREATE INDEX IF NOT EXISTS idx_archives_sha256 ON archives(archive_sha256)",
    "CREATE INDEX IF NOT EXISTS idx_archives_key ON archives(s3_key)",
    "CREATE INDEX IF NOT EXISTS idx_archives_status ON archives(status, currency)",
    "CREATE INDEX IF NOT EXISTS idx_archives_batch ON archives(upload_batch)",

    """CREATE TABLE IF NOT EXISTS archive_files (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        archive_id INTEGER NOT NULL REFERENCES archives(id),
        relative_path TEXT NOT NULL,
        zip_member_path TEXT NOT NULL,
        filename TEXT NOT NULL,
        size INTEGER NOT NULL,
        modified_time REAL NOT NULL,
        modified_time_ns INTEGER,
        modified_time_iso TEXT NOT NULL,
        sha256 TEXT NOT NULL,
        status TEXT NOT NULL,
        first_seen TEXT NOT NULL,
        last_seen TEXT NOT NULL,
        UNIQUE(archive_id, relative_path))""",
    "CREATE INDEX IF NOT EXISTS idx_afiles_path ON archive_files(relative_path)",
    "CREATE INDEX IF NOT EXISTS idx_afiles_name ON archive_files(filename)",
    "CREATE INDEX IF NOT EXISTS idx_afiles_sha256 ON archive_files(sha256)",
    "CREATE INDEX IF NOT EXISTS idx_afiles_archive ON archive_files(archive_id)",

    """CREATE TABLE IF NOT EXISTS empty_directories (
        relative_path TEXT PRIMARY KEY,
        currency TEXT NOT NULL,
        first_seen TEXT NOT NULL,
        last_seen TEXT NOT NULL)""",
]

BATCH_COLUMNS_V3 = {
    "batch_format": "TEXT NOT NULL DEFAULT 'legacy-files'",
    "archive_count": "INTEGER NOT NULL DEFAULT 0",
    "archive_bytes": "INTEGER NOT NULL DEFAULT 0",
    "skipped_count": "INTEGER NOT NULL DEFAULT 0",
    "manifest_required": "INTEGER NOT NULL DEFAULT 0",
}

REQUIRED_TABLES = {
    "metadata", "files", "batches", "archive_objects",
    "archives", "archive_files", "empty_directories",
}


def _table_names(connection) -> set[str]:
    return {
        row[0] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        )
    }


def _stored_schema_version(connection) -> int:
    tables = _table_names(connection)
    if "metadata" not in tables:
        return 1 if "files" in tables else 0
    row = connection.execute(
        "SELECT value FROM metadata WHERE key = 'schema_version'"
    ).fetchone()
    if row is None:
        return 1 if "files" in tables else 0
    try:
        return int(row[0])
    except (TypeError, ValueError):
        raise RuntimeError(f"Catalogue has an unreadable schema version: {row[0]!r}")


def _schema_complete(connection) -> bool:
    if not REQUIRED_TABLES.issubset(_table_names(connection)):
        return False
    columns = {row[1] for row in connection.execute("PRAGMA table_info(batches)")}
    return set(BATCH_COLUMNS_V3).issubset(columns)


def backup_database_before_migration(from_version: int) -> pathlib.Path:
    stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    destination = DATABASE_FILE.with_name(
        f"{DATABASE_FILE.name}.schema{from_version}-backup-{stamp}"
    )
    source = sqlite3.connect(DATABASE_FILE, timeout=60)
    target = sqlite3.connect(destination)
    try:
        source.backup(target)
    finally:
        target.close()
        source.close()
    logger.info("Catalogue backed up before migration: %s", destination)
    return destination


def _migration_self_check(connection) -> None:
    """Final consistency check executed inside the migration transaction."""
    missing = REQUIRED_TABLES - _table_names(connection)
    if missing:
        raise RuntimeError(f"migration incomplete, missing tables: {sorted(missing)}")


def initialize_database() -> None:
    """
    Create or migrate the catalogue.

    The migration is one IMMEDIATE transaction (SQLite DDL is transactional):
    either everything, including the new schema_version, is committed, or
    nothing is. A file-level backup is taken first. Safe to run repeatedly.
    """
    connection = sqlite3.connect(DATABASE_FILE, timeout=60, isolation_level=None)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA synchronous=FULL")
        connection.execute("PRAGMA foreign_keys=ON")

        stored = _stored_schema_version(connection)
        if stored > SCHEMA_VERSION:
            raise RuntimeError(
                f"The catalogue uses schema version {stored}, but this program "
                f"only understands up to {SCHEMA_VERSION}. Use a newer archive.py."
            )
        if stored == SCHEMA_VERSION and _schema_complete(connection):
            return

        if 0 < stored < SCHEMA_VERSION:
            backup = backup_database_before_migration(stored)
            print(f"NOTE: migrating catalogue schema {stored} -> {SCHEMA_VERSION}; backup: {backup}")

        connection.execute("BEGIN IMMEDIATE")
        try:
            stored = _stored_schema_version(connection)
            if stored == SCHEMA_VERSION and _schema_complete(connection):
                connection.execute("ROLLBACK")
                return

            for statement in SCHEMA_STATEMENTS:
                connection.execute(statement)

            file_columns = {row[1] for row in connection.execute("PRAGMA table_info(files)")}
            if "s3_checksum" not in file_columns:
                connection.execute("ALTER TABLE files ADD COLUMN s3_checksum TEXT")

            batch_columns = {row[1] for row in connection.execute("PRAGMA table_info(batches)")}
            for name, definition in BATCH_COLUMNS_V3.items():
                if name not in batch_columns:
                    connection.execute(f"ALTER TABLE batches ADD COLUMN {name} {definition}")

            if 0 < stored < 3:
                # Legacy rows that were never uploaded will be archived inside
                # directory ZIPs from now on. Rows are kept, not deleted.
                connection.execute(
                    """
                    UPDATE files
                    SET status = 'superseded',
                        error = 'never uploaded by v1.x; archived via directory ZIP from v2.0'
                    WHERE status IN ('pending', 'error') AND uploaded_at IS NULL
                    """
                )
                connection.execute(
                    "INSERT OR REPLACE INTO metadata(key, value) VALUES ('migrated_from_schema', ?)",
                    (str(stored),),
                )
                connection.execute(
                    "INSERT OR REPLACE INTO metadata(key, value) VALUES ('migrated_at', ?)",
                    (utc_now(),),
                )

            connection.execute(
                "INSERT OR REPLACE INTO metadata(key, value) VALUES ('schema_version', ?)",
                (str(SCHEMA_VERSION),),
            )
            _migration_self_check(connection)
            connection.execute("COMMIT")
            if stored:
                logger.info("Catalogue migrated from schema %s to %s", stored, SCHEMA_VERSION)
        except BaseException:
            connection.execute("ROLLBACK")
            raise
    finally:
        connection.close()


def get_metadata(connection, key: str) -> Optional[str]:
    row = connection.execute("SELECT value FROM metadata WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else None


def set_metadata(connection, key: str, value: str) -> None:
    connection.execute("INSERT OR REPLACE INTO metadata(key, value) VALUES (?, ?)", (key, value))


def read_metadata(key: str) -> Optional[str]:
    if not DATABASE_FILE.exists():
        return None
    connection = db_connect()
    try:
        return get_metadata(connection, key)
    finally:
        connection.close()


def catalogue_row_count() -> int:
    if not DATABASE_FILE.exists():
        return 0
    connection = db_connect()
    try:
        return (
            connection.execute("SELECT COUNT(*) FROM files").fetchone()[0]
            + connection.execute("SELECT COUNT(*) FROM archives").fetchone()[0]
        )
    finally:
        connection.close()


def has_legacy_rows(connection) -> bool:
    return connection.execute("SELECT EXISTS(SELECT 1 FROM files)").fetchone()[0] == 1


# ---------------------------------------------------------------------------
# Catalogue binding (bucket / prefix / source)
# ---------------------------------------------------------------------------

def ensure_catalogue_binding(config: dict) -> None:
    connection = db_connect()
    try:
        bound_bucket = get_metadata(connection, "bound_bucket")
        if bound_bucket is None:
            set_metadata(connection, "bound_bucket", config["bucket"])
            set_metadata(connection, "bound_prefix", config["s3_prefix"])
            set_metadata(connection, "bound_source", normalized_source(config))
            connection.commit()
            return
        bound_prefix = get_metadata(connection, "bound_prefix") or ""
    finally:
        connection.close()

    if bound_bucket != config["bucket"] or bound_prefix != config["s3_prefix"]:
        raise RuntimeError(
            "The local catalogue belongs to "
            f"bucket '{bound_bucket}' with prefix "
            f"'{bound_prefix or '(none)'}', but the configuration now "
            f"points at bucket '{config['bucket']}' with prefix "
            f"'{config['s3_prefix'] or '(none)'}'. Either restore the "
            "previous values in archive-config.json, or run 'init' again "
            "and let it move the old catalogue aside."
        )


def bind_catalogue_target(config: dict) -> None:
    connection = db_connect()
    try:
        set_metadata(connection, "bound_bucket", config["bucket"])
        set_metadata(connection, "bound_prefix", config["s3_prefix"])
        if get_metadata(connection, "bound_source") is None:
            set_metadata(connection, "bound_source", normalized_source(config))
        connection.commit()
    finally:
        connection.close()


def source_binding_matches(config: dict) -> bool:
    bound_source = read_metadata("bound_source")
    if bound_source is None:
        return True
    return bound_source == normalized_source(config)


def move_catalogue_aside() -> pathlib.Path:
    stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    backup = SCRIPT_DIR / f"catalogue-backup-{stamp}"
    backup.mkdir()
    if DATABASE_FILE.exists():
        connection = sqlite3.connect(DATABASE_FILE, timeout=60)
        try:
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        finally:
            connection.close()
    for path in (
        DATABASE_FILE,
        DATABASE_FILE.with_name(DATABASE_FILE.name + "-wal"),
        DATABASE_FILE.with_name(DATABASE_FILE.name + "-shm"),
    ):
        if path.exists():
            shutil.move(str(path), str(backup / path.name))
    if MANIFEST_DIR.exists():
        shutil.move(str(MANIFEST_DIR), str(backup / MANIFEST_DIR.name))
    return backup


def previous_catalogue_target(old_config_raw: object) -> Optional[tuple[str, str]]:
    bound_bucket = read_metadata("bound_bucket")
    if bound_bucket is not None:
        return bound_bucket, read_metadata("bound_prefix") or ""
    if (
        isinstance(old_config_raw, dict)
        and isinstance(old_config_raw.get("bucket"), str)
        and old_config_raw["bucket"].strip()
    ):
        return old_config_raw["bucket"], normalize_prefix(old_config_raw.get("s3_prefix", ""))
    return None


def reconcile_existing_catalogue(new_config: dict, old_config_raw: object) -> bool:
    rows = 0
    if DATABASE_FILE.exists():
        initialize_database()
        rows = catalogue_row_count()
    has_manifests = MANIFEST_DIR.exists() and any(MANIFEST_DIR.glob("*.json"))
    if not rows and not has_manifests:
        return True

    previous = previous_catalogue_target(old_config_raw)
    new_target = (new_config["bucket"], new_config["s3_prefix"])

    if previous == new_target:
        previous_source = read_metadata("bound_source")
        if previous_source and previous_source != normalized_source(new_config):
            print()
            print("NOTE: the source directory changed. Run 'scan' before "
                  "'upload'; upload will refuse until you do.")
        return True

    print()
    print("Existing catalogue")
    print("------------------")
    print()
    print(f"The local catalogue has {rows} entr{'y' if rows == 1 else 'ies'}"
          f"{' and local manifests' if has_manifests else ''}.")

    if previous is None:
        print("It is not recorded which bucket/prefix it belongs to.")
        if ask_yes_no(
            f"Does it belong to bucket '{new_target[0]}' with prefix "
            f"'{new_target[1] or '(none)'}'?", False
        ):
            return True
    else:
        print(f"It belongs to bucket '{previous[0]}' with prefix '{previous[1] or '(none)'}'.")
        print("Keeping it with a different bucket/prefix would make the "
              "catalogue point at objects that are not there.")

    print()
    if ask_yes_no("Move the existing catalogue and local manifests to a backup "
                  "folder and start fresh?", True):
        backup = move_catalogue_aside()
        print(f"Moved to: {backup}")
        return True
    return False


def command_init() -> None:
    print()
    print("Personal S3 Glacier Deep Archive")
    print("--------------------------------")
    print()
    print("This wizard creates the local configuration and catalogue.")
    print("AWS credentials are NOT stored in this configuration file.")
    print("boto3 will use the normal AWS credential chain.")
    print()

    old_config_raw = None
    if CONFIG_FILE.exists():
        if not ask_yes_no("Configuration already exists. Replace it?", False):
            print("Nothing changed.")
            return
        try:
            old_config_raw = json.loads(CONFIG_FILE.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            old_config_raw = None

    config = default_config()
    if isinstance(old_config_raw, dict):
        # Keep 2.0 tuning values the user may have set.
        for key in ("archive_target_size_mb", "archive_max_size_mb", "archive_compression",
                    "archive_cache_directory", "verify_files_after_extraction",
                    "preserve_empty_directories", "trust_mtime_cache", "consolidate_legacy",
                    "exclude_directories", "exclude_extensions"):
            if key in old_config_raw:
                config[key] = old_config_raw[key]

    print()
    print("AWS settings")
    print("------------")
    print()
    print("You need an AWS account and credentials with access to S3.")
    print("For maximum security, use a dedicated IAM user/role "
          "with access only to this archive bucket.")
    print()

    region = ask("AWS region", "eu-central-2")
    bucket = ask("S3 bucket name", "my-personal-deep-archive")
    while not bucket:
        bucket = ask("S3 bucket name")

    source = ask("Directory containing the photographs/data", "")
    while not source:
        source = ask("Directory containing the photographs/data")

    source_path = pathlib.Path(source).expanduser()
    if not source_path.exists():
        print()
        print("WARNING: that directory does not currently exist.")
        print("You can correct it later in archive-config.json.")

    config["aws_region"] = region
    config["bucket"] = bucket
    config["source_directory"] = str(source_path.resolve())

    print()
    print("Upload settings")
    print("---------------")
    print()
    print("Each directory's files are packed into one ZIP archive, and each")
    print("ZIP is stored as one content-addressed S3 object.")
    print()

    part_size = ask("Multipart upload part size in MB", "16")
    try:
        part_size_int = int(part_size)
        if part_size_int < 5:
            raise ValueError
    except ValueError:
        print("Invalid value. Using 16 MB.")
        part_size_int = 16
    config["upload_part_size_mb"] = part_size_int

    storage_class = ask("S3 storage class", S3_STORAGE_CLASS).strip().upper()
    if storage_class not in VALID_STORAGE_CLASSES:
        print(f"Invalid storage class. Using {S3_STORAGE_CLASS}.")
        storage_class = S3_STORAGE_CLASS
    config["storage_class"] = storage_class

    config["s3_prefix"] = normalize_prefix(ask("Optional S3 key prefix (blank for none)", ""))

    print()
    print("Restore settings")
    print("----------------")
    restore_days = ask(f"Default number of days for restored copies (1-{MAX_RESTORE_DAYS})", "7")
    try:
        restore_days_int = validate_restore_days(int(restore_days))
    except (ValueError, RuntimeError):
        print("Invalid value. Using 7.")
        restore_days_int = 7
    config["restore"]["default_days"] = restore_days_int

    tier = ask("Default restore tier (Standard/Bulk)", "Standard")
    try:
        tier = validate_restore_tier(tier)
    except RuntimeError:
        tier = "Standard"
    config["restore"]["default_tier"] = tier

    normalize_config(config)

    if not reconcile_existing_catalogue(config, old_config_raw):
        print()
        print("Nothing changed.")
        return

    save_config(config)
    initialize_database()
    bind_catalogue_target(config)

    print()
    print("Created:")
    print(f"  {CONFIG_FILE}")
    print(f"  {DATABASE_FILE}")
    print(f"  {LOG_FILE}")
    print()
    print("Next steps:")
    print()
    print("  1. Check the generated configuration.")
    print("  2. Configure AWS credentials.")
    print("  3. Run:  python archive.py doctor")
    print("  4. Then: python archive.py scan")
    print("  5. Finally: python archive.py upload")
    print()


# ---------------------------------------------------------------------------
# AWS
# ---------------------------------------------------------------------------

class ArchiveAWSError(RuntimeError):
    """A normalized AWS failure suitable for displaying to the user."""


def aws_error_kind(exc: BaseException) -> str:
    if isinstance(exc, ClientError):
        error = exc.response.get("Error", {})
        code = str(error.get("Code", ""))
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if code in ("404", "NoSuchBucket", "NoSuchKey", "NotFound"):
            return "not found"
        if code in ("AccessDenied", "AccessDeniedException", "UnauthorizedOperation",
                    "InvalidAccessKeyId") or status in (401, 403):
            return "access denied"
        if code in ("SlowDown", "Throttling", "ThrottlingException",
                    "TooManyRequestsException", "RequestLimitExceeded") or status == 429:
            return "rate limited"
    if isinstance(exc, BotoCoreError):
        return "AWS connection failure"
    return "AWS failure"


def aws_error_code(exc: BaseException) -> str:
    if isinstance(exc, ClientError):
        return str(exc.response.get("Error", {}).get("Code", ""))
    return ""


def aws_error_message(operation: str, exc: BaseException) -> str:
    kind = aws_error_kind(exc)
    if isinstance(exc, ClientError):
        error = exc.response.get("Error", {})
        detail = error.get("Message") or error.get("Code")
    else:
        detail = str(exc)
    if detail:
        return f"{operation} failed ({kind}): {detail}"
    return f"{operation} failed ({kind})"


def raise_aws_error(operation: str, exc: BaseException) -> None:
    raise ArchiveAWSError(aws_error_message(operation, exc)) from exc


def catalogue_error_message(operation: str, exc: BaseException) -> str:
    if isinstance(exc, ArchiveAWSError):
        return str(exc)
    if isinstance(exc, (BotoCoreError, ClientError)):
        return aws_error_message(operation, exc)
    return str(exc)


def create_s3_client(config: dict):
    region = config["aws_region"]
    boto_config = BotoConfig(
        region_name=region,
        retries={"max_attempts": 10, "mode": "adaptive"},
        connect_timeout=30,
        read_timeout=120,
        max_pool_connections=4,
    )
    return boto3.client("s3", region_name=region, config=boto_config)


def check_aws_identity(config: dict) -> dict:
    sts = boto3.client("sts", region_name=config["aws_region"])
    return sts.get_caller_identity()


def validated_s3_client(config: dict, require_bucket: bool = True):
    try:
        check_aws_identity(config)
    except (BotoCoreError, ClientError) as exc:
        raise_aws_error("AWS credential validation", exc)
    s3 = create_s3_client(config)
    if require_bucket and not bucket_exists(s3, config["bucket"]):
        raise RuntimeError(f"S3 bucket does not exist: {config['bucket']}")
    return s3


def bucket_exists(s3, bucket: str) -> bool:
    try:
        s3.head_bucket(Bucket=bucket)
        return True
    except (BotoCoreError, ClientError) as exc:
        if aws_error_kind(exc) == "not found":
            return False
        raise_aws_error("S3 bucket existence check", exc)


def create_bucket_if_needed(s3, config: dict) -> None:
    bucket = config["bucket"]
    region = config["aws_region"]

    if bucket_exists(s3, bucket):
        logger.info("S3 bucket exists: %s", bucket)
        return

    print()
    print(f"Bucket does not exist: {bucket}")
    print()
    if not ask_yes_no("Create this bucket?", False):
        raise RuntimeError("S3 bucket does not exist.")

    kwargs = {"Bucket": bucket}
    if region != "us-east-1":
        kwargs["CreateBucketConfiguration"] = {"LocationConstraint": region}
    s3.create_bucket(**kwargs)
    logger.info("Created S3 bucket %s in %s", bucket, region)

    s3.put_public_access_block(
        Bucket=bucket,
        PublicAccessBlockConfiguration={
            "BlockPublicAcls": True,
            "IgnorePublicAcls": True,
            "BlockPublicPolicy": True,
            "RestrictPublicBuckets": True,
        },
    )
    # Versioning is deliberately NOT enabled: objects are content-addressed.
    s3.put_bucket_encryption(
        Bucket=bucket,
        ServerSideEncryptionConfiguration={
            "Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]
        },
    )
    print()
    print("Bucket created and basic protection configured.")


# ---------------------------------------------------------------------------
# Remote object inspection / verification
# ---------------------------------------------------------------------------

def s3_head(s3, bucket: str, key: str, part_number: Optional[int] = None,
            checksum: bool = True) -> Optional[dict]:
    """HEAD an object. Returns None if it does not exist."""
    kwargs = {"Bucket": bucket, "Key": key}
    if checksum:
        kwargs["ChecksumMode"] = "ENABLED"
    if part_number is not None:
        kwargs["PartNumber"] = part_number
    try:
        return s3.head_object(**kwargs)
    except (BotoCoreError, ClientError) as exc:
        if aws_error_kind(exc) == "not found":
            return None
        raise_aws_error("S3 HEAD request", exc)


def check_remote_object(response: dict, expected_sha256: str, expected_size: int,
                        expected_s3_checksum: Optional[str],
                        expected_storage_class: Optional[str]) -> dict:
    """
    Compare an S3 HEAD response with catalogue expectations.

    state: 'ok' | 'mismatch' | 'unverifiable'
    """
    problems: list[str] = []
    notes: list[str] = []
    warnings: list[str] = []

    remote_size = response.get("ContentLength")
    if remote_size is None:
        problems.append("S3 did not report a size")
    elif int(remote_size) != int(expected_size):
        problems.append(f"size mismatch (catalogue {expected_size}, S3 {remote_size})")

    remote_storage_class = response.get("StorageClass", "STANDARD")
    if expected_storage_class and remote_storage_class != expected_storage_class:
        warnings.append(
            f"storage class is {remote_storage_class}, configured {expected_storage_class}"
        )

    remote_checksum = response.get("ChecksumSHA256")
    unverifiable = False

    if remote_checksum is None:
        unverifiable = True
        notes.append("S3 has no SHA-256 checksum for this object")
    elif "-" not in remote_checksum:
        if remote_checksum != sha256_b64(expected_sha256):
            problems.append("SHA-256 checksum mismatch")
    else:
        if expected_s3_checksum:
            if remote_checksum != expected_s3_checksum:
                problems.append("composite SHA-256 checksum mismatch")
        else:
            unverifiable = True
            notes.append("composite multipart checksum; expected value unknown")

    if problems:
        state = "mismatch"
    elif unverifiable:
        state = "unverifiable"
    else:
        state = "ok"

    return {
        "state": state,
        "problems": problems,
        "notes": notes,
        "warnings": warnings,
        "storage_class": remote_storage_class,
        "remote_checksum": remote_checksum,
    }


def composite_matches_local(s3, bucket: str, key: str, path: pathlib.Path,
                            expected_sha256: str, remote_checksum: str) -> bool:
    """
    For a multipart object, recompute the composite checksum from a local
    copy using the part size S3 reports for part 1.
    """
    try:
        part = s3_head(s3, bucket, key, part_number=1, checksum=False)
    except ArchiveAWSError as exc:
        logger.info("Could not read part layout for %s: %s", key, exc)
        return False
    if not part:
        return False
    part_size = part.get("ContentLength")
    parts_count = part.get("PartsCount")
    if not part_size or not parts_count:
        return False
    try:
        composite, whole_hex, _ = compute_composite_checksum(path, int(part_size))
    except OSError as exc:
        logger.info("Could not read %s for composite check: %s", path, exc)
        return False
    return whole_hex == expected_sha256 and composite == remote_checksum


# ---------------------------------------------------------------------------
# Scanning: directory walk
# ---------------------------------------------------------------------------

@dataclasses.dataclass
class ScannedFile:
    relative_path: str
    filename: str
    size: int
    mtime: float
    mtime_ns: int
    sha256: str


@dataclasses.dataclass
class ScanStats:
    directories: int = 0
    files: int = 0
    bytes: int = 0
    hashed: int = 0
    cached: int = 0
    file_errors: int = 0
    new_units: int = 0
    unchanged_units: int = 0
    reactivated_units: int = 0
    legacy_units: int = 0
    new_archive_parts: int = 0
    pending_parts: int = 0
    empty_dirs: int = 0
    skipped_links: list = dataclasses.field(default_factory=list)
    skipped_special: list = dataclasses.field(default_factory=list)
    unsafe_names: list = dataclasses.field(default_factory=list)
    walk_errors: list = dataclasses.field(default_factory=list)
    error_dirs: list = dataclasses.field(default_factory=list)


def should_exclude(path: pathlib.Path, root: pathlib.Path, config: dict) -> bool:
    """Exclusions are matched against path components *below* the source root."""
    exclude_dirs = set(config.get("exclude_directories", []))
    exclude_extensions = {x.lower() for x in config.get("exclude_extensions", [])}
    try:
        parts = path.relative_to(root).parts
    except ValueError:
        parts = path.parts
    for part in parts:
        if part in exclude_dirs:
            return True
    if path.suffix.lower() in exclude_extensions:
        return True
    return False


def is_link_or_outside(path: pathlib.Path, root: pathlib.Path) -> bool:
    """True for symlinks, Windows junctions, and anything resolving outside root."""
    if path.is_symlink():
        return True
    is_junction = getattr(path, "is_junction", None)
    if is_junction is not None and is_junction():
        return True
    try:
        resolved = path.resolve()
    except OSError:
        return True
    return not resolved.is_relative_to(root)


def walk_source_tree(root: pathlib.Path, config: dict, stats: ScanStats):
    """
    Yield (relative_directory, [(path, lstat)], has_subdirectories) for every
    directory, in deterministic (sorted) order.

    Symlink policy: symlinks and junctions (files and directories) are never
    followed and never archived; they are logged and counted. Sockets, FIFOs
    and devices are skipped and logged.
    """
    def on_error(exc: OSError) -> None:
        stats.walk_errors.append(exc)
        logger.warning("Cannot read directory %s: %s", getattr(exc, "filename", "?"), exc)

    for current, dirs, files in os.walk(root, onerror=on_error, followlinks=False):
        current_path = pathlib.Path(current)
        relative_dir = "" if current_path == root else safe_relative_path(current_path, root)

        kept = []
        for name in sorted(dirs):
            path = current_path / name
            if should_exclude(path, root, config):
                continue
            try:
                if is_link_or_outside(path, root):
                    stats.skipped_links.append(path)
                    logger.info("SKIP_LINK directory %s", path)
                    continue
            except OSError as exc:
                stats.walk_errors.append(exc)
                continue
            kept.append(name)
        dirs[:] = kept

        regular = []
        for name in sorted(files):
            path = current_path / name
            if should_exclude(path, root, config):
                continue
            try:
                st = os.lstat(path)
            except OSError as exc:
                stats.walk_errors.append(exc)
                continue
            if stat.S_ISLNK(st.st_mode):
                stats.skipped_links.append(path)
                logger.info("SKIP_LINK file %s", path)
            elif not stat.S_ISREG(st.st_mode):
                stats.skipped_special.append(path)
                logger.warning("SKIP_SPECIAL %s (not a regular file)", path)
            else:
                regular.append((path, st))

        yield relative_dir, regular, bool(kept)


def hash_with_cache(connection, config: dict, path: pathlib.Path, relative: str,
                    st: os.stat_result, rehash: bool, legacy: bool,
                    stats: ScanStats) -> str:
    """
    Reuse a previously computed SHA-256 when path, size and mtime (ns) are
    unchanged and 'trust_mtime_cache' is on. Every file is re-hashed while
    its ZIP is being built, so a stale cache entry is caught before upload.
    """
    if config.get("trust_mtime_cache", True) and not rehash:
        row = connection.execute(
            """
            SELECT sha256 FROM archive_files
            WHERE relative_path = ? AND size = ? AND modified_time_ns = ?
            ORDER BY id DESC LIMIT 1
            """,
            (relative, st.st_size, st.st_mtime_ns),
        ).fetchone()
        if row is None and legacy:
            row = connection.execute(
                """
                SELECT sha256 FROM files
                WHERE relative_path = ? AND size = ? AND modified_time = ?
                ORDER BY id DESC LIMIT 1
                """,
                (relative, st.st_size, st.st_mtime),
            ).fetchone()
        if row is not None:
            stats.cached += 1
            return row["sha256"]

    sha256, size = sha256_file(path)
    after = os.stat(path)
    if size != st.st_size or after.st_size != st.st_size or after.st_mtime_ns != st.st_mtime_ns:
        raise SourceChangedError(f"file changed while hashing: {path}")
    stats.hashed += 1
    return sha256


def directory_fingerprint(files: list[ScannedFile]) -> str:
    """Order-independent fingerprint of a directory's direct contents."""
    items = sorted([f.relative_path, f.size, f.sha256] for f in files)
    data = json.dumps(items, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(data).hexdigest()


def plan_parts(files: list, target_bytes: int, max_bytes: int) -> list[list]:
    """
    Split a directory's files into archive parts.

    - total <= max: one archive (target is a preference, not a minimum)
    - otherwise: greedy, deterministic (input order = sorted paths), never
      splitting a file; a file larger than the target forms its own part.
    """
    total = sum(f.size for f in files)
    if total <= max_bytes:
        return [list(files)]
    parts: list[list] = []
    current: list = []
    current_size = 0
    for item in files:
        if current and current_size + item.size > target_bytes:
            parts.append(current)
            current = []
            current_size = 0
        current.append(item)
        current_size += item.size
    if current:
        parts.append(current)
    return parts


def archive_base_name(relative_directory: str) -> str:
    return pathlib.PurePosixPath(relative_directory).name if relative_directory else "_root"


def set_snapshot_currency(connection, snapshot_id: str, currency: str) -> None:
    connection.execute(
        """
        UPDATE archives
        SET currency = ?,
            status = CASE
                WHEN ? != 'current' AND status IN ('pending', 'error') AND uploaded_at IS NULL
                THEN 'superseded' ELSE status END
        WHERE snapshot_id = ?
        """,
        (currency, currency, snapshot_id),
    )
    connection.execute(
        "UPDATE archive_files SET status = ? WHERE archive_id IN "
        "(SELECT id FROM archives WHERE snapshot_id = ?)",
        (currency, snapshot_id),
    )


def touch_snapshot(connection, snapshot_id: str, now: str) -> None:
    connection.execute("UPDATE archives SET last_seen = ? WHERE snapshot_id = ?", (now, snapshot_id))
    connection.execute(
        "UPDATE archive_files SET last_seen = ? WHERE archive_id IN "
        "(SELECT id FROM archives WHERE snapshot_id = ?)",
        (now, snapshot_id),
    )


def create_snapshot(connection, config: dict, relative_directory: str,
                    files: list[ScannedFile], fingerprint: str, now: str) -> int:
    snapshot_id = uuid.uuid4().hex
    parts = plan_parts(files, config["archive_target_size_mb"] * MIB,
                       config["archive_max_size_mb"] * MIB)
    base = archive_base_name(relative_directory)

    for number, part in enumerate(parts, 1):
        filename = f"{base}.zip" if len(parts) == 1 else f"{base}__part{number:03d}.zip"
        cursor = connection.execute(
            """
            INSERT INTO archives(
                archive_uuid, snapshot_id, object_type, relative_directory,
                part_number, part_count, archive_filename, fingerprint,
                status, currency, first_seen, last_seen, created_at,
                file_count, original_total_bytes)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', 'current', ?, ?, ?, ?, ?)
            """,
            (str(uuid.uuid4()), snapshot_id, OBJECT_TYPE_ZIP, relative_directory,
             number, len(parts), filename, fingerprint, now, now, now,
             len(part), sum(f.size for f in part)),
        )
        archive_id = cursor.lastrowid
        connection.executemany(
            """
            INSERT INTO archive_files(
                archive_id, relative_path, zip_member_path, filename, size,
                modified_time, modified_time_ns, modified_time_iso, sha256,
                status, first_seen, last_seen)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'current', ?, ?)
            """,
            [
                (archive_id, f.relative_path, f.relative_path, f.filename, f.size,
                 f.mtime, f.mtime_ns, iso_from_timestamp(f.mtime), f.sha256, now, now)
                for f in part
            ],
        )
    return len(parts)


def legacy_refresh(connection, relative: str, sha256: str, now: str) -> None:
    """Keep legacy per-file rows' stale/missing state accurate."""
    connection.execute(
        """
        UPDATE files SET status = 'stale'
        WHERE relative_path = ? AND sha256 != ?
          AND status IN ('uploaded', 'recovered', 'missing')
        """,
        (relative, sha256),
    )
    connection.execute(
        """
        UPDATE files
        SET last_seen = ?,
            status = CASE WHEN status IN ('stale', 'missing') THEN 'uploaded' ELSE status END
        WHERE relative_path = ? AND sha256 = ? AND uploaded_at IS NOT NULL
          AND status != 'superseded'
        """,
        (now, relative, sha256),
    )


def legacy_covers_directory(connection, config: dict, files: list[ScannedFile]) -> bool:
    """True if every file already exists as an archived legacy object."""
    if config.get("consolidate_legacy"):
        return False
    for f in files:
        row = connection.execute(
            """
            SELECT 1 FROM files
            WHERE relative_path = ? AND sha256 = ? AND uploaded_at IS NOT NULL
              AND status IN ('uploaded', 'recovered')
            LIMIT 1
            """,
            (f.relative_path, f.sha256),
        ).fetchone()
        if row is None:
            return False
    return True


def scan_directory(connection, config: dict, relative_directory: str,
                   files: list[ScannedFile], now: str, legacy: bool,
                   stats: ScanStats) -> str:
    """
    Reconcile one directory with the catalogue. Returns one of:
    UNCHANGED, REACTIVATED, LEGACY, NEW.
    """
    fingerprint = directory_fingerprint(files)

    current = connection.execute(
        "SELECT * FROM archives WHERE relative_directory = ? AND currency = 'current' "
        "AND object_type = ?",
        (relative_directory, OBJECT_TYPE_ZIP),
    ).fetchall()
    current_snapshots = {row["snapshot_id"]: row for row in current}

    # 1. Same contents as the current snapshot.
    for snapshot_id, row in current_snapshots.items():
        if row["fingerprint"] == fingerprint:
            for other in current_snapshots:
                if other != snapshot_id:
                    set_snapshot_currency(connection, other, "stale")
            touch_snapshot(connection, snapshot_id, now)
            stats.unchanged_units += 1
            stats.pending_parts += connection.execute(
                "SELECT COUNT(*) FROM archives WHERE snapshot_id = ? AND status IN ('pending','error')",
                (snapshot_id,),
            ).fetchone()[0]
            return "UNCHANGED"

    # 2. Contents equal an older, fully archived snapshot (directory reverted).
    historical = connection.execute(
        """
        SELECT snapshot_id, COUNT(*) AS n, MAX(part_count) AS pc,
               SUM(CASE WHEN status IN ('uploaded','recovered') THEN 1 ELSE 0 END) AS ok,
               MAX(created_at) AS created
        FROM archives
        WHERE relative_directory = ? AND fingerprint = ? AND object_type = ?
        GROUP BY snapshot_id
        ORDER BY created DESC
        """,
        (relative_directory, fingerprint, OBJECT_TYPE_ZIP),
    ).fetchall()
    for snap in historical:
        if snap["n"] == snap["pc"] == snap["ok"]:
            for other in current_snapshots:
                set_snapshot_currency(connection, other, "stale")
            set_snapshot_currency(connection, snap["snapshot_id"], "current")
            touch_snapshot(connection, snap["snapshot_id"], now)
            stats.reactivated_units += 1
            return "REACTIVATED"

    # 3. Already fully covered by legacy per-file objects: no re-upload.
    if legacy and legacy_covers_directory(connection, config, files):
        for other in current_snapshots:
            set_snapshot_currency(connection, other, "stale")
        stats.legacy_units += 1
        return "LEGACY"

    # 4. New directory version.
    for other in current_snapshots:
        set_snapshot_currency(connection, other, "stale")
    parts = create_snapshot(connection, config, relative_directory, files, fingerprint, now)
    stats.new_units += 1
    stats.new_archive_parts += parts
    stats.pending_parts += parts
    return "NEW"


def command_scan(config: dict, dry_run: bool = False, rehash: bool = False) -> None:
    """
    Scan the source tree and record one archive unit (snapshot) per
    directory containing files. Dry runs execute the identical logic inside
    a transaction that is rolled back.
    """
    initialize_database()
    root = require_source_root(config)

    print()
    print(f"Scanning: {root}")
    if dry_run:
        print("(dry run: the catalogue will NOT be modified)")
    print()

    logger.info("SCAN_STARTED root=%s dry_run=%s", root, dry_run)

    connection = db_connect()
    stats = ScanStats()
    now = utc_now()
    seen_paths: set[str] = set()
    seen_dirs: set[str] = set()
    empty_seen: set[str] = set()
    missing_units = missing_empty = legacy_missing = 0
    legacy = has_legacy_rows(connection)

    try:
        for relative_dir, regular, has_subdirs in walk_source_tree(root, config, stats):
            stats.directories += 1

            if not regular:
                if (relative_dir and not has_subdirs
                        and config.get("preserve_empty_directories", True)):
                    empty_seen.add(relative_dir)
                    connection.execute(
                        """
                        INSERT INTO empty_directories(relative_path, currency, first_seen, last_seen)
                        VALUES (?, 'current', ?, ?)
                        ON CONFLICT(relative_path) DO UPDATE
                        SET currency = 'current', last_seen = excluded.last_seen
                        """,
                        (relative_dir, now, now),
                    )
                    stats.empty_dirs += 1
                continue

            scanned: list[ScannedFile] = []
            failed = False

            for path, st in regular:
                relative = safe_relative_path(path, root)
                if not is_safe_relative_path(relative):
                    stats.unsafe_names.append(relative)
                    logger.warning("SKIP_UNSAFE_NAME %r (cannot be restored safely)", relative)
                    continue
                seen_paths.add(relative)
                try:
                    sha256 = hash_with_cache(connection, config, path, relative, st,
                                             rehash, legacy, stats)
                    scanned.append(ScannedFile(relative, path.name, st.st_size,
                                               st.st_mtime, st.st_mtime_ns, sha256))
                    if legacy:
                        legacy_refresh(connection, relative, sha256, now)
                except Exception as exc:
                    failed = True
                    stats.file_errors += 1
                    logger.exception("Could not scan %s", path)
                    print(f"ERROR: {path}: {exc}")

            if failed:
                stats.error_dirs.append(relative_dir)
                seen_dirs.add(relative_dir)   # protect from 'missing'
                print(f"{'SKIPPED':<11} {relative_dir or '(root)'}  (file errors; "
                      "not archived until a scan succeeds)")
                continue

            if not scanned:
                continue

            seen_dirs.add(relative_dir)
            stats.files += len(scanned)
            size = sum(f.size for f in scanned)
            stats.bytes += size

            action = scan_directory(connection, config, relative_dir, scanned, now, legacy, stats)
            logger.info("SCAN_UNIT action=%s dir=%r files=%d bytes=%d",
                        action, relative_dir, len(scanned), size)
            print(f"{action:<11} {len(scanned):6d} files {human_size(size):>12}  "
                  f"{relative_dir or '(root)'}")

            if not dry_run:
                connection.commit()

        if not stats.walk_errors:
            for row in connection.execute(
                "SELECT DISTINCT snapshot_id, relative_directory FROM archives "
                "WHERE currency = 'current'"
            ).fetchall():
                if row["relative_directory"] not in seen_dirs:
                    set_snapshot_currency(connection, row["snapshot_id"], "missing")
                    missing_units += 1

            for row in connection.execute(
                "SELECT relative_path FROM empty_directories WHERE currency = 'current'"
            ).fetchall():
                if row["relative_path"] not in empty_seen:
                    connection.execute(
                        "UPDATE empty_directories SET currency = 'missing' WHERE relative_path = ?",
                        (row["relative_path"],),
                    )
                    missing_empty += 1

            if legacy:
                ids = [
                    row["id"] for row in connection.execute(
                        "SELECT id, relative_path FROM files "
                        "WHERE status NOT IN ('missing', 'superseded')"
                    ).fetchall()
                    if row["relative_path"] not in seen_paths
                ]
                connection.executemany(
                    "UPDATE files SET status = 'missing' WHERE id = ?", ((i,) for i in ids)
                )
                legacy_missing = len(ids)

            set_metadata(connection, "bound_source", normalized_source(config))

        if dry_run:
            connection.rollback()
        else:
            connection.commit()

    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()

    logger.info("SCAN_COMPLETED dirs=%d files=%d new_units=%d errors=%d",
                stats.directories, stats.files, stats.new_units, stats.file_errors)

    verb = "Would be" if dry_run else ""
    print()
    print(f"Directories walked      : {stats.directories}")
    print(f"Files in archive units  : {stats.files}")
    print(f"Total size              : {human_size(stats.bytes)}")
    print(f"Hashed / cached hashes  : {stats.hashed} / {stats.cached}")
    print(f"Units unchanged         : {stats.unchanged_units}")
    print(f"Units new/changed       : {stats.new_units} ({stats.new_archive_parts} ZIP part(s))")
    print(f"Units reactivated       : {stats.reactivated_units}")
    print(f"Units covered by legacy : {stats.legacy_units}")
    print(f"ZIP parts pending upload: {stats.pending_parts}")
    print(f"Empty directories       : {stats.empty_dirs}")
    print(f"File errors             : {stats.file_errors}")
    print(f"Unreadable paths        : {len(stats.walk_errors)}")
    print(f"Skipped links           : {len(stats.skipped_links)}")
    print(f"Skipped special files   : {len(stats.skipped_special)}")
    print(f"Skipped unsafe names    : {len(stats.unsafe_names)}")

    if stats.walk_errors:
        print()
        print("WARNING: some directories/files could not be read. The scan is INCOMPLETE.")
        for exc in stats.walk_errors[:10]:
            print(f"  {getattr(exc, 'filename', '?')}: {exc}")
        if len(stats.walk_errors) > 10:
            print(f"  ... and {len(stats.walk_errors) - 10} more (see log)")
        print()
        print("Missing detection was skipped so that unreadable entries are "
              "not wrongly marked missing.")
    else:
        print(f"{verb + ' marked' if verb else 'Marked'} missing units : {missing_units}")
        print(f"Empty dirs now missing  : {missing_empty}")
        if legacy:
            print(f"Legacy files missing    : {legacy_missing}")

    for name in stats.unsafe_names[:10]:
        print(f"  unsafe name skipped: {name!r}")

    print()
    if dry_run:
        print("DRY RUN: no changes were made to the catalogue.")
        print()


# ---------------------------------------------------------------------------
# ZIP generation and validation
# ---------------------------------------------------------------------------

def zip_date_time(mtime: float) -> tuple:
    """DOS timestamp (UTC, so archives are byte-identical across time zones)."""
    try:
        moment = dt.datetime.fromtimestamp(mtime, tz=dt.timezone.utc)
    except (OverflowError, OSError, ValueError):
        return (1980, 1, 1, 0, 0, 0)
    if moment.year < 1980:
        return (1980, 1, 1, 0, 0, 0)
    if moment.year > 2107:
        return (2107, 12, 31, 23, 59, 58)
    return (moment.year, moment.month, moment.day, moment.hour, moment.minute, moment.second)


def extended_timestamp_extra(mtime: float) -> bytes:
    """Info-ZIP 'UT' extra field: exact UTC mtime (seconds)."""
    value = max(-(2 ** 31), min(2 ** 31 - 1, int(mtime)))
    return struct.pack("<HHBi", 0x5455, 5, 1, value)


def zip_compression_for(relative_path: str, policy: str) -> int:
    if policy == "store":
        return zipfile.ZIP_STORED
    if policy == "deflate":
        return zipfile.ZIP_DEFLATED
    suffix = pathlib.PurePosixPath(relative_path).suffix.lower()
    return zipfile.ZIP_STORED if suffix in COMPRESSED_EXTENSIONS else zipfile.ZIP_DEFLATED


def add_member_to_zip(zf: zipfile.ZipFile, root: pathlib.Path, member, policy: str) -> None:
    """
    Stream one source file into the ZIP while hashing it, and prove that the
    file is byte-identical to what the scan recorded (no mixed snapshots).
    """
    relative = member["relative_path"]
    if not is_safe_relative_path(relative) or not is_safe_relative_path(member["zip_member_path"]):
        raise IntegrityError(f"unsafe path in catalogue: {relative!r}")

    source = root / pathlib.PurePosixPath(relative)
    try:
        before = os.lstat(source)
    except FileNotFoundError:
        raise SourceChangedError(f"{relative}: file no longer exists")
    if not stat.S_ISREG(before.st_mode):
        raise SourceChangedError(f"{relative}: no longer a regular file")
    if before.st_size != member["size"]:
        raise SourceChangedError(f"{relative}: size changed since scan")

    info = zipfile.ZipInfo(member["zip_member_path"], date_time=zip_date_time(member["modified_time"]))
    info.compress_type = zip_compression_for(relative, policy)
    info.create_system = 3
    info.external_attr = (stat.S_IFREG | 0o644) << 16
    info.extra = extended_timestamp_extra(member["modified_time"])
    info.file_size = member["size"]   # lets zipfile decide on ZIP64 up front

    digest = hashlib.sha256()
    written = 0
    with open(source, "rb") as handle, zf.open(info, "w") as out:
        while True:
            chunk = handle.read(DEFAULT_CHUNK_SIZE)
            if not chunk:
                break
            digest.update(chunk)
            out.write(chunk)
            written += len(chunk)

    after = os.stat(source)
    if (
        written != member["size"]
        or after.st_size != before.st_size
        or after.st_mtime_ns != before.st_mtime_ns
        or after.st_ino != before.st_ino
    ):
        raise SourceChangedError(f"{relative}: file changed while it was being archived")
    if digest.hexdigest() != member["sha256"]:
        raise SourceChangedError(f"{relative}: SHA-256 differs from the scan")

    logger.info("ARCHIVE_MEMBER path=%s size=%d sha256=%s", relative, written, member["sha256"])


def hash_zip_member(zf: zipfile.ZipFile, info: zipfile.ZipInfo, limit: int) -> tuple[str, int]:
    digest = hashlib.sha256()
    total = 0
    with zf.open(info) as source:
        while True:
            chunk = source.read(DEFAULT_CHUNK_SIZE)
            if not chunk:
                break
            total += len(chunk)
            if total > limit:
                raise IntegrityError("member is larger than the catalogue size")
            digest.update(chunk)
    return digest.hexdigest(), total


def verify_zip_members(zf: zipfile.ZipFile, members) -> list[str]:
    """SHA-256 every catalogued member inside an open ZIP. Returns problems."""
    problems: list[str] = []
    for member in members:
        name = member["zip_member_path"]
        try:
            info = zf.getinfo(name)
        except KeyError:
            problems.append(f"{name}: missing from ZIP")
            continue
        if info.file_size != member["size"]:
            problems.append(f"{name}: size {info.file_size} != catalogue {member['size']}")
            continue
        try:
            digest, size = hash_zip_member(zf, info, member["size"])
        except (zipfile.BadZipFile, IntegrityError, OSError, zlib.error, RuntimeError) as exc:
            problems.append(f"{name}: unreadable ({exc})")
            continue
        if size != member["size"] or digest != member["sha256"]:
            problems.append(f"{name}: SHA-256 mismatch")
    return problems


def verify_zip_file_members(path: pathlib.Path, members) -> list[str]:
    try:
        with zipfile.ZipFile(path) as zf:
            return verify_zip_members(zf, members)
    except (zipfile.BadZipFile, OSError) as exc:
        return [f"ZIP cannot be opened: {exc}"]


def validate_built_zip(path: pathlib.Path, members) -> None:
    with zipfile.ZipFile(path) as zf:
        names = [info.filename for info in zf.infolist()]
        expected = [member["zip_member_path"] for member in members]
        if names != expected:
            raise IntegrityError("generated ZIP does not contain exactly the expected members")
        problems = verify_zip_members(zf, members)
    if problems:
        raise IntegrityError("generated ZIP failed validation: " + "; ".join(problems[:5]))


def build_archive_zip(config: dict, archive, members, root: pathlib.Path,
                      build_dir: pathlib.Path) -> tuple[pathlib.Path, str, int]:
    """
    Build <uuid>.zip.partial, validate it completely (member list + SHA-256
    of every member), then atomically rename it to <uuid>.zip.
    A partial ZIP is never returned and never uploaded.
    """
    build_dir.mkdir(parents=True, exist_ok=True)
    stem = archive["archive_uuid"]
    partial = build_dir / f"{stem}.zip.partial"
    final = build_dir / f"{stem}.zip"
    for leftover in (partial, final):
        leftover.unlink(missing_ok=True)

    comment = json.dumps(
        {
            "layout": ZIP_LAYOUT,
            "relative_directory": archive["relative_directory"],
            "part": archive["part_number"],
            "parts": archive["part_count"],
            "fingerprint": archive["fingerprint"],
            "files": len(members),
        },
        sort_keys=True,
        ensure_ascii=True,
    ).encode("ascii")

    try:
        with zipfile.ZipFile(partial, "w", allowZip64=True) as zf:
            if len(comment) <= 65535:
                zf.comment = comment
            for member in members:
                add_member_to_zip(zf, root, member, config["archive_compression"])
        validate_built_zip(partial, members)
        sha256, size = sha256_file(partial)
        os.replace(partial, final)
    except BaseException:
        try:
            partial.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return final, sha256, size


def archive_members(connection, archive_id: int) -> list:
    return connection.execute(
        "SELECT * FROM archive_files WHERE archive_id = ? ORDER BY relative_path",
        (archive_id,),
    ).fetchall()


def archive_label(row) -> str:
    label = row["relative_directory"] or "(root)"
    if row["part_count"] > 1:
        label += f" [part {row['part_number']}/{row['part_count']}]"
    return label


# ---------------------------------------------------------------------------
# Upload
# ---------------------------------------------------------------------------

def multipart_upload(s3, config: dict, path: pathlib.Path, key: str,
                     expected_sha256: str, expected_size: int, part_size: int,
                     metadata: dict) -> str:
    """
    Multipart upload with a per-part SHA-256 that S3 validates.
    Returns the expected composite checksum for the completed object.
    """
    bucket = config["bucket"]
    created = s3.create_multipart_upload(
        Bucket=bucket,
        Key=key,
        StorageClass=config["storage_class"],
        ChecksumAlgorithm="SHA256",
        Metadata=metadata,
    )
    upload_id = created["UploadId"]

    total_parts = (expected_size + part_size - 1) // part_size
    parts = []
    digests: list[bytes] = []
    whole = hashlib.sha256()
    total = 0

    try:
        with path.open("rb") as handle:
            part_number = 0
            while True:
                chunk = handle.read(part_size)
                if not chunk:
                    break
                part_number += 1
                digest = hashlib.sha256(chunk).digest()
                part_checksum = base64.b64encode(digest).decode("ascii")
                whole.update(chunk)
                digests.append(digest)
                total += len(chunk)

                print(f"  part {part_number}/{total_parts}", end="\r", flush=True)

                response = s3.upload_part(
                    Bucket=bucket,
                    Key=key,
                    UploadId=upload_id,
                    PartNumber=part_number,
                    Body=chunk,
                    ContentLength=len(chunk),
                    ChecksumAlgorithm="SHA256",
                    ChecksumSHA256=part_checksum,
                )
                parts.append({
                    "ETag": response["ETag"],
                    "PartNumber": part_number,
                    "ChecksumSHA256": part_checksum,
                })
        print()

        if total != expected_size:
            raise RuntimeError("file size changed during upload")
        if whole.hexdigest() != expected_sha256:
            raise RuntimeError("SHA-256 changed during upload")

        s3.complete_multipart_upload(
            Bucket=bucket,
            Key=key,
            UploadId=upload_id,
            MultipartUpload={"Parts": parts},
        )
    except BaseException:
        try:
            s3.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
        except (BotoCoreError, ClientError) as abort_exc:
            logger.warning("Could not abort multipart upload %s for %s: %s",
                           upload_id, key, abort_exc)
        raise

    return composite_checksum_from_digests(digests)


def upload_one(s3, config: dict, path: pathlib.Path, key: str, expected_sha256: str,
               expected_size: int, extra_metadata: Optional[dict] = None) -> dict:
    """
    Upload one local file and verify it in S3.

    - Single PUT: S3 validates the bytes against our SHA-256.
    - Multipart: S3 validates each part; the whole-file hash is validated
      before completing, then the composite checksum is compared.
    """
    part_size = compute_part_size(expected_size, config["upload_part_size_mb"] * MIB)
    metadata = {
        "archive-program": PROGRAM_VERSION,
        "archive-sha256": expected_sha256,
    }
    if extra_metadata:
        metadata.update(extra_metadata)

    if expected_size <= part_size:
        expected_checksum = sha256_b64(expected_sha256)
        with path.open("rb") as handle:
            s3.put_object(
                Bucket=config["bucket"],
                Key=key,
                Body=handle,
                ContentLength=expected_size,
                StorageClass=config["storage_class"],
                ChecksumAlgorithm="SHA256",
                ChecksumSHA256=expected_checksum,
                Metadata=metadata,
            )
    else:
        expected_checksum = multipart_upload(s3, config, path, key, expected_sha256,
                                             expected_size, part_size, metadata)

    response = s3_head(s3, config["bucket"], key)
    if response is None:
        raise RuntimeError("object not found in S3 after upload")

    result = check_remote_object(response, expected_sha256, expected_size,
                                 expected_checksum, config["storage_class"])
    if result["state"] != "ok":
        raise RuntimeError("post-upload verification failed: "
                           + "; ".join(result["problems"] + result["notes"]))

    return {"s3_checksum": expected_checksum, "version_id": response.get("VersionId")}


def store_archive_object(s3, config: dict, zip_path: pathlib.Path, key: str,
                         sha256: str, size: int, known_checksum: Optional[str]) -> dict:
    """
    Reuse an existing, verified content-addressed object, or upload.
    Never trusts an existing object without checking it.
    """
    bucket = config["bucket"]
    head = s3_head(s3, bucket, key)

    if head is not None:
        result = check_remote_object(head, sha256, size, known_checksum, config["storage_class"])
        if (
            result["state"] == "unverifiable"
            and result["remote_checksum"]
            and "-" in result["remote_checksum"]
            and composite_matches_local(s3, bucket, key, zip_path, sha256, result["remote_checksum"])
        ):
            result["state"] = "ok"

        if result["state"] == "ok":
            for warning in result["warnings"]:
                logger.warning("%s: %s", key, warning)
                print(f"  WARNING: {warning}")
            return {"s3_checksum": result["remote_checksum"],
                    "version_id": head.get("VersionId"),
                    "existing": True,
                    "storage_class": result["storage_class"]}

        reason = "; ".join(result["problems"] + result["notes"]) or "could not verify"
        logger.warning("EXISTING_OBJECT_REJECTED key=%s reason=%s", key, reason)
        print(f"  Existing S3 object failed verification ({reason}); re-uploading.")

    outcome = upload_one(s3, config, zip_path, key, sha256, size,
                         {"archive-type": OBJECT_TYPE_ZIP})
    outcome["existing"] = False
    outcome["storage_class"] = config["storage_class"]
    return outcome


def upsert_archive_object(connection, key: str, sha256: str, size: int, outcome: dict,
                          now: str, batch_id: str) -> None:
    connection.execute(
        """
        INSERT INTO archive_objects(
            s3_key, object_type, sha256, size, s3_checksum, s3_version_id,
            storage_class, uploaded_at, upload_batch, status, verified_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'uploaded', ?)
        ON CONFLICT(s3_key) DO UPDATE SET
            s3_checksum = excluded.s3_checksum,
            s3_version_id = COALESCE(excluded.s3_version_id, archive_objects.s3_version_id),
            storage_class = excluded.storage_class,
            uploaded_at = COALESCE(archive_objects.uploaded_at, excluded.uploaded_at),
            upload_batch = COALESCE(archive_objects.upload_batch, excluded.upload_batch),
            status = 'uploaded',
            error = NULL,
            verified_at = excluded.verified_at
        """,
        (key, OBJECT_TYPE_ZIP, sha256, size, outcome["s3_checksum"],
         outcome.get("version_id"), outcome.get("storage_class"), now, batch_id, now),
    )


def pending_archive_rows(connection) -> list:
    return connection.execute(
        """
        SELECT * FROM archives
        WHERE object_type = ? AND currency = 'current' AND status IN ('pending', 'error')
        ORDER BY relative_directory, part_number
        """,
        (OBJECT_TYPE_ZIP,),
    ).fetchall()


def current_empty_directories(connection) -> list[str]:
    return [
        row["relative_path"] for row in connection.execute(
            "SELECT relative_path FROM empty_directories WHERE currency = 'current' "
            "ORDER BY relative_path"
        )
    ]


def list_fingerprint(items: list[str]) -> str:
    return hashlib.sha256(json.dumps(sorted(items), ensure_ascii=False).encode("utf-8")).hexdigest()


def new_batch_id() -> str:
    return (dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d-%H%M%S")
            + "-" + uuid.uuid4().hex[:8])


def cleanup_build_directory(build_dir: pathlib.Path) -> None:
    if not build_dir.is_dir():
        return
    for leftover in list(build_dir.glob("*.zip.partial")) + list(build_dir.glob("*.zip")):
        try:
            leftover.unlink()
            logger.info("Removed leftover temporary archive %s", leftover)
        except OSError as exc:
            logger.warning("Could not remove %s: %s", leftover, exc)


def command_upload(config: dict, dry_run: bool = False) -> None:
    initialize_database()
    root = require_source_root(config)

    if not source_binding_matches(config):
        raise RuntimeError(
            "The source directory in the configuration differs from the "
            "one the catalogue was last scanned from. Run 'scan' first."
        )

    connection = db_connect()
    try:
        rows = pending_archive_rows(connection)
        empty_dirs = (current_empty_directories(connection)
                      if config.get("preserve_empty_directories", True) else [])
        empty_fp = list_fingerprint(empty_dirs)
        stored_fp = get_metadata(connection, "manifested_empty_dirs") or list_fingerprint([])
        empty_changed = empty_fp != stored_fp

        if not rows and not empty_changed:
            print()
            print("Nothing needs uploading.")
            print()
            return

        total_files = sum(row["file_count"] for row in rows)
        total_bytes = sum(row["original_total_bytes"] for row in rows)

        print()
        print(f"{len(rows)} archive part(s) pending ({total_files} files).")
        print(f"Original data : {human_size(total_bytes)}")
        print(f"Storage class : {config['storage_class']}")
        if empty_changed:
            print(f"Empty directories to record in a manifest: {len(empty_dirs)}")
        print()

        if dry_run:
            print("DRY RUN - no AWS changes will be made.")
            print()
            for row in rows:
                print(f"WOULD ARCHIVE {row['file_count']:6d} files "
                      f"{human_size(row['original_total_bytes']):>12}  {archive_label(row)}")
            if empty_changed:
                print("WOULD WRITE a manifest recording the empty-directory list.")
            return

        try:
            s3 = validated_s3_client(config, require_bucket=False)
            create_bucket_if_needed(s3, config)
        except (BotoCoreError, ClientError, ArchiveAWSError) as exc:
            message = catalogue_error_message("S3 upload setup", exc)
            connection.executemany(
                "UPDATE archives SET status = 'error', error = ? WHERE id = ?",
                ((message, row["id"]) for row in rows),
            )
            connection.commit()
            if isinstance(exc, ArchiveAWSError):
                raise
            raise_aws_error("S3 upload setup", exc)

        batch_id = new_batch_id()
        connection.execute(
            """
            INSERT INTO batches(id, created_at, source_directory, file_count, total_bytes,
                                uploaded_count, failed_count, batch_format, archive_count)
            VALUES (?, ?, ?, ?, ?, 0, 0, 'directory-zip', ?)
            """,
            (batch_id, utc_now(), config["source_directory"], total_files, total_bytes, len(rows)),
        )
        connection.commit()
        logger.info("BATCH_STARTED batch=%s parts=%d files=%d bytes=%d",
                    batch_id, len(rows), total_files, total_bytes)

        build_dir = cache_directory(config) / "build"
        cleanup_build_directory(build_dir)

        uploaded = failed = 0
        zip_bytes = 0

        for index, row in enumerate(rows, 1):
            print(f"[{index}/{len(rows)}] {archive_label(row)}  "
                  f"({row['file_count']} files, {human_size(row['original_total_bytes'])})")
            started = time.monotonic()
            zip_path: Optional[pathlib.Path] = None

            try:
                members = archive_members(connection, row["id"])
                logger.info("ARCHIVE_BUILD_STARTED batch=%s archive=A%d dir=%r part=%d/%d files=%d",
                            batch_id, row["id"], row["relative_directory"],
                            row["part_number"], row["part_count"], len(members))
                zip_path, sha256, size = build_archive_zip(config, row, members, root, build_dir)
                logger.info("ARCHIVE_BUILD_COMPLETED archive=A%d sha256=%s size=%d",
                            row["id"], sha256, size)

                if size > config["archive_max_size_mb"] * MIB and len(members) > 1:
                    logger.warning("Archive A%d is %s, above archive_max_size_mb",
                                   row["id"], human_size(size))

                key = build_archive_key(config, sha256)
                known = connection.execute(
                    "SELECT s3_checksum FROM archive_objects WHERE s3_key = ?", (key,)
                ).fetchone()

                logger.info("UPLOAD_ATTEMPT_STARTED batch=%s archive=A%d key=%s size=%d",
                            batch_id, row["id"], key, size)
                outcome = store_archive_object(s3, config, zip_path, key, sha256, size,
                                               known["s3_checksum"] if known else None)
                now = utc_now()
                upsert_archive_object(connection, key, sha256, size, outcome, now, batch_id)
                connection.execute(
                    """
                    UPDATE archives SET
                        status = 'uploaded', archive_sha256 = ?, archive_size = ?, s3_key = ?,
                        s3_checksum = ?, s3_version_id = ?, uploaded_at = ?, upload_batch = ?,
                        error = NULL
                    WHERE id = ?
                    """,
                    (sha256, size, key, outcome["s3_checksum"], outcome.get("version_id"),
                     now, batch_id, row["id"]),
                )
                connection.commit()
                uploaded += 1
                zip_bytes += size
                logger.info(
                    "UPLOAD_ATTEMPT_SUCCEEDED batch=%s archive=A%d key=%s sha256=%s size=%d "
                    "s3_checksum=%s existing=%s duration_seconds=%.3f",
                    batch_id, row["id"], key, sha256, size, outcome["s3_checksum"],
                    outcome["existing"], time.monotonic() - started,
                )
                print(f"  OK ({'already in S3, verified' if outcome['existing'] else 'uploaded, verified'}) "
                      f"{human_size(size)}  {key}")

            except SourceChangedError as exc:
                failed += 1
                message = f"{exc}; run 'scan' again before uploading"
                logger.warning("UPLOAD_ATTEMPT_FAILED batch=%s archive=A%d error=%s",
                               batch_id, row["id"], message)
                connection.execute("UPDATE archives SET status = 'error', error = ? WHERE id = ?",
                                   (message, row["id"]))
                connection.commit()
                print(f"  ERROR: {message}")

            except Exception as exc:
                failed += 1
                logger.exception("UPLOAD_ATTEMPT_FAILED batch=%s archive=A%d duration_seconds=%.3f",
                                 batch_id, row["id"], time.monotonic() - started)
                connection.execute("UPDATE archives SET status = 'error', error = ? WHERE id = ?",
                                   (catalogue_error_message("S3 upload", exc), row["id"]))
                connection.commit()
                print(f"  ERROR: {exc}")

            finally:
                if zip_path is not None:
                    zip_path.unlink(missing_ok=True)

        manifest_required = uploaded > 0 or empty_changed
        connection.execute(
            """
            UPDATE batches SET uploaded_count = ?, failed_count = ?, archive_bytes = ?,
                               manifest_required = ?
            WHERE id = ?
            """,
            (uploaded, failed, zip_bytes, 1 if manifest_required else 0, batch_id),
        )
        connection.commit()

        manifest_key = build_manifest_key(config, batch_id)
        manifest_uploaded = False

        if manifest_required:
            batch_row = connection.execute("SELECT * FROM batches WHERE id = ?", (batch_id,)).fetchone()
            manifest = build_directory_manifest(connection, config, batch_row)
            manifest_bytes = json.dumps(manifest, indent=2, ensure_ascii=False).encode("utf-8")
            save_local_manifest(batch_id, manifest_bytes)
            logger.info("MANIFEST_CREATED batch=%s units=%d", batch_id, len(manifest["archive_units"]))
            try:
                upload_manifest_object(s3, config, manifest_key, manifest_bytes)
                manifest_uploaded = True
                set_metadata(connection, "manifested_empty_dirs",
                             list_fingerprint(manifest["empty_directories"]))
                connection.execute(
                    "UPDATE batches SET manifest_key = ?, completed_at = ? WHERE id = ?",
                    (manifest_key, utc_now(), batch_id),
                )
                connection.commit()
            except ArchiveAWSError as exc:
                logger.error("MANIFEST_UPLOAD_FAILED batch=%s key=%s error=%s",
                             batch_id, manifest_key, exc)
        else:
            logger.info("No archives uploaded in batch %s; skipping manifest", batch_id)

        print()
        print("Upload finished.")
        print()
        print(f"Batch ID        : {batch_id}")
        print(f"Archive parts OK: {uploaded}")
        print(f"Archive parts failed: {failed}")
        print(f"Original files  : {total_files}")
        print(f"Original bytes  : {human_size(total_bytes)}")
        print(f"ZIP bytes stored: {human_size(zip_bytes)}")

        if manifest_uploaded:
            print(f"Manifest        : s3://{config['bucket']}/{manifest_key}")
        elif not manifest_required:
            print("Manifest        : not written (nothing was uploaded).")
        else:
            print("Manifest        : NOT UPLOADED to S3.")
            print()
            print("  A local manifest copy was saved in the manifests/ folder,")
            print("  and the batch is marked INCOMPLETE in the catalogue.")
            print("  Re-run to finish disaster-recovery metadata:")
            print()
            print("      python archive.py retry-manifests")

        if failed:
            print()
            print("Failed parts keep status 'error' and are retried by the next 'upload'.")
            print("If a source file changed, run 'scan' first.")
        print()

    finally:
        connection.close()


# ---------------------------------------------------------------------------
# Manifests
# ---------------------------------------------------------------------------

def save_local_manifest(batch_id: str, manifest_bytes: bytes) -> bool:
    try:
        MANIFEST_DIR.mkdir(exist_ok=True)
        (MANIFEST_DIR / f"{batch_id}.json").write_bytes(manifest_bytes)
        return True
    except OSError as exc:
        logger.warning("Could not write local manifest copy for %s: %s", batch_id, exc)
        return False


def build_manifest_for_batch(connection, config: dict, batch_row) -> dict:
    """Legacy (version 2) manifest for per-file batches made by v1.x."""
    batch_id = batch_row["id"]
    rows = connection.execute(
        "SELECT * FROM files WHERE upload_batch = ? AND uploaded_at IS NOT NULL ORDER BY relative_path",
        (batch_id,),
    ).fetchall()
    entries = [
        {
            "catalogue_id": row["id"],
            "relative_path": row["relative_path"],
            "filename": row["filename"],
            "size": row["size"],
            "modified_time": row["modified_time_iso"],
            "sha256": row["sha256"],
            "s3_key": row["s3_key"],
            "s3_checksum": row["s3_checksum"],
        }
        for row in rows
    ]
    return {
        "manifest_version": 2,
        "program_version": PROGRAM_VERSION,
        "batch_id": batch_id,
        "created_at": batch_row["created_at"],
        "source_directory": batch_row["source_directory"],
        "storage_class": config["storage_class"],
        "entries": entries,
    }


def build_directory_manifest(connection, config: dict, batch_row) -> dict:
    """Version 3 manifest: archive units, their S3 objects and their files."""
    batch_id = batch_row["id"]
    rows = connection.execute(
        """
        SELECT a.*, o.storage_class AS object_storage_class
        FROM archives a LEFT JOIN archive_objects o ON o.s3_key = a.s3_key
        WHERE a.upload_batch = ? AND a.uploaded_at IS NOT NULL
        ORDER BY a.relative_directory, a.part_number
        """,
        (batch_id,),
    ).fetchall()

    units = []
    for row in rows:
        files = [
            {
                "relative_path": f["relative_path"],
                "zip_member_path": f["zip_member_path"],
                "filename": f["filename"],
                "size": f["size"],
                "modified_time": f["modified_time_iso"],
                "modified_timestamp": f["modified_time"],
                "modified_time_ns": f["modified_time_ns"],
                "sha256": f["sha256"],
            }
            for f in archive_members(connection, row["id"])
        ]
        units.append({
            "archive_id": row["archive_uuid"],
            "catalogue_id": row["id"],
            "object_type": row["object_type"],
            "snapshot_id": row["snapshot_id"],
            "relative_directory": row["relative_directory"],
            "part_number": row["part_number"],
            "part_count": row["part_count"],
            "archive_filename": row["archive_filename"],
            "fingerprint": row["fingerprint"],
            "s3_key": row["s3_key"],
            "archive_sha256": row["archive_sha256"],
            "archive_size": row["archive_size"],
            "s3_checksum": row["s3_checksum"],
            "s3_version_id": row["s3_version_id"],
            "storage_class": row["object_storage_class"] or config["storage_class"],
            "file_count": row["file_count"],
            "original_total_bytes": row["original_total_bytes"],
            "created_at": row["created_at"],
            "uploaded_at": row["uploaded_at"],
            "files": files,
        })

    empty_dirs = (current_empty_directories(connection)
                  if config.get("preserve_empty_directories", True) else [])

    return {
        "manifest_version": MANIFEST_VERSION,
        "manifest_format": OBJECT_TYPE_ZIP,
        "program_version": PROGRAM_VERSION,
        "batch_id": batch_id,
        "created_at": batch_row["created_at"],
        "source_directory": batch_row["source_directory"],
        "storage_class": config["storage_class"],
        "archive_unit_count": len(units),
        "file_count": sum(u["file_count"] for u in units),
        "total_original_bytes": sum(u["original_total_bytes"] for u in units),
        "total_archive_bytes": sum(u["archive_size"] or 0 for u in units),
        "archive_units": units,
        "empty_directories": empty_dirs,
        "empty_directories_complete": True,
    }


def upload_manifest_object(s3, config: dict, manifest_key: str, manifest_bytes: bytes,
                           attempts: int = MANIFEST_UPLOAD_ATTEMPTS) -> None:
    """Upload a manifest to S3 Standard with retry/backoff."""
    delay = 2.0
    last_exc: Optional[BaseException] = None
    for attempt in range(1, attempts + 1):
        try:
            s3.put_object(
                Bucket=config["bucket"],
                Key=manifest_key,
                Body=manifest_bytes,
                StorageClass=MANIFEST_STORAGE_CLASS,
                ContentType="application/json",
                ChecksumAlgorithm="SHA256",
                ChecksumSHA256=base64.b64encode(hashlib.sha256(manifest_bytes).digest()).decode("ascii"),
                ServerSideEncryption="AES256",
            )
            logger.info("MANIFEST_UPLOADED key=%s", manifest_key)
            return
        except (BotoCoreError, ClientError) as exc:
            last_exc = exc
            logger.warning("Manifest upload attempt %d/%d failed for %s: %s",
                           attempt, attempts, manifest_key, exc)
            if attempt < attempts:
                time.sleep(delay)
                delay = min(delay * 2, 30.0)
    raise ArchiveAWSError(
        aws_error_message("Manifest upload", last_exc) if last_exc is not None
        else "Manifest upload failed"
    )


def command_retry_manifests(config: dict) -> None:
    """Re-generate and re-upload manifests for batches without a remote manifest."""
    initialize_database()
    connection = db_connect()
    try:
        batches = connection.execute(
            "SELECT * FROM batches WHERE manifest_key IS NULL OR completed_at IS NULL ORDER BY created_at"
        ).fetchall()

        pending = []
        for batch in batches:
            if batch["batch_format"] == "directory-zip":
                count = connection.execute(
                    "SELECT COUNT(*) FROM archives WHERE upload_batch = ? AND uploaded_at IS NOT NULL",
                    (batch["id"],),
                ).fetchone()[0]
                if count > 0 or batch["manifest_required"]:
                    pending.append(batch)
            else:
                count = connection.execute(
                    "SELECT COUNT(*) FROM files WHERE upload_batch = ? AND uploaded_at IS NOT NULL",
                    (batch["id"],),
                ).fetchone()[0]
                if count > 0:
                    pending.append(batch)

        print()
        if not pending:
            print("No batches need a manifest upload.")
            print()
            return

        print(f"{len(pending)} batch(es) need a manifest upload.")
        print()

        s3 = validated_s3_client(config, require_bucket=True)
        fixed = failed = 0

        for batch in pending:
            batch_id = batch["id"]
            if batch["batch_format"] == "directory-zip":
                manifest = build_directory_manifest(connection, config, batch)
                count = len(manifest["archive_units"])
            else:
                manifest = build_manifest_for_batch(connection, config, batch)
                count = len(manifest["entries"])

            manifest_bytes = json.dumps(manifest, indent=2, ensure_ascii=False).encode("utf-8")
            manifest_key = build_manifest_key(config, batch_id)
            save_local_manifest(batch_id, manifest_bytes)

            try:
                upload_manifest_object(s3, config, manifest_key, manifest_bytes)
                connection.execute(
                    "UPDATE batches SET manifest_key = ?, completed_at = ?, uploaded_count = ? WHERE id = ?",
                    (manifest_key, utc_now(), count, batch_id),
                )
                if batch["batch_format"] == "directory-zip":
                    set_metadata(connection, "manifested_empty_dirs",
                                 list_fingerprint(manifest["empty_directories"]))
                connection.commit()
                fixed += 1
                print(f"OK    {batch_id} -> s3://{config['bucket']}/{manifest_key}")
            except ArchiveAWSError as exc:
                failed += 1
                logger.error("RETRY_MANIFEST_FAILED batch=%s error=%s", batch_id, exc)
                print(f"FAIL  {batch_id}: {exc}")

        print()
        print(f"Manifests uploaded : {fixed}")
        print(f"Still failing      : {failed}")
        print()
    finally:
        connection.close()


# ---------------------------------------------------------------------------
# Catalogue references and display
# ---------------------------------------------------------------------------

def parse_ref(text: str) -> tuple[str, int]:
    match = REF_RE.match(str(text).strip())
    if not match:
        raise RuntimeError(
            f"Invalid catalogue reference {text!r}. Use A<id> (archive part), "
            "F<id> (file in an archive) or L<id>/<id> (legacy file)."
        )
    return (match.group(1).upper() or "L"), int(match.group(2))


def load_target(ref: str) -> dict:
    """Resolve A/F/L references to what must be restored/downloaded."""
    initialize_database()
    kind, number = parse_ref(ref)
    connection = db_connect()
    try:
        if kind == "L":
            row = connection.execute("SELECT * FROM files WHERE id = ?", (number,)).fetchone()
            if row is None:
                raise RuntimeError(
                    f"Legacy catalogue entry L{number} does not exist. Directory archives "
                    "are addressed as A<id>, files inside them as F<id> (see 'search')."
                )
            return {"kind": "L", "ref": f"L{number}", "row": row, "s3_key": row["s3_key"],
                    "sha256": row["sha256"], "size": row["size"],
                    "label": row["relative_path"], "files": [row]}

        if kind == "A":
            archive = connection.execute("SELECT * FROM archives WHERE id = ?", (number,)).fetchone()
            if archive is None:
                raise RuntimeError(f"Archive A{number} does not exist.")
            files = archive_members(connection, number)
        else:
            file_row = connection.execute("SELECT * FROM archive_files WHERE id = ?", (number,)).fetchone()
            if file_row is None:
                raise RuntimeError(f"File F{number} does not exist.")
            archive = connection.execute("SELECT * FROM archives WHERE id = ?",
                                         (file_row["archive_id"],)).fetchone()
            files = [file_row]

        if archive["s3_key"] is None or archive["archive_sha256"] is None:
            raise RuntimeError(
                f"Archive A{archive['id']} ({archive_label(archive)}) has not been uploaded "
                f"(status: {archive['status']})."
            )
        label = archive_label(archive) if kind == "A" else files[0]["relative_path"]
        return {"kind": kind, "ref": f"{kind}{number}", "row": archive, "archive": archive,
                "s3_key": archive["s3_key"], "sha256": archive["archive_sha256"],
                "size": archive["archive_size"], "label": label, "files": files}
    finally:
        connection.close()


def command_list(config: dict, limit: int = 100, files: bool = False,
                 legacy: bool = False, show_all: bool = False) -> None:
    initialize_database()
    connection = db_connect()
    try:
        print()
        if legacy:
            rows = connection.execute(
                "SELECT id, relative_path, size, status FROM files ORDER BY id LIMIT ?", (limit,)
            ).fetchall()
            if not rows:
                print("No legacy entries.")
                return
            print(f"{'REF':>8} {'SIZE':>12} {'STATUS':<10} PATH")
            print("-" * 90)
            for row in rows:
                print(f"{'L' + str(row['id']):>8} {human_size(row['size']):>12} "
                      f"{row['status']:<10} {row['relative_path']}")
            print()
            return

        if files:
            rows = connection.execute(
                f"""
                SELECT f.id, f.relative_path, f.size, a.status, a.currency, a.id AS aid
                FROM archive_files f JOIN archives a ON a.id = f.archive_id
                {'' if show_all else "WHERE a.currency = 'current'"}
                ORDER BY f.relative_path, f.id LIMIT ?
                """,
                (limit,),
            ).fetchall()
            if not rows:
                print("No archived files.")
                return
            print(f"{'REF':>8} {'SIZE':>12} {'STATUS':<10} {'CURRENCY':<8} {'ARCHIVE':>8} PATH")
            print("-" * 100)
            for row in rows:
                print(f"{'F' + str(row['id']):>8} {human_size(row['size']):>12} {row['status']:<10} "
                      f"{row['currency']:<8} {'A' + str(row['aid']):>8} {row['relative_path']}")
            print()
            return

        rows = connection.execute(
            f"""
            SELECT * FROM archives
            {'' if show_all else "WHERE currency = 'current'"}
            ORDER BY relative_directory, created_at, part_number LIMIT ?
            """,
            (limit,),
        ).fetchall()
        if not rows:
            print("No archive units." + ("" if show_all else " (Try 'list --all' or 'list --legacy'.)"))
        else:
            print(f"{'REF':>8} {'STATUS':<10} {'CURRENCY':<8} {'FILES':>6} "
                  f"{'ORIGINAL':>12} {'ZIP':>12} DIRECTORY")
            print("-" * 100)
            for row in rows:
                print(f"{'A' + str(row['id']):>8} {row['status']:<10} {row['currency']:<8} "
                      f"{row['file_count']:>6} {human_size(row['original_total_bytes']):>12} "
                      f"{human_size(row['archive_size']) if row['archive_size'] else '-':>12} "
                      f"{archive_label(row)}")

        legacy_count = connection.execute("SELECT COUNT(*) FROM files").fetchone()[0]
        if legacy_count:
            print()
            print(f"({legacy_count} legacy per-file entries: 'list --legacy')")
        print()
    finally:
        connection.close()


def command_search(config: dict, term: str) -> None:
    initialize_database()
    pattern = like_pattern(term)
    connection = db_connect()
    try:
        archives = connection.execute(
            "SELECT * FROM archives WHERE relative_directory LIKE ? ESCAPE '\\' "
            "ORDER BY relative_directory, created_at, part_number",
            (pattern,),
        ).fetchall()
        files = connection.execute(
            """
            SELECT f.*, a.currency, a.status AS archive_status
            FROM archive_files f JOIN archives a ON a.id = f.archive_id
            WHERE f.relative_path LIKE ? ESCAPE '\\'
            ORDER BY f.relative_path, f.id
            """,
            (pattern,),
        ).fetchall()
        legacy = connection.execute(
            "SELECT * FROM files WHERE relative_path LIKE ? ESCAPE '\\' ORDER BY relative_path",
            (pattern,),
        ).fetchall()

        print()
        if not (archives or files or legacy):
            print("No matches.")
            return

        if archives:
            print("Archive units:")
            for row in archives:
                print(f"  {'A' + str(row['id']):>8}  {row['status']:<10} {row['currency']:<8} "
                      f"{row['file_count']:>6} files  {archive_label(row)}")
            print()
        if files:
            print("Files inside directory archives:")
            for row in files:
                print(f"  {'F' + str(row['id']):>8}  {human_size(row['size']):>12}  "
                      f"{row['archive_status']:<10} {row['currency']:<8} "
                      f"A{row['archive_id']:<7} {row['relative_path']}")
            print()
        if legacy:
            print("Legacy per-file objects:")
            for row in legacy:
                print(f"  {'L' + str(row['id']):>8}  {human_size(row['size']):>12}  "
                      f"{row['status']:<10} {row['relative_path']}")
            print()
    finally:
        connection.close()


def _print_row(row, indent: str = "") -> None:
    for key in row.keys():
        print(f"{indent}{key:22}: {row[key]}")


def command_info(config: dict, ref: str) -> None:
    initialize_database()
    kind, number = parse_ref(ref)
    connection = db_connect()
    try:
        print()
        if kind == "L":
            row = connection.execute("SELECT * FROM files WHERE id = ?", (number,)).fetchone()
            if row is None:
                raise RuntimeError(f"Legacy catalogue entry L{number} does not exist.")
            print(f"Legacy per-file object L{number}  (object type: {OBJECT_TYPE_LEGACY})")
            print()
            _print_row(row)
            _print_file_history(connection, row["relative_path"])
            return

        if kind == "F":
            row = connection.execute("SELECT * FROM archive_files WHERE id = ?", (number,)).fetchone()
            if row is None:
                raise RuntimeError(f"File F{number} does not exist.")
            print(f"File F{number}")
            print()
            _print_row(row)
            number = row["archive_id"]
            print()
            print("Contained in:")

        archive = connection.execute("SELECT * FROM archives WHERE id = ?", (number,)).fetchone()
        if archive is None:
            raise RuntimeError(f"Archive A{number} does not exist.")
        print(f"Archive A{archive['id']}  (object type: {archive['object_type']})")
        print()
        _print_row(archive)

        if archive["s3_key"]:
            obj = connection.execute("SELECT * FROM archive_objects WHERE s3_key = ?",
                                     (archive["s3_key"],)).fetchone()
            if obj:
                print()
                print("S3 object:")
                _print_row(obj, "  ")
                shared = connection.execute(
                    "SELECT id, relative_directory FROM archives WHERE s3_key = ? AND id != ?",
                    (archive["s3_key"], archive["id"]),
                ).fetchall()
                if shared:
                    print("  shared with          : "
                          + ", ".join(f"A{r['id']} ({r['relative_directory'] or '(root)'})" for r in shared))

        siblings = connection.execute(
            "SELECT id, part_number, status FROM archives WHERE snapshot_id = ? ORDER BY part_number",
            (archive["snapshot_id"],),
        ).fetchall()
        if len(siblings) > 1:
            print()
            print("Parts of this directory version: "
                  + ", ".join(f"A{r['id']} (part {r['part_number']}, {r['status']})" for r in siblings))

        members = archive_members(connection, archive["id"])
        print()
        print(f"Files in this archive ({len(members)}):")
        for member in members:
            print(f"  {'F' + str(member['id']):>8}  {human_size(member['size']):>12}  "
                  f"{member['sha256'][:16]}  {member['relative_path']}")

        if kind == "F":
            _print_file_history(connection, row["relative_path"])
        print()
    finally:
        connection.close()


def _print_file_history(connection, relative_path: str) -> None:
    versions = connection.execute(
        """
        SELECT f.id, f.sha256, f.size, f.modified_time_iso, a.id AS aid, a.status, a.currency,
               a.uploaded_at, a.snapshot_id
        FROM archive_files f JOIN archives a ON a.id = f.archive_id
        WHERE f.relative_path = ? ORDER BY a.created_at, f.id
        """,
        (relative_path,),
    ).fetchall()
    legacy = connection.execute(
        "SELECT * FROM files WHERE relative_path = ? ORDER BY id", (relative_path,)
    ).fetchall()
    print()
    print(f"All archived versions of {relative_path}:")
    for v in versions:
        print(f"  F{v['id']:<7} in A{v['aid']:<6} {v['status']:<10} {v['currency']:<8} "
              f"{human_size(v['size']):>12}  {v['sha256'][:16]}  uploaded {v['uploaded_at'] or '-'}  "
              f"snapshot {v['snapshot_id'][:12]}")
    for v in legacy:
        print(f"  L{v['id']:<7} legacy    {v['status']:<10} {'':8} {human_size(v['size']):>12}  "
              f"{v['sha256'][:16]}  uploaded {v['uploaded_at'] or '-'}")
    if not versions and not legacy:
        print("  (none)")


def command_history(config: dict, path: str) -> None:
    """Show all versions of a directory and/or a file path."""
    initialize_database()
    target = normalize_directory_argument(path)
    connection = db_connect()
    try:
        snapshots = connection.execute(
            """
            SELECT snapshot_id, MIN(created_at) AS created, MAX(uploaded_at) AS uploaded,
                   MAX(currency) AS currency, MAX(part_count) AS parts, COUNT(*) AS n,
                   SUM(file_count) AS files, SUM(original_total_bytes) AS bytes,
                   GROUP_CONCAT(status) AS statuses, MIN(id) AS first_id
            FROM archives WHERE relative_directory = ?
            GROUP BY snapshot_id ORDER BY created
            """,
            (target,),
        ).fetchall()
        print()
        print(f"Directory versions of {target or '(root)'}:")
        if not snapshots:
            print("  (none)")
        for snap in snapshots:
            complete = snap["n"] == snap["parts"] and all(
                s in ARCHIVED_STATUSES for s in snap["statuses"].split(","))
            print(f"  snapshot {snap['snapshot_id'][:12]}  scanned {snap['created']}  "
                  f"{snap['currency']:<8} {'archived' if complete else 'NOT fully archived':<18} "
                  f"{snap['files']:>6} files {human_size(snap['bytes']):>12}  "
                  f"{snap['parts']} part(s)  first A{snap['first_id']}")
        if snapshots:
            print()
            print("Restore a specific version with:")
            print(f'    python archive.py restore-dir "{target}" --snapshot <first 8+ chars>')
        if target:
            _print_file_history(connection, target)
        print()
    finally:
        connection.close()


# ---------------------------------------------------------------------------
# Restore: remote state helpers (unchanged semantics)
# ---------------------------------------------------------------------------

def restored_copy_available(response: Optional[dict], now: Optional[dt.datetime] = None) -> bool:
    if not response:
        return False
    restore_header = response.get("Restore")
    if not restore_header:
        return False
    ongoing_request = re.search(r'ongoing-request="(true|false)"', restore_header)
    if not ongoing_request or ongoing_request.group(1) != "false":
        return False
    expiry_match = re.search(r'expiry-date="([^"]+)"', restore_header)
    if not expiry_match:
        return False
    try:
        expiry = email.utils.parsedate_to_datetime(expiry_match.group(1))
    except (TypeError, ValueError, OverflowError):
        return False
    if expiry.tzinfo is None:
        expiry = expiry.replace(tzinfo=dt.timezone.utc)
    if now is None:
        now = dt.datetime.now(dt.timezone.utc)
    return expiry > now


def restore_requirement(head: dict) -> str:
    """'archive' | 'intelligent-tiering' | 'none'"""
    storage_class = head.get("StorageClass", "STANDARD")
    if storage_class in ARCHIVAL_STORAGE_CLASSES:
        return "archive"
    if storage_class == "INTELLIGENT_TIERING" and head.get("ArchiveStatus"):
        return "intelligent-tiering"
    return "none"


def restore_in_progress(head: dict) -> bool:
    return 'ongoing-request="true"' in (head.get("Restore") or "")


def object_readable(head: dict) -> bool:
    requirement = restore_requirement(head)
    if requirement == "none":
        return True
    if requirement == "archive":
        return restored_copy_available(head)
    return False


def classify_remote(head: Optional[dict], requested_before: bool = False) -> str:
    """'missing' | 'ready' | 'in-progress' | 'expired' | 'needs-request'"""
    if head is None:
        return "missing"
    if object_readable(head):
        return "ready"
    if restore_in_progress(head):
        return "in-progress"
    if restore_requirement(head) == "archive" and (head.get("Restore") or requested_before):
        return "expired"
    return "needs-request"


STATE_LABELS = {
    "missing": "MISSING IN S3",
    "ready": "READY (restored copy available)",
    "in-progress": "RESTORE IN PROGRESS",
    "expired": "EXPIRED (restored copy gone; new request needed)",
    "needs-request": "NEEDS RESTORE REQUEST",
}


def submit_restore(s3, config: dict, key: str, head: dict, days: int, tier: str) -> str:
    """Returns 'submitted' or 'in-progress'."""
    request: dict = {"GlacierJobParameters": {"Tier": tier}}
    if restore_requirement(head) == "archive":
        request["Days"] = days
    try:
        s3.restore_object(Bucket=config["bucket"], Key=key, RestoreRequest=request)
        logger.info("RESTORE_REQUESTED key=%s tier=%s days=%s", key, tier, days)
        return "submitted"
    except ClientError as exc:
        if aws_error_code(exc) == "RestoreAlreadyInProgress":
            logger.info("RESTORE_ALREADY_IN_PROGRESS key=%s", key)
            return "in-progress"
        raise_aws_error("S3 restore request", exc)
    except BotoCoreError as exc:
        raise_aws_error("S3 restore request", exc)
    return "submitted"


def note_restore_request(connection, key: str, days: int, tier: str) -> None:
    connection.execute(
        "UPDATE archive_objects SET restore_requested_at = ?, restore_tier = ?, restore_days = ? "
        "WHERE s3_key = ?",
        (utc_now(), tier, days, key),
    )
    connection.commit()


def object_restore_requested(connection, key: str) -> bool:
    row = connection.execute(
        "SELECT restore_requested_at FROM archive_objects WHERE s3_key = ?", (key,)
    ).fetchone()
    return bool(row and row["restore_requested_at"])


def resolve_output_directory(output: Optional[str]) -> pathlib.Path:
    if output:
        return pathlib.Path(output).expanduser().resolve()
    return (pathlib.Path.cwd() / "restored").resolve()


def safe_destination(base: pathlib.Path, relative_path: str) -> pathlib.Path:
    """
    Map a catalogue path to <base>/<relative_path>, refusing anything that
    could escape base (absolute, '..', drive letters, symlinked parents...).
    """
    if not is_safe_relative_path(relative_path):
        raise RuntimeError(f"Refusing unsafe path: {relative_path!r}")
    if os.name == "nt" and ":" in relative_path:
        raise RuntimeError(f"Refusing path containing ':' on Windows: {relative_path!r}")
    destination = base / pathlib.PurePosixPath(relative_path)
    if not destination.resolve().is_relative_to(base):
        raise RuntimeError(f"Refusing destination outside output directory: {destination}")
    return destination


def destination_for(row, output: Optional[str]) -> pathlib.Path:
    """--output is always a DIRECTORY; the file goes to <output>/<relative_path>."""
    return safe_destination(resolve_output_directory(output), row["relative_path"])


def require_s3_key(s3, config: dict, key: str) -> dict:
    head = s3_head(s3, config["bucket"], key)
    if head is None:
        raise RuntimeError(f"Object does not exist in S3: {key}")
    return head


# ---------------------------------------------------------------------------
# Restore: local cache and extraction
# ---------------------------------------------------------------------------

def cached_archive_file(config: dict, sha256: str) -> pathlib.Path:
    return cache_directory(config) / "objects" / f"{sha256}.zip"


def cached_archive_path(config: dict, sha256: str, size: int) -> Optional[pathlib.Path]:
    """Return the cached ZIP only if it was verified and is unchanged since."""
    path = cached_archive_file(config, sha256)
    marker = path.with_name(path.name + ".verified")
    try:
        st = path.stat()
        info = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if (
        isinstance(info, dict)
        and info.get("sha256") == sha256
        and info.get("size") == size == st.st_size
        and info.get("mtime_ns") == st.st_mtime_ns
    ):
        return path
    return None


def ensure_cached_archive(s3, config: dict, key: str, sha256: str, size: int) -> pathlib.Path:
    """Download a ZIP into the cache and verify its SHA-256 (or reuse it)."""
    existing = cached_archive_path(config, sha256, size)
    if existing is not None:
        return existing

    path = cached_archive_file(config, sha256)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{sha256}.{uuid.uuid4().hex[:8]}.part")

    logger.info("ARCHIVE_DOWNLOAD_STARTED key=%s size=%d", key, size)
    try:
        s3.download_file(config["bucket"], key, str(temporary))
        digest, actual = sha256_file(temporary)
        if actual != size or digest != sha256:
            logger.error("ARCHIVE_VERIFY_FAILED key=%s expected=%s actual=%s size=%d/%d",
                         key, sha256, digest, actual, size)
            raise IntegrityError(
                f"CRITICAL: downloaded archive {key} does not match the catalogue "
                f"(SHA-256/size). It was discarded; nothing was extracted."
            )
        os.replace(temporary, path)
        st = path.stat()
        path.with_name(path.name + ".verified").write_text(
            json.dumps({"sha256": sha256, "size": size, "mtime_ns": st.st_mtime_ns,
                        "key": key, "verified_at": utc_now()}),
            encoding="utf-8",
        )
    finally:
        temporary.unlink(missing_ok=True)

    logger.info("ARCHIVE_DOWNLOAD_VERIFIED key=%s sha256=%s", key, sha256)
    return path


def destination_verified(destination: pathlib.Path, sha256: str, size: int) -> bool:
    try:
        if destination.is_symlink() or not destination.is_file():
            return False
        if destination.stat().st_size != size:
            return False
        return sha256_file(destination)[0] == sha256
    except OSError:
        return False


def all_destinations_verified(files, base: pathlib.Path) -> bool:
    for f in files:
        try:
            destination = safe_destination(base, f["relative_path"])
        except RuntimeError:
            return False
        if not destination_verified(destination, f["sha256"], f["size"]):
            return False
    return True


def file_mtime_ns(row) -> int:
    value = row_value(row, "modified_time_ns")
    if isinstance(value, int):
        return value
    return int(float(row["modified_time"]) * 1_000_000_000)


def extract_members(zip_path: pathlib.Path, files, base: pathlib.Path, overwrite: bool) -> dict:
    """
    Safely extract catalogued members of a verified ZIP.

    - Only members listed in the catalogue are extracted, by exact name.
    - Every destination is validated against path traversal.
    - Each file is streamed to a temporary file, SHA-256 verified, then
      atomically moved into place. Nothing unverified reaches its final path.
    - Existing identical files are left alone; different ones require
      --overwrite.
    """
    result = {"written": 0, "already": 0, "errors": []}
    with zipfile.ZipFile(zip_path) as zf:
        for f in files:
            relative = f["relative_path"]
            try:
                destination = safe_destination(base, relative)

                if destination.exists() or destination.is_symlink():
                    if destination.is_symlink() or not destination.is_file():
                        raise RuntimeError(f"destination exists and is not a regular file: {destination}")
                    if destination_verified(destination, f["sha256"], f["size"]):
                        result["already"] += 1
                        continue
                    if not overwrite:
                        raise RuntimeError(
                            f"destination exists with different content: {destination}. "
                            "Use --overwrite to replace it, or choose another --output directory."
                        )

                member = f["zip_member_path"]
                if not is_safe_relative_path(member):
                    raise IntegrityError(f"unsafe ZIP member name {member!r}")
                try:
                    info = zf.getinfo(member)
                except KeyError:
                    raise IntegrityError(f"member {member!r} is missing from the ZIP")
                if info.file_size != f["size"]:
                    raise IntegrityError(f"member {member!r} has size {info.file_size}, "
                                         f"catalogue says {f['size']}")

                destination.parent.mkdir(parents=True, exist_ok=True)
                safe_destination(base, relative)   # re-check now that parents exist

                temporary = destination.parent / f".{destination.name}.{uuid.uuid4().hex[:8]}.part"
                try:
                    digest = hashlib.sha256()
                    written = 0
                    with zf.open(info) as source, open(temporary, "xb") as out:
                        while True:
                            chunk = source.read(DEFAULT_CHUNK_SIZE)
                            if not chunk:
                                break
                            written += len(chunk)
                            if written > f["size"]:
                                raise IntegrityError("member is larger than the catalogue size")
                            digest.update(chunk)
                            out.write(chunk)
                    if written != f["size"] or digest.hexdigest() != f["sha256"]:
                        raise IntegrityError(
                            f"CRITICAL: extracted {relative} does not match its catalogue "
                            "SHA-256; it was not written."
                        )
                    os.replace(temporary, destination)
                finally:
                    temporary.unlink(missing_ok=True)

                mtime = file_mtime_ns(f)
                try:
                    os.utime(destination, ns=(mtime, mtime))
                except (OSError, OverflowError, ValueError) as exc:
                    logger.warning("Could not set mtime on %s: %s", destination, exc)

                result["written"] += 1
                logger.info("FILE_RESTORED_VERIFIED path=%s sha256=%s", relative, f["sha256"])

            except (OSError, RuntimeError, zipfile.BadZipFile, zlib.error) as exc:
                result["errors"].append(f"{relative}: {exc}")
                logger.error("FILE_RESTORE_FAILED path=%s error=%s", relative, exc)
    return result


def download_legacy_object(s3, config: dict, row, destination: pathlib.Path, overwrite: bool) -> str:
    """Download one legacy per-file object with SHA-256 verification."""
    if destination.exists() or destination.is_symlink():
        if destination.is_symlink() or not destination.is_file():
            raise RuntimeError(f"Destination exists and is not a file: {destination}")
        existing_hash, existing_size = sha256_file(destination)
        if existing_hash == row["sha256"] and existing_size == row["size"]:
            return "already"
        if not overwrite:
            raise RuntimeError(
                f"Destination exists with different content: {destination}. Use --overwrite "
                "to replace it, or choose another --output directory."
            )

    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.parent / f".{destination.name}.{uuid.uuid4().hex[:8]}.part"
    try:
        s3.download_file(config["bucket"], row["s3_key"], str(temporary))
        digest, size = sha256_file(temporary)
        if size != row["size"]:
            raise IntegrityError("CRITICAL: downloaded file size does not match the catalogue! "
                                 "Nothing was written to the destination.")
        if digest != row["sha256"]:
            raise IntegrityError("CRITICAL: downloaded file SHA-256 does not match the catalogue! "
                                 "Nothing was written to the destination.")
        os.replace(temporary, destination)
    finally:
        if temporary.exists():
            try:
                temporary.unlink()
            except OSError as exc:
                logger.warning("Could not remove temporary file %s: %s", temporary, exc)
    try:
        os.utime(destination, (row["modified_time"], row["modified_time"]))
    except (OSError, OverflowError, ValueError):
        pass
    return "written"


# ---------------------------------------------------------------------------
# Restore: single-reference commands (A / F / legacy L)
# ---------------------------------------------------------------------------

def _resolve_days_tier(config: dict, days: Optional[int], tier: Optional[str]) -> tuple[int, str]:
    if days is None:
        days = config["restore"]["default_days"]
    days = validate_restore_days(days)
    tier = validate_restore_tier(tier if tier is not None else config["restore"]["default_tier"])
    return days, tier


def command_restore(config: dict, ref: str, output: Optional[str], days: Optional[int],
                    tier: Optional[str], dry_run: bool = False) -> None:
    target = load_target(ref)
    days, tier = _resolve_days_tier(config, days, tier)
    base = resolve_output_directory(output)

    print()
    print("Restore request")
    print("---------------")
    print()
    print(f"Reference: {target['ref']}")
    print(f"Item     : {target['label']}")
    if target["kind"] == "L":
        print(f"Type     : legacy per-file object")
        print(f"Size     : {human_size(target['size'])}")
        print(f"SHA-256  : {target['sha256']}")
    else:
        print(f"Type     : directory ZIP ({len(target['files'])} file(s) to extract)")
        print(f"ZIP size : {human_size(target['size'])}")
        print(f"ZIP SHA  : {target['sha256']}")
    print(f"S3 key   : {target['s3_key']}")
    print(f"Tier     : {tier}")
    print(f"Days     : {days}")
    print(f"Download : {base}")
    print()

    if dry_run:
        print("DRY RUN: no restore request will be sent.")
        return

    output_hint = f' --output "{output}"' if output else ""

    if target["kind"] != "L" and cached_archive_path(config, target["sha256"], target["size"]):
        print("A verified copy of this ZIP is already in the local cache; no restore is needed.")
        print(f"    python archive.py download {target['ref']}{output_hint}")
        print()
        return

    s3 = validated_s3_client(config)
    head = require_s3_key(s3, config, target["s3_key"])
    storage_class = head.get("StorageClass", "STANDARD")

    if restore_requirement(head) == "none":
        print(f"Object is in {storage_class}; no restore is needed.")
        print()
        print("Download it directly:")
        print()
        print(f"    python archive.py download {target['ref']}{output_hint}")
        print()
        return

    if head.get("Restore"):
        print(f"Existing restore status: {head['Restore']}")
        if restore_in_progress(head):
            print("A restore request is already running.")
            return
        if object_readable(head):
            print("The temporary restored copy is available now:")
            print()
            print(f"    python archive.py download {target['ref']}{output_hint}")
            print()
            return

    result = submit_restore(s3, config, target["s3_key"], head, days, tier)
    if target["kind"] != "L":
        connection = db_connect()
        try:
            note_restore_request(connection, target["s3_key"], days, tier)
        finally:
            connection.close()

    print()
    if result == "in-progress":
        print("A restore is already in progress.")
    else:
        print("Restore request submitted.")
        print()
        print(f"The object remains in {storage_class}; AWS creates a temporary restored copy.")
    print()
    print("Check progress with:")
    print()
    print(f"    python archive.py restore-status {target['ref']}")
    print()
    print("When ready, download with:")
    print()
    print(f"    python archive.py download {target['ref']}{output_hint}")
    print()


def command_restore_status(config: dict, ref: str) -> None:
    target = load_target(ref)
    print()
    print(f"Item          : {target['label']} ({target['ref']})")
    if target["kind"] != "L" and cached_archive_path(config, target["sha256"], target["size"]):
        print("Local cache   : verified copy present (download needs no S3 access)")

    s3 = validated_s3_client(config)
    head = s3_head(s3, config["bucket"], target["s3_key"])
    if not head:
        print("Object does not exist in S3.")
        print()
        return

    requirement = restore_requirement(head)
    print(f"Storage class : {head.get('StorageClass', 'STANDARD')}")
    if head.get("ArchiveStatus"):
        print(f"Archive status: {head['ArchiveStatus']}")
    print(f"Needs restore : {'no' if requirement == 'none' else 'yes'}")
    print(f"Restore       : {head.get('Restore', 'not restored')}")
    print(f"Downloadable  : {'yes' if object_readable(head) else 'no'}")
    print()


def command_download_restored(config: dict, ref: str, output: Optional[str],
                              overwrite: bool = False) -> None:
    target = load_target(ref)
    base = resolve_output_directory(output)

    if target["kind"] == "L":
        row = target["row"]
        destination = destination_for(row, output)
        s3 = validated_s3_client(config)
        head = require_s3_key(s3, config, row["s3_key"])
        if not object_readable(head):
            _print_not_readable(head, target["ref"])
            return
        print()
        print(f"Downloading to: {destination}")
        outcome = download_legacy_object(s3, config, row, destination, overwrite)
        if outcome == "already":
            print(f"Already present and verified: {destination}")
        else:
            print("SHA-256 verified. Download complete.")
        print()
        return

    if all_destinations_verified(target["files"], base):
        print()
        print(f"Already present and verified under: {base}")
        print()
        return

    cached = cached_archive_path(config, target["sha256"], target["size"])
    if cached is None:
        s3 = validated_s3_client(config)
        head = require_s3_key(s3, config, target["s3_key"])
        if not object_readable(head):
            _print_not_readable(head, target["ref"])
            return
        print()
        print(f"Downloading archive {target['s3_key']} ({human_size(target['size'])})...")
        cached = ensure_cached_archive(s3, config, target["s3_key"], target["sha256"], target["size"])
        print("Archive SHA-256 verified.")

    result = extract_members(cached, target["files"], base, overwrite)
    print()
    print(f"Output directory     : {base}")
    print(f"Files written+verified: {result['written']}")
    print(f"Already present       : {result['already']}")
    print(f"Errors                : {len(result['errors'])}")
    for error in result["errors"][:20]:
        print(f"  ERROR: {error}")
    print()
    if result["errors"]:
        raise RuntimeError("Some files could not be restored (see above and archive.log).")


def _print_not_readable(head: dict, ref: str) -> None:
    if restore_in_progress(head):
        print("Restore is still in progress. Try again later.")
    elif restore_requirement(head) == "intelligent-tiering":
        print(f"Object is in an Intelligent-Tiering archive tier. Run: python archive.py restore {ref}")
    else:
        print("Restore not available: the temporary restored copy is missing or has expired. "
              f"Run: python archive.py restore {ref}")


def command_test_restore(config: dict, ref: str, dry_run: bool = False) -> None:
    """Test the restore path with a real, short-lived (1 day) restore request."""
    target = load_target(ref)
    print()
    print("Restore test")
    print("------------")
    print()
    print(f"Item: {target['label']} ({target['ref']}, {target['s3_key']})")
    print("This performs a REAL AWS restore request (1 day).")
    print("Archival restores are asynchronous and can take hours.")
    print()
    if dry_run:
        print("DRY RUN: no AWS restore request will be sent.")
        return

    s3 = validated_s3_client(config)
    head = require_s3_key(s3, config, target["s3_key"])
    if restore_requirement(head) == "none":
        print(f"Object is in {head.get('StorageClass', 'STANDARD')}; no restore is needed. "
              "Test a download instead:")
        print()
        print(f"    python archive.py download {target['ref']}")
        print()
        return
    if head.get("Restore"):
        print("Existing restore status:")
        print(head["Restore"])
        print()
        return

    result = submit_restore(s3, config, target["s3_key"], head, 1, config["restore"]["default_tier"])
    if target["kind"] != "L":
        connection = db_connect()
        try:
            note_restore_request(connection, target["s3_key"], 1, config["restore"]["default_tier"])
        finally:
            connection.close()
    print()
    print("A restore is already in progress." if result == "in-progress"
          else "Test restore request submitted successfully.")
    print()
    print("Use:")
    print()
    print(f"    python archive.py restore-status {target['ref']}")
    print()


# ---------------------------------------------------------------------------
# Restore: directories and the complete tree
# ---------------------------------------------------------------------------

def snapshot_complete(parts: list) -> bool:
    if not parts:
        return False
    count = parts[0]["part_count"]
    return (
        len(parts) == count
        and {p["part_number"] for p in parts} == set(range(1, count + 1))
        and all(p["status"] in ARCHIVED_STATUSES and p["s3_key"] and p["archive_sha256"]
                for p in parts)
    )


def _empty_plan(directory: str) -> dict:
    return {"directory": directory, "zip_objects": {}, "legacy_files": [],
            "empty_dirs": [], "warnings": [], "unarchived": []}


def _add_archives_to_plan(connection, plan: dict, rows: list) -> None:
    for row in rows:
        item = plan["zip_objects"].setdefault(row["s3_key"], {
            "s3_key": row["s3_key"], "sha256": row["archive_sha256"],
            "size": row["archive_size"], "archives": [], "files": [],
        })
        item["archives"].append(row)
        item["files"].extend(archive_members(connection, row["id"]))
    for item in plan["zip_objects"].values():
        labels = sorted({archive_label(a) for a in item["archives"]})
        item["label"] = labels[0] + (f" (+{len(labels) - 1} more)" if len(labels) > 1 else "")


def plan_directory_restore(connection, directory: str, include_missing: bool = False) -> dict:
    """
    Decide what must be restored to rebuild <directory> and everything below:

    - per directory: the current snapshot if fully archived; otherwise the
      newest fully archived earlier snapshot (with a warning);
    - legacy per-file objects for directories without a chosen ZIP snapshot;
    - recorded empty directories.
    """
    plan = _empty_plan(directory)
    rows = connection.execute(
        """
        SELECT * FROM archives
        WHERE object_type = ?
          AND (? = '' OR relative_directory = ? OR substr(relative_directory, 1, ?) = ?)
        ORDER BY relative_directory, created_at, part_number
        """,
        (OBJECT_TYPE_ZIP, directory, directory, len(directory) + 1, directory + "/"),
    ).fetchall()

    by_dir: dict[str, list] = collections.defaultdict(list)
    for row in rows:
        by_dir[row["relative_directory"]].append(row)

    chosen: list = []
    for rel_dir, dir_rows in sorted(by_dir.items()):
        snapshots: dict[str, list] = collections.defaultdict(list)
        for row in dir_rows:
            snapshots[row["snapshot_id"]].append(row)
        ordered = sorted(snapshots.values(),
                         key=lambda parts: (parts[0]["created_at"], max(p["id"] for p in parts)),
                         reverse=True)
        current = [s for s in ordered if s[0]["currency"] == "current"]
        missing = [s for s in ordered if s[0]["currency"] == "missing"]
        complete = [s for s in ordered if snapshot_complete(s)]

        pick = None
        if current:
            if snapshot_complete(current[0]):
                pick = current[0]
            elif complete:
                pick = complete[0]
                plan["warnings"].append(
                    f"{rel_dir or '(root)'}: current contents are not fully uploaded yet; "
                    f"restoring the version scanned {pick[0]['created_at']}"
                )
            else:
                plan["unarchived"].append(rel_dir)
        elif include_missing and missing:
            pick = complete[0] if complete else None
            if pick is None:
                plan["unarchived"].append(rel_dir)
        if pick:
            chosen.extend(pick)

    chosen_dirs = {row["relative_directory"] for row in chosen}
    _add_archives_to_plan(connection, plan, chosen)

    statuses = ["uploaded", "recovered"] + (["missing"] if include_missing else [])
    legacy_rows = connection.execute(
        f"""
        SELECT * FROM files
        WHERE uploaded_at IS NOT NULL AND status IN ({','.join('?' * len(statuses))})
          AND (? = '' OR substr(relative_path, 1, ?) = ?)
        ORDER BY relative_path, uploaded_at, id
        """,
        (*statuses, directory, len(directory) + 1, directory + "/"),
    ).fetchall()
    latest: dict[str, sqlite3.Row] = {}
    for row in legacy_rows:
        if parent_directory(row["relative_path"]) in chosen_dirs:
            continue
        latest[row["relative_path"]] = row   # ordered by uploaded_at: last wins
    plan["legacy_files"] = [latest[k] for k in sorted(latest)]

    legacy_dirs = {parent_directory(p) for p in latest}
    for rel_dir in list(plan["unarchived"]):
        if rel_dir in legacy_dirs:
            plan["unarchived"].remove(rel_dir)
            plan["warnings"].append(
                f"{rel_dir or '(root)'}: current contents not uploaded as ZIP yet; "
                "restoring legacy per-file objects instead"
            )

    currencies = ["current"] + (["missing"] if include_missing else [])
    plan["empty_dirs"] = [
        row["relative_path"] for row in connection.execute(
            f"""
            SELECT relative_path FROM empty_directories
            WHERE currency IN ({','.join('?' * len(currencies))})
              AND (? = '' OR relative_path = ? OR substr(relative_path, 1, ?) = ?)
            ORDER BY relative_path
            """,
            (*currencies, directory, directory, len(directory) + 1, directory + "/"),
        )
    ]
    return plan


def plan_snapshot_restore(connection, snapshot_prefix: str, directory: str) -> dict:
    prefix = snapshot_prefix.strip().lower()
    if not re.fullmatch(r"[0-9a-f]{6,32}", prefix):
        raise RuntimeError("--snapshot must be at least 6 hex characters of a snapshot id "
                           "(see 'history').")
    rows = connection.execute(
        "SELECT * FROM archives WHERE substr(snapshot_id, 1, ?) = ? ORDER BY part_number",
        (len(prefix), prefix),
    ).fetchall()
    ids = {row["snapshot_id"] for row in rows}
    if not ids:
        raise RuntimeError(f"No snapshot starts with {prefix!r}.")
    if len(ids) > 1:
        raise RuntimeError(f"Snapshot prefix {prefix!r} is ambiguous; use more characters.")
    if directory and rows[0]["relative_directory"] != directory:
        raise RuntimeError(f"Snapshot {prefix} belongs to {rows[0]['relative_directory'] or '(root)'}, "
                           f"not {directory}.")
    if not snapshot_complete(rows):
        raise RuntimeError(f"Snapshot {prefix} is not fully archived and cannot be restored.")
    plan = _empty_plan(rows[0]["relative_directory"])
    _add_archives_to_plan(connection, plan, rows)
    return plan


def execute_restore_plan(config: dict, plan: dict, base: pathlib.Path, days: int, tier: str,
                         dry_run: bool, overwrite: bool, status_only: bool) -> collections.Counter:
    """
    Idempotent restore step. For each required object:
      already restored+verified locally -> skip
      verified ZIP in cache             -> extract
      S3 copy readable                  -> download, verify, extract
      in progress                       -> report
      not requested / expired           -> submit restore request
    """
    counts: collections.Counter = collections.Counter()
    holder: dict = {}

    def s3():
        if "client" not in holder:
            holder["client"] = validated_s3_client(config)
        return holder["client"]

    items = [("zip", key, item) for key, item in sorted(plan["zip_objects"].items())]
    items += [("legacy", row["s3_key"], row) for row in plan["legacy_files"]]

    connection = db_connect()
    try:
        for index, (kind, key, item) in enumerate(items, 1):
            prefix = f"[{index}/{len(items)}]"
            counts["objects"] += 1
            if kind == "zip":
                files, sha256, size, label = item["files"], item["sha256"], item["size"], item["label"]
            else:
                files, sha256, size, label = [item], item["sha256"], item["size"], item["relative_path"]

            try:
                if all_destinations_verified(files, base):
                    counts["done"] += 1
                    print(f"{prefix} DONE (already restored and verified) {label}")
                    continue

                if kind == "zip":
                    cached = cached_archive_path(config, sha256, size)
                    if cached is not None:
                        counts["cached"] += 1
                        if status_only:
                            print(f"{prefix} CACHED (verified local copy, ready to extract) {label}")
                        elif dry_run:
                            print(f"{prefix} WOULD EXTRACT from cache {label}")
                        else:
                            _extract_and_count(cached, files, base, overwrite, counts, prefix, label)
                        continue

                head = s3_head(s3(), config["bucket"], key)
                state = classify_remote(head, kind == "zip" and object_restore_requested(connection, key))
                counts[state] += 1

                if status_only:
                    print(f"{prefix} {STATE_LABELS[state]}  {label}")
                    continue

                if state == "missing":
                    counts["errors"] += 1
                    print(f"{prefix} ERROR: object missing in S3: {key}  ({label})")
                elif state == "ready":
                    if dry_run:
                        print(f"{prefix} WOULD DOWNLOAD {human_size(size)} {label}")
                    elif kind == "zip":
                        print(f"{prefix} DOWNLOADING {human_size(size)} {label}")
                        path = ensure_cached_archive(s3(), config, key, sha256, size)
                        counts["downloaded"] += 1
                        _extract_and_count(path, files, base, overwrite, counts, prefix, label)
                    else:
                        destination = safe_destination(base, item["relative_path"])
                        outcome = download_legacy_object(s3(), config, item, destination, overwrite)
                        counts["written_files" if outcome == "written" else "already_files"] += 1
                        print(f"{prefix} RESTORED (legacy, verified) {label}")
                elif state in ("needs-request", "expired"):
                    if dry_run:
                        print(f"{prefix} WOULD REQUEST RESTORE ({tier}, {days} days) {label}")
                    else:
                        result = submit_restore(s3(), config, key, head, days, tier)
                        if kind == "zip":
                            note_restore_request(connection, key, days, tier)
                        counts["requested" if result == "submitted" else "already-in-progress"] += 1
                        print(f"{prefix} RESTORE {'REQUESTED' if result == 'submitted' else 'ALREADY IN PROGRESS'} {label}")
                else:
                    print(f"{prefix} RESTORE IN PROGRESS {label}")

            except (BotoCoreError, ClientError, ArchiveAWSError) as exc:
                counts["errors"] += 1
                message = catalogue_error_message("S3 restore", exc)
                logger.warning("RESTORE_STEP_FAILED key=%s error=%s", key, message)
                print(f"{prefix} ERROR {label}: {message}")
            except Exception as exc:
                counts["errors"] += 1
                logger.exception("RESTORE_STEP_FAILED key=%s", key)
                print(f"{prefix} ERROR {label}: {exc}")

        if not status_only:
            for rel_dir in plan["empty_dirs"]:
                try:
                    destination = safe_destination(base, rel_dir)
                    if dry_run:
                        counts["empty_dirs"] += 1
                        continue
                    destination.mkdir(parents=True, exist_ok=True)
                    counts["empty_dirs"] += 1
                except (OSError, RuntimeError) as exc:
                    counts["errors"] += 1
                    print(f"ERROR creating empty directory {rel_dir}: {exc}")
    finally:
        connection.close()
    return counts


def _extract_and_count(path, files, base, overwrite, counts, prefix, label) -> None:
    result = extract_members(path, files, base, overwrite)
    counts["written_files"] += result["written"]
    counts["already_files"] += result["already"]
    counts["errors"] += len(result["errors"])
    if result["errors"]:
        print(f"{prefix} EXTRACTED WITH ERRORS {label}")
        for error in result["errors"][:10]:
            print(f"      ERROR: {error}")
    else:
        print(f"{prefix} EXTRACTED+VERIFIED {result['written']} file(s) "
              f"({result['already']} already present) {label}")


def command_restore_dir(config: dict, directory: Optional[str], output: Optional[str],
                        days: Optional[int], tier: Optional[str], dry_run: bool = False,
                        overwrite: bool = False, snapshot: Optional[str] = None,
                        include_missing: bool = False, status_only: bool = False) -> int:
    initialize_database()
    directory = normalize_directory_argument(directory)
    days, tier = _resolve_days_tier(config, days, tier)
    base = resolve_output_directory(output)

    connection = db_connect()
    try:
        if snapshot:
            plan = plan_snapshot_restore(connection, snapshot, directory)
        else:
            plan = plan_directory_restore(connection, directory, include_missing)
    finally:
        connection.close()

    file_count = sum(len(i["files"]) for i in plan["zip_objects"].values()) + len(plan["legacy_files"])
    if not plan["zip_objects"] and not plan["legacy_files"] and not plan["empty_dirs"]:
        print()
        print(f"Nothing archived under {directory or '(source root)'}.")
        for rel_dir in plan["unarchived"]:
            print(f"  NOT ARCHIVED: {rel_dir or '(root)'} (run 'upload')")
        if not include_missing:
            print("Deleted directories are only restored with --include-missing "
                  "(see also 'history').")
        print()
        return 1

    print()
    print("Directory restore" + (" status" if status_only else ""))
    print("-----------------")
    print()
    print(f"Directory     : {plan['directory'] or '(complete source tree)'}")
    print(f"Output        : {base}")
    print(f"ZIP objects   : {len(plan['zip_objects'])}")
    print(f"Legacy objects: {len(plan['legacy_files'])}")
    print(f"Files         : {file_count}")
    print(f"Empty dirs    : {len(plan['empty_dirs'])}")
    if not status_only:
        print(f"Tier / days   : {tier} / {days}")
    print()
    for warning in plan["warnings"]:
        print(f"WARNING: {warning}")
    for rel_dir in plan["unarchived"]:
        print(f"WARNING: {rel_dir or '(root)'} has no fully archived version; it is skipped.")
    if plan["warnings"] or plan["unarchived"]:
        print()
    if dry_run:
        print("DRY RUN: no restore requests, downloads or file writes.")
        print()
    if not status_only and not dry_run:
        base.mkdir(parents=True, exist_ok=True)

    logger.info("RESTORE_DIR dir=%r output=%s status_only=%s dry_run=%s objects=%d",
                plan["directory"], base, status_only, dry_run,
                len(plan["zip_objects"]) + len(plan["legacy_files"]))

    counts = execute_restore_plan(config, plan, base, days, tier, dry_run, overwrite, status_only)

    lines = [
        ("Required S3 objects", counts["objects"]),
        ("Already restored + verified", counts["done"]),
        ("Verified in local cache", counts["cached"]),
        ("Ready for download", counts["ready"]),
        ("Restore in progress", counts["in-progress"]),
        ("Needed a restore request", counts["needs-request"]),
        ("Restored copy expired", counts["expired"]),
        ("Missing in S3", counts["missing"]),
    ]
    if not status_only:
        lines += [
            ("Restore requests submitted", counts["requested"]),
            ("ZIPs downloaded + verified", counts["downloaded"]),
            ("Files written + verified", counts["written_files"]),
            ("Files already present", counts["already_files"]),
            ("Empty directories", counts["empty_dirs"]),
        ]
    lines.append(("Errors", counts["errors"]))

    print()
    for name, value in lines:
        print(f"{name:<28}: {value}")
    print()

    waiting = counts["in-progress"] + counts["needs-request"] + counts["expired"]
    if status_only:
        if counts["ready"] + counts["cached"] + counts["needs-request"] + counts["expired"]:
            print("Run 'restore-dir' (same directory) to request/download/extract.")
    elif dry_run:
        pass
    elif waiting:
        print("Glacier restores are pending (Deep Archive: Standard typically within 12 h, "
              "Bulk within 48 h).")
        print("Run the SAME command again later; completed work is skipped.")
    elif counts["errors"]:
        print("Some items failed (see above and archive.log).")
    else:
        print("Restore complete. All files were verified against their SHA-256.")
    print()
    return 1 if counts["errors"] else 0


def command_restore_all(config: dict, output: Optional[str], days: Optional[int],
                        tier: Optional[str], dry_run: bool, overwrite: bool,
                        include_missing: bool) -> int:
    return command_restore_dir(config, "", output, days, tier, dry_run, overwrite,
                               None, include_missing, False)


# ---------------------------------------------------------------------------
# Verify
# ---------------------------------------------------------------------------

def _record_legacy(connection, row, ok: bool, message: Optional[str],
                   s3_checksum: Optional[str] = None) -> None:
    """stale/missing legacy rows keep their status; only error text changes."""
    keep_status = row["status"] in ("stale", "missing", "superseded")
    if ok:
        if keep_status:
            connection.execute(
                "UPDATE files SET error = NULL, s3_checksum = COALESCE(?, s3_checksum) WHERE id = ?",
                (s3_checksum, row["id"]))
        else:
            connection.execute(
                "UPDATE files SET status = 'uploaded', error = NULL, "
                "s3_checksum = COALESCE(?, s3_checksum) WHERE id = ?",
                (s3_checksum, row["id"]))
    else:
        if keep_status:
            connection.execute("UPDATE files SET error = ? WHERE id = ?", (message, row["id"]))
        else:
            connection.execute("UPDATE files SET status = 'error', error = ? WHERE id = ?",
                               (message, row["id"]))
    connection.commit()


def _record_object(connection, key: str, ok: bool, message: Optional[str],
                   s3_checksum: Optional[str] = None, full: bool = False) -> None:
    """Persist a ZIP-object verification result (currency is never touched)."""
    now = utc_now()
    if ok:
        connection.execute(
            """
            UPDATE archive_objects
            SET status = 'uploaded', error = NULL, verified_at = ?,
                s3_checksum = COALESCE(?, s3_checksum),
                full_verified_at = CASE WHEN ? THEN ? ELSE full_verified_at END
            WHERE s3_key = ?
            """,
            (now, s3_checksum, 1 if full else 0, now, key))
        connection.execute(
            """
            UPDATE archives SET status = 'uploaded', error = NULL,
                   s3_checksum = COALESCE(?, s3_checksum)
            WHERE s3_key = ? AND uploaded_at IS NOT NULL
              AND status IN ('uploaded', 'recovered', 'error')
            """,
            (s3_checksum, key))
    else:
        connection.execute("UPDATE archive_objects SET status = 'error', error = ? WHERE s3_key = ?",
                           (message, key))
        connection.execute(
            "UPDATE archives SET status = 'error', error = ? WHERE s3_key = ? AND uploaded_at IS NOT NULL",
            (message, key))
    connection.commit()


def _object_label(connection, key: str) -> str:
    row = connection.execute("SELECT * FROM archives WHERE s3_key = ? ORDER BY id LIMIT 1",
                             (key,)).fetchone()
    return f"A{row['id']} {archive_label(row)}" if row else key


def _object_members(connection, key: str) -> list:
    rows = connection.execute(
        """
        SELECT f.* FROM archive_files f JOIN archives a ON a.id = f.archive_id
        WHERE a.s3_key = ? ORDER BY f.zip_member_path, f.id
        """,
        (key,)).fetchall()
    seen, out = set(), []
    for row in rows:
        ident = (row["zip_member_path"], row["sha256"], row["size"])
        if ident not in seen:
            seen.add(ident)
            out.append(row)
    return out


def _make_readable(s3, config: dict, key: str, head: dict, days: int, tier: str) -> str:
    """'readable' | 'in-progress' | 'requested'"""
    if object_readable(head):
        return "readable"
    if restore_in_progress(head):
        return "in-progress"
    result = submit_restore(s3, config, key, head, days, tier)
    return "requested" if result == "submitted" else "in-progress"


def _print_warnings(result: dict, key: str, counts) -> str:
    for warning in result["warnings"]:
        logger.warning("%s: %s", key, warning)
    if result["warnings"]:
        counts["class_warnings"] += 1
        return f" [WARNING: {'; '.join(result['warnings'])}]"
    return ""


def _verify_zip_object(s3, config, connection, obj, full, days, tier, counts, prefix) -> None:
    key = obj["s3_key"]
    label = _object_label(connection, key)
    head = s3_head(s3, config["bucket"], key)

    if head is None:
        _record_object(connection, key, False, "S3 object not found during verification")
        print(f"{prefix} MISSING {label} ({key})")
        counts["bad"] += 1
        return

    result = check_remote_object(head, obj["sha256"], obj["size"], obj["s3_checksum"],
                                 config["storage_class"])
    cached = cached_archive_path(config, obj["sha256"], obj["size"])
    if (result["state"] == "unverifiable" and result["remote_checksum"]
            and "-" in result["remote_checksum"] and cached is not None
            and composite_matches_local(s3, config["bucket"], key, cached, obj["sha256"],
                                        result["remote_checksum"])):
        result["state"] = "ok"
    warning_text = _print_warnings(result, key, counts)

    if result["state"] == "mismatch":
        message = "verification failed: " + "; ".join(result["problems"])
        _record_object(connection, key, False, message)
        print(f"{prefix} BAD {label}: {'; '.join(result['problems'])}")
        counts["bad"] += 1
        return

    checksum = result["remote_checksum"] if result["state"] == "ok" else None
    _record_object(connection, key, True, None, checksum)

    if not full:
        if result["state"] == "ok":
            print(f"{prefix} OK (S3 metadata+checksum) {label} ({result['storage_class']}){warning_text}")
            counts["ok"] += 1
        else:
            print(f"{prefix} UNVERIFIED {label} ({'; '.join(result['notes'])}){warning_text}")
            counts["unverified"] += 1
        return

    was_cached = cached is not None
    if cached is None:
        state = _make_readable(s3, config, key, head, days, tier)
        if state != "readable":
            if state == "requested":
                note_restore_request(connection, key, days, tier)
            print(f"{prefix} PENDING ({'restore requested' if state == 'requested' else 'restore in progress'}) "
                  f"{label}")
            counts["pending"] += 1
            return
        try:
            cached = ensure_cached_archive(s3, config, key, obj["sha256"], obj["size"])
        except IntegrityError as exc:
            _record_object(connection, key, False, str(exc))
            print(f"{prefix} BAD {label}: {exc}")
            counts["bad"] += 1
            return

    try:
        problems = verify_zip_file_members(cached, _object_members(connection, key))
        if problems:
            message = "full verification failed: " + "; ".join(problems[:5])
            _record_object(connection, key, False, message)
            print(f"{prefix} BAD {label}: {message}")
            counts["bad"] += 1
        else:
            _record_object(connection, key, True, None, checksum, full=True)
            print(f"{prefix} FULL OK (ZIP + every file SHA-256) {label}{warning_text}")
            counts["full_ok"] += 1
    finally:
        if not was_cached:
            for path in (cached, cached.with_name(cached.name + ".verified")):
                path.unlink(missing_ok=True)


def _verify_legacy_row(s3, config, connection, row, full, days, tier, counts, prefix) -> None:
    bucket = config["bucket"]
    label = f"L{row['id']} {row['relative_path']}"
    head = s3_head(s3, bucket, row["s3_key"])

    if head is None:
        _record_legacy(connection, row, False, "S3 object not found during verification")
        print(f"{prefix} MISSING {label}")
        counts["bad"] += 1
        return

    result = check_remote_object(head, row["sha256"], row["size"], row["s3_checksum"],
                                 config["storage_class"])
    if (result["state"] == "unverifiable" and result["remote_checksum"]
            and "-" in result["remote_checksum"]):
        local = pathlib.Path(row["absolute_path"])
        try:
            local_ok = (local.is_file() and not local.is_symlink()
                        and local.stat().st_size == row["size"])
        except OSError:
            local_ok = False
        if local_ok and composite_matches_local(s3, bucket, row["s3_key"], local,
                                                row["sha256"], result["remote_checksum"]):
            result["state"] = "ok"
    warning_text = _print_warnings(result, row["s3_key"], counts)

    if result["state"] == "mismatch":
        _record_legacy(connection, row, False, "verification failed: " + "; ".join(result["problems"]))
        print(f"{prefix} BAD {label}: {'; '.join(result['problems'])}")
        counts["bad"] += 1
        return

    checksum = result["remote_checksum"] if result["state"] == "ok" else None
    _record_legacy(connection, row, True, None, checksum)

    if not full:
        if result["state"] == "ok":
            print(f"{prefix} OK {label} ({result['storage_class']}){warning_text}")
            counts["ok"] += 1
        else:
            print(f"{prefix} UNVERIFIED {label} ({'; '.join(result['notes'])}){warning_text}")
            counts["unverified"] += 1
        return

    state = _make_readable(s3, config, row["s3_key"], head, days, tier)
    if state != "readable":
        print(f"{prefix} PENDING ({state}) {label}")
        counts["pending"] += 1
        return

    temp_dir = cache_directory(config) / "verify"
    temp_dir.mkdir(parents=True, exist_ok=True)
    temporary = temp_dir / f"{row['sha256']}.{uuid.uuid4().hex[:8]}.part"
    try:
        s3.download_file(bucket, row["s3_key"], str(temporary))
        digest, size = sha256_file(temporary)
    finally:
        temporary.unlink(missing_ok=True)

    if digest == row["sha256"] and size == row["size"]:
        print(f"{prefix} FULL OK (downloaded, SHA-256 matches) {label}")
        counts["full_ok"] += 1
    else:
        _record_legacy(connection, row, False, "full verification failed: downloaded SHA-256/size differs")
        print(f"{prefix} BAD {label}: downloaded SHA-256/size differs")
        counts["bad"] += 1


def command_verify(config: dict, limit: Optional[int] = None, full: bool = False,
                   days: Optional[int] = None, tier: Optional[str] = None) -> None:
    """
    Default: HEAD every archived object (existence, size, storage class,
    S3 SHA-256 checksum). This is NOT a byte-level SHA-256 verification.

    --full: restore if needed, download, SHA-256 the ZIP, and SHA-256 every
    file inside it. Objects still being restored are reported PENDING; run
    'verify --full' again later.
    """
    initialize_database()
    days, tier = _resolve_days_tier(config, days, tier)

    connection = db_connect()
    try:
        objects = connection.execute(
            "SELECT * FROM archive_objects ORDER BY uploaded_at, s3_key").fetchall()
        legacy = connection.execute(
            """
            SELECT * FROM files
            WHERE status IN ('uploaded', 'recovered')
               OR (uploaded_at IS NOT NULL AND status IN ('stale', 'missing', 'error'))
            ORDER BY id
            """).fetchall()
        items = [("zip", o) for o in objects] + [("legacy", r) for r in legacy]
        if limit:
            items = items[:limit]

        s3 = validated_s3_client(config)
        counts: collections.Counter = collections.Counter()

        print()
        if full:
            print("Mode: FULL (restore if needed, download, SHA-256 of ZIP and every file).")
        else:
            print("Mode: metadata (existence, size, storage class, S3 checksum). Nothing is downloaded.")
        print()

        for index, (kind, item) in enumerate(items, 1):
            prefix = f"[{index}/{len(items)}]"
            try:
                if kind == "zip":
                    _verify_zip_object(s3, config, connection, item, full, days, tier, counts, prefix)
                else:
                    _verify_legacy_row(s3, config, connection, item, full, days, tier, counts, prefix)
            except (BotoCoreError, ClientError, ArchiveAWSError) as exc:
                message = catalogue_error_message("S3 object verification", exc)
                # A transient AWS failure says nothing about the object itself.
                logger.warning("Verification could not complete: %s", message)
                print(f"{prefix} ERROR: {message}")
                counts["bad"] += 1
            except Exception as exc:
                logger.exception("Verification error")
                print(f"{prefix} ERROR: {exc}")
                counts["bad"] += 1
    finally:
        connection.close()

    print()
    print(f"Verified OK (metadata)   : {counts['ok']}")
    print(f"Full SHA-256 verified    : {counts['full_ok']}")
    print(f"Missing/bad/errors       : {counts['bad']}")
    print(f"Exists, checksum n/a     : {counts['unverified']}")
    print(f"Pending Glacier restore  : {counts['pending']}")
    print(f"Storage class warnings   : {counts['class_warnings']}")
    print()
    if counts["unverified"]:
        print("NOTE: 'checksum n/a' objects exist with the correct size, but S3 has no comparable")
        print("      checksum. Use 'verify --full' for a byte-level check.")
        print()
    if counts["pending"]:
        print("Re-run 'verify --full' once the Glacier restores have completed.")
        print()


# ---------------------------------------------------------------------------
# Doctor
# ---------------------------------------------------------------------------

def command_doctor(config: dict) -> int:
    problems = 0
    print()
    print("Archive doctor")
    print("==============")
    print()

    print("[1] Local configuration")
    print(f"    OK: {CONFIG_FILE}")
    print(f"    Storage class : {config['storage_class']}")
    print(f"    S3 prefix     : {config['s3_prefix'] or '(none)'}")
    print(f"    Archive sizes : target {config['archive_target_size_mb']} MiB, "
          f"max {config['archive_max_size_mb']} MiB, compression {config['archive_compression']}")
    print(f"    Cache         : {cache_directory(config)}")
    print()

    print("[2] SQLite catalogue")
    if DATABASE_FILE.exists():
        print(f"    OK: {DATABASE_FILE}")
    else:
        print("    ERROR: database does not exist.")
        problems += 1
    print()

    print("[3] Source directory")
    source = pathlib.Path(config["source_directory"]).expanduser()
    if source.is_dir():
        print(f"    OK: {source}")
    else:
        print(f"    WARNING: not available: {source}")
        print("             scan/upload need it; restore, verify and recovery do not.")
    print()

    print("[4] SQLite integrity / schema")
    try:
        initialize_database()
        connection = db_connect()
        try:
            result = connection.execute("PRAGMA integrity_check").fetchone()[0]
            if result == "ok":
                print("    OK: SQLite integrity check")
            else:
                print(f"    ERROR: {result}")
                problems += 1
            print(f"    Schema version: {get_metadata(connection, 'schema_version')}")
            migrated = get_metadata(connection, "migrated_from_schema")
            if migrated:
                print(f"    Migrated from schema {migrated} at {get_metadata(connection, 'migrated_at')}")
        finally:
            connection.close()
    except Exception as exc:
        print(f"    ERROR: {exc}")
        problems += 1
    print()

    print("[5] AWS credentials")
    try:
        identity = check_aws_identity(config)
        print(f"    OK: Account {identity.get('Account')}")
        print(f"    ARN: {identity.get('Arn')}")
    except Exception as exc:
        print(f"    ERROR: {exc}")
        print()
        print("    AWS credentials are normally configured via environment variables,")
        print("    AWS profiles, IAM roles, or the AWS credentials file.")
        print()
        return 1
    print()

    print("[6] S3 bucket")
    s3 = None
    try:
        s3 = create_s3_client(config)
        if not bucket_exists(s3, config["bucket"]):
            print("    ERROR: bucket does not exist.")
            problems += 1
        else:
            print(f"    OK: {config['bucket']}")
            location = s3.get_bucket_location(Bucket=config["bucket"]).get("LocationConstraint")
            actual_region = location or "us-east-1"
            if actual_region == config["aws_region"]:
                print(f"    OK: bucket region is {actual_region}")
            else:
                print(f"    ERROR: bucket region is {actual_region}; expected {config['aws_region']}")
                problems += 1

            versioning = s3.get_bucket_versioning(Bucket=config["bucket"]).get("Status")
            if versioning == "Enabled":
                print("    NOTE: versioning is enabled. This tool does not use object versions;")
                print("          re-uploads of corrupted objects keep billable noncurrent versions.")
            elif versioning == "Suspended":
                print("    OK: versioning suspended (not required)")
            else:
                print("    OK: versioning not enabled (not required)")

            try:
                rules = s3.get_bucket_encryption(Bucket=config["bucket"]).get(
                    "ServerSideEncryptionConfiguration", {}).get("Rules", [])
                algorithms = {r.get("ApplyServerSideEncryptionByDefault", {}).get("SSEAlgorithm")
                              for r in rules}
                if "AES256" in algorithms:
                    print("    OK: bucket encryption enabled (AES256)")
                else:
                    observed = ", ".join(sorted(x for x in algorithms if x)) or "none"
                    print(f"    ERROR: bucket encryption is not AES256 (observed: {observed})")
                    problems += 1
            except Exception as exc:
                print(f"    ERROR: could not verify bucket encryption: {exc}")
                problems += 1

            try:
                public_block = s3.get_public_access_block(Bucket=config["bucket"]).get(
                    "PublicAccessBlockConfiguration", {})
            except Exception as exc:
                public_block = {}
                print(f"    ERROR: could not read public access block: {exc}")
                problems += 1
            for flag in ("BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy",
                         "RestrictPublicBuckets"):
                if public_block.get(flag) is True:
                    print(f"    OK: {flag}")
                else:
                    print(f"    ERROR: {flag} is not enabled")
                    problems += 1
    except Exception as exc:
        print(f"    ERROR: {exc}")
        problems += 1
    print()

    print("[7] Catalogue")
    try:
        connection = db_connect()
        try:
            def count(sql: str, params: tuple = ()) -> int:
                return connection.execute(sql, params).fetchone()[0]

            a_total = count("SELECT COUNT(*) FROM archives")
            a_current = count("SELECT COUNT(*) FROM archives WHERE currency = 'current'")
            a_uploaded = count("SELECT COUNT(*) FROM archives WHERE status = 'uploaded'")
            a_recovered = count("SELECT COUNT(*) FROM archives WHERE status = 'recovered'")
            a_pending = count("SELECT COUNT(*) FROM archives WHERE currency = 'current' "
                              "AND status IN ('pending', 'error')")
            a_error = count("SELECT COUNT(*) FROM archives WHERE status = 'error'")
            a_stale = count("SELECT COUNT(*) FROM archives WHERE currency = 'stale'")
            a_missing = count("SELECT COUNT(*) FROM archives WHERE currency = 'missing'")
            superseded = count("SELECT COUNT(*) FROM archives WHERE status = 'superseded'")
            objects = count("SELECT COUNT(*) FROM archive_objects")
            zip_bytes = count("SELECT COALESCE(SUM(size), 0) FROM archive_objects")
            files_in = count("SELECT COUNT(*) FROM archive_files")
            empties = count("SELECT COUNT(*) FROM empty_directories WHERE currency = 'current'")
            l_total = count("SELECT COUNT(*) FROM files")
            l_recovered = count("SELECT COUNT(*) FROM files WHERE status = 'recovered'")
            incomplete = count(
                "SELECT COUNT(*) FROM batches WHERE (manifest_key IS NULL OR completed_at IS NULL) "
                "AND (uploaded_count > 0 OR manifest_required = 1)")

            print(f"    Archive parts      : {a_total} ({a_current} current)")
            print(f"      uploaded         : {a_uploaded}")
            print(f"      recovered        : {a_recovered}")
            print(f"      pending (current): {a_pending}")
            print(f"      error            : {a_error}")
            print(f"      stale / missing  : {a_stale} / {a_missing}")
            print(f"      superseded       : {superseded}")
            print(f"    S3 ZIP objects     : {objects} ({human_size(zip_bytes)})")
            print(f"    Files in archives  : {files_in}")
            print(f"    Empty directories  : {empties}")
            print(f"    Legacy file entries: {l_total}")

            print()
            print("    Active S3 restores:")
            if s3 is None:
                print("    (skipped: no S3 client)")
            else:
                keys = [(r["s3_key"], _object_label(connection, r["s3_key"])) for r in connection.execute(
                    "SELECT s3_key FROM archive_objects WHERE restore_requested_at IS NOT NULL")]
                keys += [(r["s3_key"], f"L{r['id']} {r['relative_path']}") for r in connection.execute(
                    "SELECT id, relative_path, s3_key FROM files WHERE status = 'uploaded' ORDER BY relative_path")]
                active = []
                for key, label in keys:
                    try:
                        head = s3_head(s3, config["bucket"], key)
                        if head and restore_in_progress(head):
                            active.append(label)
                    except Exception as exc:
                        print(f"    WARNING: restore status for {label} could not be checked: {exc}")
                if active:
                    print(f"    Running: {len(active)}")
                    for label in active:
                        print(f"      {label}")
                else:
                    print("    None")

            bound_bucket = get_metadata(connection, "bound_bucket")
            bound_prefix = get_metadata(connection, "bound_prefix") or ""
            bound_source = get_metadata(connection, "bound_source")
            if bound_bucket is not None and (bound_bucket != config["bucket"]
                                             or bound_prefix != config["s3_prefix"]):
                print(f"    ERROR: catalogue belongs to bucket '{bound_bucket}' prefix "
                      f"'{bound_prefix or '(none)'}', config points at '{config['bucket']}' "
                      f"prefix '{config['s3_prefix'] or '(none)'}'")
                problems += 1
            if bound_source and bound_source != normalized_source(config):
                print("    WARNING: source directory changed since the last complete scan; "
                      "run 'scan' before 'upload'.")
            if a_pending:
                print("    WARNING: archive parts are waiting for 'upload'.")
            if a_recovered or l_recovered:
                print(f"    WARNING: {a_recovered + l_recovered} recovered entr(ies) not yet "
                      "confirmed in S3; run 'verify'.")
            if a_stale or a_missing:
                print("    NOTE: stale/missing archive versions are expected in an append-only archive.")
            if superseded:
                print(f"    NOTE: {superseded} scanned directory version(s) changed before they were "
                      "uploaded (never archived).")
            if incomplete:
                print(f"    WARNING: {incomplete} batch(es) have no remote manifest.")
                print("             Run: python archive.py retry-manifests")
        finally:
            connection.close()
    except Exception as exc:
        print(f"    ERROR: {exc}")
        problems += 1
    print()

    print("DOCTOR RESULT: " + (f"{problems} problem(s) found." if problems
                               else "everything checked is healthy."))
    print()
    return 1 if problems else 0


# ---------------------------------------------------------------------------
# Manifests in S3 / catalogue recovery
# ---------------------------------------------------------------------------

def command_manifests(config: dict) -> None:
    s3 = validated_s3_client(config)
    print()
    count = 0
    for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=config["bucket"], Prefix=full_manifest_prefix(config)):
        for obj in page.get("Contents", []):
            count += 1
            print(f"{obj['LastModified']}  {human_size(obj['Size']):>12}  {obj['Key']}")
    print()
    print(f"{count} manifest(s).")
    print()


def command_download_manifests(config: dict) -> None:
    s3 = validated_s3_client(config)
    MANIFEST_DIR.mkdir(exist_ok=True)
    prefix = full_manifest_prefix(config)
    print()
    count = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=config["bucket"], Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(".json"):
                continue
            name = key[len(prefix):]
            if not name or "/" in name or "\\" in name or name.startswith("."):
                logger.warning("Skipping manifest with unexpected key: %s", key)
                continue
            destination = MANIFEST_DIR / name
            s3.download_file(config["bucket"], key, str(destination))
            count += 1
            print(f"downloaded  {destination}")
    print()
    print(f"{count} manifest(s) downloaded to {MANIFEST_DIR}")
    print()


def _validate_s3_checksum(value, sha256: str) -> tuple[bool, Optional[str]]:
    if value is None:
        return True, None
    if not isinstance(value, str) or not S3_CHECKSUM_RE.match(value):
        return False, None
    if "-" not in value and value != sha256_b64(sha256):
        return False, None
    return True, value


def _validate_manifest_entry(entry: object, config: dict) -> tuple[Optional[dict], Optional[str]]:
    """Validate one legacy (v1/v2) per-file manifest entry."""
    if not isinstance(entry, dict):
        return None, "entry is not an object"
    relative_path = entry.get("relative_path")
    sha256 = entry.get("sha256")
    if not isinstance(relative_path, str) or not relative_path:
        return None, "missing relative_path"
    if not is_safe_relative_path(relative_path):
        return None, f"unsafe relative_path: {relative_path!r}"
    if not isinstance(sha256, str) or not SHA256_RE.match(sha256):
        return None, "invalid sha256"
    size = _manifest_int(entry.get("size", 0))
    if size is None:
        return None, "invalid size"

    s3_key = entry.get("s3_key")
    if s3_key:
        if not isinstance(s3_key, str) or not s3_key.endswith(object_key_suffix(sha256)):
            return None, "s3_key does not match content hash"
    else:
        s3_key = build_object_key(config, sha256)

    ok, s3_checksum = _validate_s3_checksum(entry.get("s3_checksum"), sha256)
    if not ok:
        return None, "invalid s3_checksum"

    filename = entry.get("filename")
    if not isinstance(filename, str) or not filename or "/" in filename or "\\" in filename:
        filename = pathlib.PurePosixPath(relative_path).name
    modified_iso = entry.get("modified_time", "")
    if not isinstance(modified_iso, str):
        modified_iso = ""
    return {"relative_path": relative_path, "sha256": sha256, "size": size, "s3_key": s3_key,
            "s3_checksum": s3_checksum, "filename": filename, "modified_time": modified_iso}, None


def _manifest_int(value, minimum: int = 0) -> Optional[int]:
    if isinstance(value, bool):
        return None
    try:
        number = int(value)
    except (TypeError, ValueError):
        return None
    return number if number >= minimum else None


def _manifest_batch_id(manifest: dict) -> str:
    batch_id = manifest.get("batch_id")
    return batch_id if isinstance(batch_id, str) and SAFE_ID_RE.match(batch_id) else "unknown"


def _rebuild_from_manifest(connection, config: dict, manifest: dict) -> tuple[int, int]:
    """Legacy (v1/v2) per-file manifest -> 'files' rows marked 'recovered'."""
    batch_id = _manifest_batch_id(manifest)
    source_directory = normalized_source(config)
    raw_entries = manifest.get("entries", [])
    if not isinstance(raw_entries, list):
        raw_entries = []
    now = utc_now()
    created_at = manifest.get("created_at") if isinstance(manifest.get("created_at"), str) else now

    inserted = skipped = 0
    valid = []
    for raw in raw_entries:
        entry, reason = _validate_manifest_entry(raw, config)
        if entry is None:
            skipped += 1
            logger.warning("Rejected manifest entry in batch %s: %s", batch_id, reason)
            continue
        valid.append(entry)
        absolute_path = str(pathlib.Path(source_directory) / pathlib.PurePosixPath(entry["relative_path"]))
        cursor = connection.execute(
            """
            INSERT OR IGNORE INTO files(
                relative_path, absolute_path, filename, size, modified_time, modified_time_iso,
                sha256, s3_key, status, first_seen, last_seen, uploaded_at, upload_batch, s3_checksum)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'recovered', ?, ?, ?, ?, ?)
            """,
            (entry["relative_path"], absolute_path, entry["filename"], entry["size"],
             _iso_to_timestamp(entry["modified_time"]), entry["modified_time"], entry["sha256"],
             entry["s3_key"], now, now, created_at, batch_id, entry["s3_checksum"]))
        inserted += cursor.rowcount

    connection.execute(
        """
        INSERT OR IGNORE INTO batches(id, created_at, source_directory, file_count, total_bytes,
                                      uploaded_count, failed_count, manifest_key, completed_at,
                                      batch_format)
        VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, 'legacy-files')
        """,
        (batch_id, created_at, source_directory, len(valid), sum(e["size"] for e in valid),
         len(valid), build_manifest_key(config, batch_id), created_at))
    return inserted, skipped


def _validate_v3_unit(unit: object) -> tuple[Optional[dict], Optional[str]]:
    if not isinstance(unit, dict):
        return None, "unit is not an object"
    if unit.get("object_type", OBJECT_TYPE_ZIP) != OBJECT_TYPE_ZIP:
        return None, f"unsupported object_type {unit.get('object_type')!r}"

    archive_id = unit.get("archive_id")
    if not isinstance(archive_id, str) or not SAFE_ID_RE.match(archive_id):
        return None, "invalid archive_id"
    rel_dir = unit.get("relative_directory")
    if not isinstance(rel_dir, str) or not is_safe_relative_directory(rel_dir):
        return None, f"unsafe relative_directory: {rel_dir!r}"
    sha = unit.get("archive_sha256")
    if not isinstance(sha, str) or not SHA256_RE.match(sha):
        return None, "invalid archive_sha256"
    size = _manifest_int(unit.get("archive_size"))
    if size is None:
        return None, "invalid archive_size"
    key = unit.get("s3_key")
    if not isinstance(key, str) or not key.endswith(archive_key_suffix(sha)):
        return None, "s3_key does not match archive hash"
    ok, checksum = _validate_s3_checksum(unit.get("s3_checksum"), sha)
    if not ok:
        return None, "invalid s3_checksum"
    part_number = _manifest_int(unit.get("part_number", 1), 1)
    part_count = _manifest_int(unit.get("part_count", 1), 1)
    if part_number is None or part_count is None or part_number > part_count:
        return None, "invalid part_number/part_count"
    snapshot_id = unit.get("snapshot_id") or archive_id
    if not isinstance(snapshot_id, str) or not SAFE_ID_RE.match(snapshot_id):
        return None, "invalid snapshot_id"

    raw_files = unit.get("files")
    if not isinstance(raw_files, list) or not raw_files:
        return None, "missing files"
    files, seen = [], set()
    for raw in raw_files:
        if not isinstance(raw, dict):
            return None, "file entry is not an object"
        path = raw.get("relative_path")
        if not isinstance(path, str) or not is_safe_relative_path(path):
            return None, f"unsafe file path: {path!r}"
        if parent_directory(path) != rel_dir:
            return None, f"file {path!r} is not directly inside {rel_dir!r}"
        if path in seen:
            return None, f"duplicate file {path!r}"
        seen.add(path)
        member = raw.get("zip_member_path", path)
        if not isinstance(member, str) or not is_safe_relative_path(member):
            return None, f"unsafe zip_member_path: {member!r}"
        fsha = raw.get("sha256")
        if not isinstance(fsha, str) or not SHA256_RE.match(fsha):
            return None, f"invalid sha256 for {path!r}"
        fsize = _manifest_int(raw.get("size"))
        if fsize is None:
            return None, f"invalid size for {path!r}"
        iso = raw.get("modified_time") if isinstance(raw.get("modified_time"), str) else ""
        ts = raw.get("modified_timestamp")
        if isinstance(ts, bool) or not isinstance(ts, (int, float)):
            ts = _iso_to_timestamp(iso)
        ns = raw.get("modified_time_ns")
        if isinstance(ns, bool) or not isinstance(ns, int):
            ns = int(float(ts) * 1_000_000_000)
        files.append({"relative_path": path, "zip_member_path": member,
                      "filename": pathlib.PurePosixPath(path).name, "size": fsize,
                      "modified_time": float(ts), "modified_time_ns": ns,
                      "modified_time_iso": iso or iso_from_timestamp(float(ts)), "sha256": fsha})

    file_count = unit.get("file_count")
    if file_count is not None and _manifest_int(file_count) != len(files):
        return None, "file_count does not match files"

    fingerprint = unit.get("fingerprint")
    if not isinstance(fingerprint, str) or not SHA256_RE.match(fingerprint):
        fingerprint = directory_fingerprint([ScannedFile(f["relative_path"], f["filename"], f["size"],
                                                         f["modified_time"], f["modified_time_ns"],
                                                         f["sha256"]) for f in files])
    filename = unit.get("archive_filename")
    if not isinstance(filename, str) or not filename or "/" in filename or "\\" in filename:
        filename = f"{archive_base_name(rel_dir)}.zip"
    version_id = unit.get("s3_version_id")
    if not isinstance(version_id, str) or len(version_id) > 1024:
        version_id = None
    storage_class = unit.get("storage_class")
    if storage_class not in VALID_STORAGE_CLASSES:
        storage_class = None

    def text(name):
        value = unit.get(name)
        return value if isinstance(value, str) else None

    return {"archive_uuid": archive_id, "snapshot_id": snapshot_id, "relative_directory": rel_dir,
            "part_number": part_number, "part_count": part_count, "archive_filename": filename,
            "fingerprint": fingerprint, "archive_sha256": sha, "archive_size": size, "s3_key": key,
            "s3_checksum": checksum, "s3_version_id": version_id, "storage_class": storage_class,
            "created_at": text("created_at"), "uploaded_at": text("uploaded_at"),
            "files": files}, None


def _rebuild_from_directory_manifest(connection, config: dict, manifest: dict
                                     ) -> tuple[int, int, Optional[tuple[str, list]]]:
    """Version 3 manifest -> archive_objects/archives/archive_files ('recovered')."""
    batch_id = _manifest_batch_id(manifest)
    now = utc_now()
    created_at = manifest.get("created_at") if isinstance(manifest.get("created_at"), str) else now
    source_directory = (manifest.get("source_directory")
                        if isinstance(manifest.get("source_directory"), str) else "")
    units = manifest.get("archive_units")
    if not isinstance(units, list):
        units = []

    inserted = skipped = 0
    valid = []
    for raw in units:
        unit, reason = _validate_v3_unit(raw)
        if unit is None:
            skipped += 1
            logger.warning("Rejected archive unit in batch %s: %s", batch_id, reason)
            continue
        valid.append(unit)
        uploaded_at = unit["uploaded_at"] or created_at
        connection.execute(
            """
            INSERT OR IGNORE INTO archive_objects(
                s3_key, object_type, sha256, size, s3_checksum, s3_version_id,
                storage_class, uploaded_at, upload_batch, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'recovered')
            """,
            (unit["s3_key"], OBJECT_TYPE_ZIP, unit["archive_sha256"], unit["archive_size"],
             unit["s3_checksum"], unit["s3_version_id"], unit["storage_class"], uploaded_at, batch_id))
        cursor = connection.execute(
            """
            INSERT OR IGNORE INTO archives(
                archive_uuid, snapshot_id, object_type, relative_directory, part_number, part_count,
                archive_filename, fingerprint, archive_size, archive_sha256, s3_key, s3_checksum,
                s3_version_id, status, currency, first_seen, last_seen, created_at, uploaded_at,
                upload_batch, file_count, original_total_bytes)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'recovered', 'stale', ?, ?, ?, ?, ?, ?, ?)
            """,
            (unit["archive_uuid"], unit["snapshot_id"], OBJECT_TYPE_ZIP, unit["relative_directory"],
             unit["part_number"], unit["part_count"], unit["archive_filename"], unit["fingerprint"],
             unit["archive_size"], unit["archive_sha256"], unit["s3_key"], unit["s3_checksum"],
             unit["s3_version_id"], now, now, unit["created_at"] or created_at, uploaded_at, batch_id,
             len(unit["files"]), sum(f["size"] for f in unit["files"])))
        if cursor.rowcount:
            archive_id = cursor.lastrowid
            connection.executemany(
                """
                INSERT INTO archive_files(
                    archive_id, relative_path, zip_member_path, filename, size, modified_time,
                    modified_time_ns, modified_time_iso, sha256, status, first_seen, last_seen)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'stale', ?, ?)
                """,
                [(archive_id, f["relative_path"], f["zip_member_path"], f["filename"], f["size"],
                  f["modified_time"], f["modified_time_ns"], f["modified_time_iso"], f["sha256"], now, now)
                 for f in unit["files"]])
            inserted += 1

    empties: list[str] = []
    raw_empties = manifest.get("empty_directories", [])
    for path in raw_empties if isinstance(raw_empties, list) else []:
        if isinstance(path, str) and is_safe_relative_path(path):
            empties.append(path)
            connection.execute(
                "INSERT OR IGNORE INTO empty_directories(relative_path, currency, first_seen, last_seen) "
                "VALUES (?, 'stale', ?, ?)", (path, now, now))
        else:
            skipped += 1
            logger.warning("Rejected empty directory in batch %s: %r", batch_id, path)

    connection.execute(
        """
        INSERT OR IGNORE INTO batches(id, created_at, source_directory, file_count, total_bytes,
                                      uploaded_count, failed_count, manifest_key, completed_at,
                                      batch_format, archive_count, archive_bytes)
        VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, 'directory-zip', ?, ?)
        """,
        (batch_id, created_at, source_directory, sum(len(u["files"]) for u in valid),
         sum(f["size"] for u in valid for f in u["files"]), len(valid),
         build_manifest_key(config, batch_id), created_at, len(valid),
         sum(u["archive_size"] for u in valid)))

    latest = (created_at, empties) if manifest.get("empty_directories_complete") else None
    return inserted, skipped, latest


def _assign_recovered_currency(connection, latest_empty: Optional[tuple[str, list]],
                               had_current_empty: bool) -> int:
    """
    For directories with no 'current' version, mark the newest fully archived
    snapshot current (a later 'scan' corrects this against the real source).
    """
    assigned = 0
    dirs = [row[0] for row in connection.execute(
        """
        SELECT DISTINCT relative_directory FROM archives WHERE object_type = ?
          AND relative_directory NOT IN (SELECT relative_directory FROM archives WHERE currency = 'current')
        """, (OBJECT_TYPE_ZIP,))]
    for rel_dir in dirs:
        rows = connection.execute("SELECT * FROM archives WHERE relative_directory = ?",
                                  (rel_dir,)).fetchall()
        snapshots: dict[str, list] = collections.defaultdict(list)
        for row in rows:
            snapshots[row["snapshot_id"]].append(row)
        ordered = sorted(snapshots.values(),
                         key=lambda parts: (parts[0]["created_at"], max(p["id"] for p in parts)),
                         reverse=True)
        for parts in ordered:
            if snapshot_complete(parts):
                set_snapshot_currency(connection, parts[0]["snapshot_id"], "current")
                assigned += 1
                break
    if latest_empty is not None and not had_current_empty:
        connection.executemany(
            "UPDATE empty_directories SET currency = 'current' WHERE relative_path = ?",
            ((p,) for p in latest_empty[1]))
    return assigned


def command_rebuild_catalogue(config: dict, from_s3: bool = False) -> None:
    """Reconstruct the catalogue from manifests (v1/v2 per-file and v3 directory)."""
    if from_s3:
        command_download_manifests(config)
    initialize_database()

    if not MANIFEST_DIR.exists():
        raise RuntimeError(f"No manifests directory found at {MANIFEST_DIR}. "
                           "Run 'download-manifests' or 'rebuild-catalogue --from-s3' first.")
    manifest_files = sorted(MANIFEST_DIR.glob("*.json"))
    if not manifest_files:
        raise RuntimeError(f"No manifest files found in {MANIFEST_DIR}.")

    connection = db_connect()
    total_inserted = total_skipped = processed = 0
    latest_empty: Optional[tuple[str, list]] = None
    print()
    try:
        had_current_empty = connection.execute(
            "SELECT EXISTS(SELECT 1 FROM empty_directories WHERE currency = 'current')").fetchone()[0] == 1

        for manifest_file in manifest_files:
            try:
                with manifest_file.open("r", encoding="utf-8") as handle:
                    manifest = json.load(handle)
            except (OSError, json.JSONDecodeError) as exc:
                print(f"SKIP  {manifest_file.name}: {exc}")
                continue
            if not isinstance(manifest, dict):
                print(f"SKIP  {manifest_file.name}: not a JSON object")
                continue

            version = manifest.get("manifest_version", 1)
            try:
                if version == MANIFEST_VERSION:
                    inserted, skipped, latest = _rebuild_from_directory_manifest(connection, config, manifest)
                    if latest and (latest_empty is None or latest[0] >= latest_empty[0]):
                        latest_empty = latest
                    kind = "archive unit"
                elif version in LEGACY_MANIFEST_VERSIONS:
                    inserted, skipped = _rebuild_from_manifest(connection, config, manifest)
                    kind = "legacy entr"
                else:
                    print(f"SKIP  {manifest_file.name}: unsupported manifest_version {version!r}")
                    continue
                connection.commit()
            except Exception:
                connection.rollback()
                raise

            processed += 1
            total_inserted += inserted
            total_skipped += skipped
            noun = (kind + ("y" if inserted == 1 else "ies")) if kind.endswith("entr") else \
                (kind + ("" if inserted == 1 else "s"))
            detail = f"v{version}: {inserted} new {noun}"
            if skipped:
                detail += f", {skipped} rejected"
            print(f"{manifest_file.name}: {detail}")

        assigned = _assign_recovered_currency(connection, latest_empty, had_current_empty)
        connection.commit()
    finally:
        connection.close()

    logger.info("CATALOGUE_REBUILT manifests=%d inserted=%d rejected=%d",
                processed, total_inserted, total_skipped)
    print()
    print(f"Manifests processed       : {processed}")
    print(f"Catalogue entries added   : {total_inserted}")
    print(f"Entries rejected          : {total_skipped}")
    print(f"Directories marked current: {assigned}")
    print()
    print("Recovered entries are marked 'recovered' (not yet confirmed in S3).")
    print("The newest archived version of every directory is treated as current until")
    print("the next 'scan' compares the catalogue with the real source directory.")
    print("Next step:")
    print()
    print("    python archive.py verify")
    print()


# ---------------------------------------------------------------------------
# Cache cleanup
# ---------------------------------------------------------------------------

def command_cache_clean(config: dict, dry_run: bool = False) -> None:
    """Delete downloaded/temporary ZIPs. Never touches sources, S3, manifests or the DB."""
    cache = cache_directory(config)
    forbidden = {SCRIPT_DIR, SCRIPT_DIR.parent, pathlib.Path(cache.anchor), MANIFEST_DIR.resolve()}
    if cache in forbidden or MANIFEST_DIR.resolve().is_relative_to(cache) \
            or DATABASE_FILE.resolve().is_relative_to(cache):
        raise RuntimeError(f"Refusing to clean {cache}: it is not a dedicated cache directory.")

    print()
    if not cache.exists():
        print(f"Cache is empty ({cache}).")
        print()
        return

    patterns = ("objects/*.zip", "objects/*.zip.verified", "objects/.*.part",
                "build/*.zip", "build/*.zip.partial", "verify/*.part")
    count = total = 0
    for pattern in patterns:
        for path in cache.glob(pattern):
            if path.is_symlink() or not path.is_file():
                continue
            total += path.stat().st_size
            count += 1
            if not dry_run:
                path.unlink()
    logger.info("CACHE_CLEAN dir=%s files=%d bytes=%d dry_run=%s", cache, count, total, dry_run)
    print(f"{'Would remove' if dry_run else 'Removed'} {count} file(s), {human_size(total)} from {cache}")
    print()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def _add_restore_options(parser: argparse.ArgumentParser, output_help: str) -> None:
    parser.add_argument("--output", help=output_help)
    parser.add_argument("--days", type=int,
                        help=f"days to keep the restored copy (1-{MAX_RESTORE_DAYS})")
    parser.add_argument("--tier", choices=("Standard", "Bulk"))
    parser.add_argument("--dry-run", action="store_true")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Personal S3 Glacier Deep Archive (directory ZIP archives). "
                    "References: A<id> archive part, F<id> file in a ZIP, L<id>/<id> legacy file.")
    parser.add_argument("--verbose", action="store_true", help="verbose logging")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init", help="create configuration and SQLite catalogue")

    scan = sub.add_parser("scan", help="scan source directory and update archive units")
    scan.add_argument("--dry-run", action="store_true")
    scan.add_argument("--rehash", action="store_true",
                      help="ignore cached hashes and re-hash every file")

    upload = sub.add_parser("upload", help="build ZIPs for pending archive units and upload them")
    upload.add_argument("--dry-run", action="store_true")

    sub.add_parser("doctor", help="diagnose local and AWS configuration")

    list_cmd = sub.add_parser("list", help="list archive units (default: current)")
    list_cmd.add_argument("--limit", type=int, default=100)
    list_cmd.add_argument("--files", action="store_true", help="list files inside archives")
    list_cmd.add_argument("--legacy", action="store_true", help="list legacy per-file entries")
    list_cmd.add_argument("--all", action="store_true", help="include stale/missing versions")

    search = sub.add_parser("search", help="search directories and file names")
    search.add_argument("term")

    info = sub.add_parser("info", help="details of A<id>, F<id> or L<id>")
    info.add_argument("ref")

    history = sub.add_parser("history", help="all archived versions of a directory or file")
    history.add_argument("path")

    restore = sub.add_parser("restore", help="request Glacier restore of A<id>/F<id>/L<id>")
    restore.add_argument("ref")
    _add_restore_options(restore, "output DIRECTORY (shown for the later download step)")

    status = sub.add_parser("restore-status", help="restore status of A<id>/F<id>/L<id>")
    status.add_argument("ref")

    download = sub.add_parser("download", help="download, verify and extract A<id>/F<id>/L<id>")
    download.add_argument("ref")
    download.add_argument("--output", help="output DIRECTORY; files go to <output>/<relative path>")
    download.add_argument("--overwrite", action="store_true",
                          help="replace existing files with different content")

    test_restore = sub.add_parser("test-restore", help="perform a real 1-day restore test")
    test_restore.add_argument("ref")
    test_restore.add_argument("--dry-run", action="store_true")

    restore_dir = sub.add_parser("restore-dir",
                                 help="restore a directory tree (resumable: re-run the same command)")
    restore_dir.add_argument("directory", help="relative directory ('' or '.' = whole tree)")
    _add_restore_options(restore_dir, "output DIRECTORY (default ./restored)")
    restore_dir.add_argument("--overwrite", action="store_true")
    restore_dir.add_argument("--snapshot", help="restore a specific historical version (see 'history')")
    restore_dir.add_argument("--include-missing", action="store_true",
                             help="also restore directories deleted from the source")

    status_dir = sub.add_parser("restore-status-dir", help="read-only status of a directory restore")
    status_dir.add_argument("directory")
    status_dir.add_argument("--output", help="output DIRECTORY to check for already restored files")
    status_dir.add_argument("--snapshot")
    status_dir.add_argument("--include-missing", action="store_true")

    restore_all = sub.add_parser("restore-all", help="restore the complete current source tree")
    _add_restore_options(restore_all, "output DIRECTORY (default ./restored)")
    restore_all.add_argument("--overwrite", action="store_true")
    restore_all.add_argument("--include-missing", action="store_true")

    verify = sub.add_parser("verify", help="verify archived objects in S3")
    verify.add_argument("--limit", type=int)
    verify.add_argument("--full", action="store_true",
                        help="restore/download and SHA-256 every ZIP and every file")
    verify.add_argument("--days", type=int, help="restore days for --full")
    verify.add_argument("--tier", choices=("Standard", "Bulk"), help="restore tier for --full")

    sub.add_parser("manifests", help="list archive manifests in S3")
    sub.add_parser("download-manifests", help="download all manifests from S3 to manifests/")
    sub.add_parser("retry-manifests", help="re-upload manifests for batches without a remote manifest")

    rebuild = sub.add_parser("rebuild-catalogue", help="rebuild the SQLite catalogue from manifests")
    rebuild.add_argument("--from-s3", action="store_true",
                         help="download manifests from S3 first, then rebuild")

    cache_clean = sub.add_parser("cache-clean", help="delete downloaded/temporary ZIPs from the cache")
    cache_clean.add_argument("--dry-run", action="store_true")

    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    setup_logging(args.verbose)
    lock = None

    try:
        if args.command not in READ_ONLY_COMMANDS:
            lock = ProcessLock(LOCK_FILE)
            lock.acquire()

        if args.command == "init":
            command_init()
            return 0

        config = load_config()
        initialize_database()

        if args.command in BINDING_COMMANDS:
            ensure_catalogue_binding(config)

        command = args.command
        if command == "scan":
            command_scan(config, args.dry_run, args.rehash)
        elif command == "upload":
            command_upload(config, args.dry_run)
        elif command == "doctor":
            return command_doctor(config)
        elif command == "list":
            command_list(config, args.limit, args.files, args.legacy, args.all)
        elif command == "search":
            command_search(config, args.term)
        elif command == "info":
            command_info(config, args.ref)
        elif command == "history":
            command_history(config, args.path)
        elif command == "restore":
            command_restore(config, args.ref, args.output, args.days, args.tier, args.dry_run)
        elif command == "restore-status":
            command_restore_status(config, args.ref)
        elif command == "download":
            command_download_restored(config, args.ref, args.output, args.overwrite)
        elif command == "test-restore":
            command_test_restore(config, args.ref, args.dry_run)
        elif command == "restore-dir":
            return command_restore_dir(config, args.directory, args.output, args.days, args.tier,
                                       args.dry_run, args.overwrite, args.snapshot,
                                       args.include_missing, False)
        elif command == "restore-status-dir":
            return command_restore_dir(config, args.directory, args.output, None, None,
                                       False, False, args.snapshot, args.include_missing, True)
        elif command == "restore-all":
            return command_restore_all(config, args.output, args.days, args.tier, args.dry_run,
                                       args.overwrite, args.include_missing)
        elif command == "verify":
            command_verify(config, args.limit, args.full, args.days, args.tier)
        elif command == "manifests":
            command_manifests(config)
        elif command == "download-manifests":
            command_download_manifests(config)
        elif command == "retry-manifests":
            command_retry_manifests(config)
        elif command == "rebuild-catalogue":
            command_rebuild_catalogue(config, args.from_s3)
        elif command == "cache-clean":
            command_cache_clean(config, args.dry_run)
        else:
            parser.error("Unknown command.")
        return 0

    except KeyboardInterrupt:
        print()
        print("Interrupted. Re-running the same command resumes safely.")
        return 130

    except (BotoCoreError, ClientError, ArchiveAWSError) as exc:
        logger.exception("AWS error")
        message = str(exc) if isinstance(exc, ArchiveAWSError) else aws_error_message("AWS interaction", exc)
        # Deliberately NOT marking catalogue rows as errors here.
        print()
        print(f"AWS ERROR: {message}")
        print()
        return 2

    except Exception as exc:
        logger.exception("Fatal error")
        print()
        print(f"ERROR: {exc}")
        print()
        return 1

    finally:
        if lock is not None:
            lock.release()


if __name__ == "__main__":
    sys.exit(main())

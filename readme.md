# Personal S3 Glacier Deep Archive

A standalone Python command-line tool for creating an append-only
archive of a local directory tree in Amazon S3, using **S3 Glacier Deep
Archive** by default.

Version 2.0 archives each directory as one or more ZIP objects rather
than uploading every file as a separate S3 object. It keeps a local
SQLite catalogue and recovery manifests, supports integrity checks, and
can restore individual files, directories, or the complete archive.

> **Status:** Personal-use tool shared in the hope that others find it
> useful and improve it. Review and test it carefully before trusting it
> with important data. Contributions and issue reports are welcome. 

## Features

-   **Directory-based archives:** files directly inside a directory are
    packed into ZIP archives and uploaded as S3 objects.
-   **Large-directory splitting:** large directories are split into
    multiple ZIP parts on file boundaries.
-   **Append-only behaviour:** the script does not delete or modify
    source files and does not delete S3 objects.
-   **Content-addressed storage:** archive objects are keyed by their
    SHA-256 digest.
-   **Incremental scanning:** a local SQLite catalogue tracks files,
    archive versions, and upload state.
-   **Integrity checks:** SHA-256 hashes are calculated for source
    files; verification can check S3 metadata/checksums or perform a
    full restore-and-hash check.
-   **Resumable restores:** repeat a restore command to continue as
    Glacier objects become available; already restored and verified
    files are skipped.
-   **Recovery manifests:** manifests are stored locally and in S3 so
    the catalogue can be rebuilt.
-   **Legacy support:** per-file objects created by version 1.x remain
    supported and restorable.
-   **Dry runs:** scan, upload, and restore operations offer simulation
    modes.

## How it works

1.  `scan` walks the configured source directory and records file
    metadata and hashes.
2.  `upload` groups files by directory, builds ZIP archive parts, and
    uploads them to S3.
3.  The ZIP objects use the configured storage class (default:
    `DEEP_ARCHIVE`).
4.  Batch manifests are retained in S3 using the `STANDARD` storage
    class so they can be read without a Glacier restore.
5.  The local SQLite database provides a searchable catalogue. If it is
    lost, it can be rebuilt from the manifests.
6.  To restore data, the tool requests a temporary Glacier restore copy,
    waits for availability, downloads the archive, verifies it, and
    extracts the requested files.

The tool is designed as a personal archive utility, not as a managed
backup service.

## Requirements

-   Python **3.9 or newer**
-   An AWS account and an S3 bucket
-   AWS credentials configured through the standard AWS credential chain
-   Python package: `boto3`

Install the dependency:

``` bash
python -m pip install boto3
```

## Installation

Clone the repository:

``` bash
git clone https://github.com/schucan/Personal-Glacier-Archive.git
cd Personal-Glacier-Archive
```

Place the script in the repository as `archive.py`.

You can also download `archive.py` directly. No package build or
installation is required.

## AWS credentials and permissions

The script uses `boto3` and the normal AWS credential chain. **AWS
credentials are not stored in `archive-config.json`.**

Configure credentials using an IAM role, AWS profile, environment
variables, or another supported AWS credential provider. For example,
with an AWS CLI profile:

``` bash
aws configure --profile personal-archive
```

Then select that profile when running the script:

``` bash
AWS_PROFILE=personal-archive python archive.py doctor
```

On PowerShell:

``` powershell
$env:AWS_PROFILE = "personal-archive"
python archive.py doctor
```

Use a dedicated IAM identity with access limited to the archive bucket
and required operations. The script's introductory docstring contains an
example IAM policy. **Do not copy that example unchanged:** replace its
example bucket name (`my-private-glacier`) with your own bucket name, and
review the permissions against your deployment. The example includes
bucket creation and bucket-configuration permissions because the tool
can create a bucket and configure public-access blocking and default
encryption.

The policy needs to account for the operations used by the script,
including:

-   S3 bucket discovery/listing and location/configuration checks
-   Object upload, download, and metadata/checksum inspection
-   Glacier restore requests
-   Multipart upload aborts
-   Manifest listing and retrieval

If you create and configure the bucket yourself, you may be able to
remove bucket-creation and bucket-configuration permissions. Apply least
privilege and validate the policy in your own AWS account.

## First run

Start the interactive configuration wizard:

``` bash
python archive.py init
```

It asks for:

-   AWS region
-   S3 bucket name
-   Local source directory
-   Multipart upload part size
-   S3 storage class (defaults to `DEEP_ARCHIVE`)
-   Optional S3 key prefix
-   Default Glacier restore duration and tier

The wizard creates the local configuration and SQLite catalogue. Review
`archive-config.json` before proceeding.

Run the diagnostics:

``` bash
python archive.py doctor
```

Then scan, upload, and verify:

``` bash
python archive.py scan --dry-run
python archive.py scan
python archive.py upload --dry-run
python archive.py upload
python archive.py verify
```

For a byte-level verification, use:

``` bash
python archive.py verify --full
```

A full verification may submit Glacier restore requests and incur AWS
retrieval and transfer charges. If restores are still pending, run the
command again later.

## Typical ongoing workflow

After adding or changing files in the source directory:

``` bash
python archive.py scan
python archive.py upload
python archive.py verify
```

The tool is append-only: it records new content and historical versions
rather than deleting old S3 objects.

## Command reference

Run:

``` bash
python archive.py --help
```

### Setup and diagnostics

``` bash
python archive.py init
python archive.py doctor
```

### Scan and upload

``` bash
python archive.py scan
python archive.py scan --dry-run
python archive.py scan --rehash
python archive.py upload
python archive.py upload --dry-run
```

`--rehash` ignores cached hashes and hashes every file again.

### Browse the catalogue

``` bash
python archive.py list
python archive.py list --all
python archive.py list --files
python archive.py list --legacy
python archive.py search "holiday"
python archive.py info A123
python archive.py info F4567
python archive.py history "Documents/Work/ProjectA"
```

Reference types:

-   `A12` --- an archive part (one ZIP object)
-   `F345` --- a file stored inside a ZIP archive
-   `L67` or `67` --- a legacy version 1.x per-file object

### Restore data

Restore a directory:

``` bash
python archive.py restore-dir "Documents/Work/ProjectA" --output ./restored
python archive.py restore-status-dir "Documents/Work/ProjectA"
```

Restore the complete current source tree:

``` bash
python archive.py restore-all --output ./restored
```

Restore a historical directory snapshot:

``` bash
python archive.py restore-dir "Photos" --snapshot 3f2a9c1b --output ./restored
```

Restore one archive part or file:

``` bash
python archive.py restore A12
python archive.py restore F345
python archive.py restore-status F345
python archive.py download F345 --output ./restored
```

`--output` is a directory. Files are written below it using their
original relative paths. The default output directory is `./restored`.

The first restore command submits a Glacier restore request. Retrieval
is asynchronous; check status and repeat the restore command when the
object is ready. Restored copies are temporary, for the configured
number of days.

A real one-day restore test is available:

``` bash
python archive.py test-restore A12
```

### Verify archive integrity

``` bash
python archive.py verify
python archive.py verify --limit 10
python archive.py verify --full
```

-   Default `verify` checks S3 object existence, size, storage class,
    and available S3 checksum metadata. It does not download the object.
-   `verify --full` restores if necessary, downloads the ZIP, and
    calculates SHA-256 for the ZIP and every file inside it.
-   If a restore is pending, run full verification again later.

### Manifests and catalogue recovery

``` bash
python archive.py manifests
python archive.py download-manifests
python archive.py retry-manifests
python archive.py rebuild-catalogue
python archive.py rebuild-catalogue --from-s3
```

The catalogue can be rebuilt from local `manifests/` files or by
downloading manifests from S3 first. Recovered entries are marked as
recovered until `verify` confirms them against S3.

### Cache

``` bash
python archive.py cache-clean
python archive.py cache-clean --dry-run
```

This removes temporary ZIP builds and downloaded ZIPs from the archive
cache. It does not remove source files or S3 objects.

## Configuration

`archive-config.json` is generated by `init`. Important settings
include:

  ------------------------------------------------------------------------------------
  Setting                                                Default Purpose
  --------------------------------- ---------------------------- ---------------------
  `aws_region`                                       interactive AWS region

  `bucket`                                           interactive S3 bucket name

  `source_directory`                                 interactive Local directory tree
                                                                 to archive

  `storage_class`                                 `DEEP_ARCHIVE` Storage class for
                                                                 archive objects

  `upload_part_size_mb`                                     `16` Multipart upload part
                                                                 size

  `s3_prefix`                                              empty Optional prefix for
                                                                 objects in the bucket

  `exclude_directories`                   `.git`, `.thumbnails`, Directory names
                                     `Thumbs.db`, `$RECYCLE.BIN` excluded from
                                                                 scanning

  `exclude_extensions`                                     empty File extensions
                                                                 excluded from
                                                                 scanning

  `restore.default_days`                                     `7` Default duration for
                                                                 restored copies

  `restore.default_tier`                              `Standard` Default restore tier
                                                                 (`Standard` or
                                                                 `Bulk`)

  `archive_target_size_mb`                                 `250` Target ZIP archive
                                                                 size

  `archive_max_size_mb`                                   `1000` Maximum ZIP archive
                                                                 size

  `archive_compression`                                   `auto` ZIP compression mode:
                                                                 `auto`, `store`, or
                                                                 `deflate`

  `archive_cache_directory`                      `archive-cache` Temporary
                                                                 archive/download
                                                                 cache

  `verify_files_after_extraction`                         `true` Verify extracted file
                                                                 contents

  `preserve_empty_directories`                            `true` Preserve empty
                                                                 directories

  `trust_mtime_cache`                                     `true` Allow cached hashes
                                                                 when file metadata
                                                                 permits

  `consolidate_legacy`                                   `false` Legacy consolidation
                                                                 setting
  ------------------------------------------------------------------------------------

The script validates configuration values and fills in defaults for
optional settings. The cache directory must not be inside the source
directory or contain it.

## Files created at runtime

The following are created next to `archive.py`:

  Path                    Purpose
  ----------------------- ------------------------------------------
  `archive-config.json`   Local configuration
  `archive.sqlite3`       SQLite catalogue
  `archive.log`           Log file
  `archive.lock`          Process lock to prevent concurrent runs
  `manifests/`            Local copies of batch manifests
  `archive-cache/`        Temporary ZIP builds and downloaded ZIPs

Keep the catalogue and manifests safe. The S3 manifests are the recovery
source if the local SQLite catalogue is lost.

Do not commit personal configuration, catalogues, logs, manifests,
credentials, or source data to a public repository. A suggested
`.gitignore` is included below.

## Cost and operational considerations

Amazon S3 Glacier Deep Archive is intended for long-term, rarely
accessed data. Consider the following before using it:

-   Uploads, storage, requests, retrieval, and data transfer can incur
    AWS charges.
-   Deep Archive has a **180-day minimum storage duration**; deleting or
    overwriting archived objects before the minimum can incur prorated
    charges.
-   Restores are not immediate. Retrieval tier affects both retrieval
    time and cost.
-   Restored copies are temporary and expire after the requested number
    of days.
-   ZIP creation requires local disk space in the configured cache
    directory.
-   Full verification downloads data and can incur retrieval and
    transfer costs.
-   AWS pricing and service behaviour can change. Check current AWS
    pricing and S3 Glacier documentation before relying on cost
    estimates.

The script deliberately does not delete S3 objects. This reduces the
risk of accidental deletion, but it also means storage use can grow over
time.

## Important limitations and safety notes

-   This is a standalone personal tool, not a substitute for a tested
    enterprise backup system.
-   The source files are not modified or removed by the script, but you
    remain responsible for protecting the local catalogue,
    configuration, and manifests.
-   A successful upload is not the same as a tested restore.
    Periodically test restoring representative files and directories.
-   Keep a copy of the script and the recovery manifests somewhere
    independent of the machine holding the source data.
-   Do not assume that a local SQLite database alone is sufficient for
    disaster recovery.
-   Review the IAM permissions and bucket settings before use.
-   Run dry-run commands first and verify the configured source
    directory and bucket carefully.
-   Never commit AWS credentials or private archive metadata to GitHub.

## Suggested `.gitignore`

``` gitignore
# Personal configuration and local catalogue
archive-config.json
archive.sqlite3*
archive.log
archive.lock
catalogue-backup-*/

# Local manifests and temporary data
manifests/
archive-cache/
restored/

# Python
__pycache__/
*.py[cod]
.venv/
venv/
```

If you intentionally want to publish sample configuration or test
manifests, create sanitized examples that contain no personal paths,
bucket names, account identifiers, or private filenames.

## Contributing

Contributions are welcome. Please:

1.  Open an issue describing the problem or proposed improvement.
2.  Keep changes focused and document new commands or configuration
    options.
3.  Test with dry runs and, where possible, a non-production S3 bucket.
4.  Never include real AWS credentials, private data, or personal
    manifests in issues or pull requests.

## License

This project is licensed under the GNU General Public License v3.0 or later (GPL-3.0-or-later). You are free to use, study, modify, and redistribute this software, including commercially, provided that distributed modified versions remain available under the same license. Contributions and improvements are welcome.

## Acknowledgements

Built for personal long-term archiving with Python, `boto3`, SQLite, ZIP
archives, SHA-256 checksums, and Amazon S3 Glacier Deep Archive.

"""
rclone Encryption Pipeline
DDL or Google Drive source → Encrypted → Google Drive destination

Run order: configure the variables in the CONFIG section below, then
execute the script. Steps run automatically: install → configure →
build rclone.conf → verify connections → run pipeline → verify destination.
"""

# ══════════════════════════════════════════════════════════════════════════════
# CONFIG — edit these before running
# ══════════════════════════════════════════════════════════════════════════════

# Source type: "Direct Download Link (DDL)" or "Google Drive"
SOURCE_TYPE = "Direct Download Link (DDL)"

# ── DDL settings (used when SOURCE_TYPE == "Direct Download Link (DDL)") ──────
# Full URL to the file
DDL_URL = "https://example.com/path/to/your_file.zip"
# Authorization header for gated links, e.g. "Bearer YOUR_TOKEN". Leave "" for public.
DDL_AUTH_HEADER = ""

# ── Google Drive source settings (used when SOURCE_TYPE == "Google Drive") ───
# Path relative to your source Drive root, e.g. "my_folder/file.zip"
GDRIVE_SOURCE_PATH = "your_folder/your_large_file.zip"
# Full JSON from: rclone authorize "drive" --client-id ID --client-secret SECRET
SOURCE_TOKEN_JSON_RAW = ""

# ── Google Cloud API credentials ──────────────────────────────────────────────
# Full JSON from console.cloud.google.com → Credentials → OAuth 2.0 Client ID
# Looks like: {"installed":{"client_id":"...","client_secret":"...",...}}
GOOGLE_CREDENTIALS_JSON = ""

# ── Destination Google Drive token ────────────────────────────────────────────
# Full JSON from: rclone authorize "drive" --client-id ID --client-secret SECRET
DEST_TOKEN_JSON_RAW = ""

# ── Output location ───────────────────────────────────────────────────────────
# Root folder on destination Drive. Leave "" for Drive root.
DEST_DRIVE_ROOT_FOLDER = "MyEncryptedVault"
# Subfolder inside the encrypted remote. Leave "" for crypt remote root.
DEST_FOLDER_IN_REMOTE = "encrypted_backups"
# Filename override. Leave "" to auto-detect from the source.
DEST_FILENAME_OVERRIDE = ""

# ── Encryption ────────────────────────────────────────────────────────────────
# Password and salt are the ONLY things that can decrypt your files.
# Back them up somewhere safe before running.
CRYPT_PASSWORD = ""
CRYPT_SALT = ""
# Encrypt filenames on the destination Drive?
ENCRYPT_FILENAMES = False
# Encrypt folder names on the destination Drive?
ENCRYPT_DIRECTORIES = False

# ══════════════════════════════════════════════════════════════════════════════
# END CONFIG
# ══════════════════════════════════════════════════════════════════════════════

import json
import os
import re
import shutil
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

import psutil

# ── RAM workspace ─────────────────────────────────────────────────────────────
CONFIG_DIR  = "/dev/shm/rclone_config"
CACHE_DIR   = "/dev/shm/rclone_cache"
CONFIG_PATH = f"{CONFIG_DIR}/rclone.conf"


# ── Utilities ─────────────────────────────────────────────────────────────────

def _sh(cmd, check=True):
    r = subprocess.run(cmd, shell=True, text=True,
                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    if r.stdout.strip():
        print(r.stdout.strip())
    if check and r.returncode != 0:
        raise RuntimeError(f"Failed (exit {r.returncode}): {cmd}")
    return r.stdout.strip()


def _parse_credentials(raw):
    """Parse a Google Cloud client-secret JSON into (client_id, client_secret)."""
    raw = raw.strip()
    try:
        obj = json.loads(raw)
    except json.JSONDecodeError as e:
        raise ValueError(f"API credentials is not valid JSON: {e}")
    if "installed" in obj:
        obj = obj["installed"]
    elif "web" in obj:
        obj = obj["web"]
    client_id     = obj.get("client_id", "")
    client_secret = obj.get("client_secret", "")
    if not client_id or not client_secret:
        raise ValueError("Could not find client_id or client_secret in credentials JSON.")
    return client_id, client_secret


def _parse_token(raw, label):
    """Return the full compact token JSON string for rclone."""
    raw = raw.strip()
    try:
        obj = json.loads(raw)
    except json.JSONDecodeError as e:
        raise ValueError(f"{label} is not valid JSON: {e}")
    if "refresh_token" not in obj:
        raise ValueError(f"{label} JSON has no refresh_token field.")
    return json.dumps(obj)


def _filename_from_ddl(url, auth_header=""):
    """Try to detect a filename from a DDL URL via HEAD request."""
    try:
        req = urllib.request.Request(url, method="HEAD")
        if auth_header:
            k, v = auth_header.split(":", 1)
            req.add_header(k.strip(), v.strip())
        with urllib.request.urlopen(req, timeout=15) as resp:
            cd = resp.headers.get("Content-Disposition", "")
            if cd:
                m = re.search(r"filename\*=(?:UTF-8'')?([^;\n]+)", cd, re.IGNORECASE)
                if not m:
                    m = re.search(r"filename=[\"']?([^\"';\n]+)[\"']?", cd, re.IGNORECASE)
                if m:
                    name = urllib.parse.unquote(m.group(1).strip().strip('"'))
                    if name:
                        return name, "Content-Disposition header"
    except Exception:
        pass
    parsed = urllib.parse.urlparse(url)
    name = urllib.parse.unquote(os.path.basename(parsed.path.rstrip("/")).split("?")[0])
    return (name or "downloaded_file"), "URL path"


def _obscure(p):
    r = subprocess.run(["rclone", "obscure", p], capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"rclone obscure failed: {r.stderr.strip()}")
    return r.stdout.strip()


def _stream_pipe(pipe):
    for line in iter(pipe.readline, ""):
        line = line.rstrip("\r\n")
        if line.strip():
            print(line, flush=True)


def run_rclone(cmd_args, extra_flags=None):
    base_flags = [
        "--config",               CONFIG_PATH,
        "--cache-dir",            CACHE_DIR,
        "--buffer-size",          "9728M",
        "--drive-chunk-size",     "256M",
        "--transfers",            "1",
        "--checkers",             "1",
        "--no-traverse",
        "--multi-thread-streams", "0",
        "--retries",              "3",
        "--low-level-retries",    "5",
        "--drive-stop-on-upload-limit",
        "--stats",                "15s",
        "--log-level",            "INFO",
        "--stats-one-line",
    ]
    full_cmd = ["rclone"] + cmd_args + base_flags + (extra_flags or [])
    print("-" * 60)
    process = subprocess.Popen(
        full_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, bufsize=1, universal_newlines=True,
    )
    t_out = threading.Thread(target=_stream_pipe, args=(process.stdout,))
    t_err = threading.Thread(target=_stream_pipe, args=(process.stderr,))
    t_out.daemon = t_err.daemon = True
    t_out.start()
    t_err.start()
    return_code = process.wait()
    t_out.join(timeout=10)
    t_err.join(timeout=10)
    print("-" * 60)
    if return_code != 0:
        raise RuntimeError(f"rclone exited with code {return_code}.")
    print(f"rclone exited cleanly (code {return_code})")
    return return_code


# ── Step 1 — Install rclone ───────────────────────────────────────────────────

def step1_install():
    print("Installing rclone...")
    _sh("curl -fsSL https://rclone.org/install.sh | sudo bash")
    ver = _sh("rclone version").splitlines()[0]
    print(f"OK: {ver}")

    for d in (CONFIG_DIR, CACHE_DIR):
        os.makedirs(d, exist_ok=True)

    print("RAM workspace ready.")
    print(f"  Config : {CONFIG_PATH}")
    print(f"  Cache  : {CACHE_DIR}")


# ── Step 2 — Summarise source config ─────────────────────────────────────────

def step2_summarise_source():
    print("Source configuration:")
    if SOURCE_TYPE == "Direct Download Link (DDL)":
        print(f"  Mode   : DDL")
        print(f"  URL    : {DDL_URL[:80]}")
        if DDL_AUTH_HEADER:
            print("  Header : set")
    else:
        print(f"  Mode   : Google Drive")
        print(f"  Path   : gdrive_source:{GDRIVE_SOURCE_PATH}")
        print(f"  Token  : {'OK (set)' if SOURCE_TOKEN_JSON_RAW else 'NOT SET'}")


# ── Step 3 — Summarise destination config ────────────────────────────────────

def step3_summarise_dest():
    print("Destination configuration:")
    print(f"  API credentials : {'OK (set)' if GOOGLE_CREDENTIALS_JSON else 'NOT SET'}")
    print(f"  Dest token      : {'OK (set)' if DEST_TOKEN_JSON_RAW else 'NOT SET'}")
    print(f"  Drive root      : {DEST_DRIVE_ROOT_FOLDER or '(Drive root)'}")
    print(f"  Filename        : {DEST_FILENAME_OVERRIDE or '(auto from source)'}")


# ── Step 4 — Summarise encryption config ─────────────────────────────────────

def step4_summarise_encryption():
    print("Encryption settings:")
    print(f"  Password   : {'OK (set)' if len(CRYPT_PASSWORD) >= 8 else 'WARNING: too short or empty'}")
    print(f"  Salt       : {'OK (set)' if len(CRYPT_SALT) >= 8 else 'WARNING: too short or empty'}")
    print(f"  Filenames  : {'encrypted' if ENCRYPT_FILENAMES else 'plaintext'}")
    print(f"  Folders    : {'encrypted' if ENCRYPT_DIRECTORIES else 'plaintext'}")
    if len(CRYPT_PASSWORD) < 8 or len(CRYPT_SALT) < 8:
        print()
        print("  Please set a strong password and salt before continuing.")
        raise SystemExit("Weak/empty password or salt. Fix and re-run.")


# ── Step 5 — Build rclone.conf & verify connections ──────────────────────────

def step5_build_and_verify():
    # Validate required fields
    errors = []
    if not GOOGLE_CREDENTIALS_JSON:
        errors.append("API credentials JSON is empty")
    if not DEST_TOKEN_JSON_RAW:
        errors.append("Destination token JSON is empty")
    if not CRYPT_PASSWORD:
        errors.append("Encryption Password is empty")
    if not CRYPT_SALT:
        errors.append("Encryption Salt is empty")
    if SOURCE_TYPE == "Google Drive" and not SOURCE_TOKEN_JSON_RAW:
        errors.append("Source token JSON is empty")
    if SOURCE_TYPE == "Direct Download Link (DDL)" and not DDL_URL.startswith("http"):
        errors.append("DDL URL looks invalid")
    if errors:
        for e in errors:
            print(f"[MISSING] {e}")
        raise SystemExit("Fill in the missing fields and re-run.")

    # Parse credentials and tokens
    try:
        google_client_id, google_client_secret = _parse_credentials(GOOGLE_CREDENTIALS_JSON)
        print(f"[OK] API credentials parsed. Client ID: {google_client_id[:30]}...")
    except ValueError as e:
        raise SystemExit(f"[FAIL] {e}")

    try:
        dest_token_str = _parse_token(DEST_TOKEN_JSON_RAW, "Destination token")
        print("[OK] Destination token parsed.")
    except ValueError as e:
        raise SystemExit(f"[FAIL] {e}")

    src_token_str = None
    if SOURCE_TYPE == "Google Drive":
        try:
            src_token_str = _parse_token(SOURCE_TOKEN_JSON_RAW, "Source token")
            print("[OK] Source token parsed.")
        except ValueError as e:
            raise SystemExit(f"[FAIL] {e}")

    print()

    # Auto-detect destination filename
    if DEST_FILENAME_OVERRIDE.strip():
        dest_filename = DEST_FILENAME_OVERRIDE.strip()
        print(f"Filename : {dest_filename} (manual override)")
    elif SOURCE_TYPE == "Direct Download Link (DDL)":
        dest_filename, src_label = _filename_from_ddl(DDL_URL, DDL_AUTH_HEADER)
        print(f"Filename : {dest_filename} (auto from {src_label})")
    else:
        dest_filename = os.path.basename(GDRIVE_SOURCE_PATH.rstrip("/"))
        print(f"Filename : {dest_filename} (auto from source path)")

    dest_sub = (DEST_FOLDER_IN_REMOTE + "/") if DEST_FOLDER_IN_REMOTE else ""
    dest_path = f"gdrive_crypt:{dest_sub}{dest_filename}"
    print(f"Dest     : {dest_path}")
    print()

    # Obscure passwords
    print("Obscuring passwords...")
    obs_password = _obscure(CRYPT_PASSWORD)
    obs_salt     = _obscure(CRYPT_SALT)

    # Build rclone.conf
    fname_enc  = "standard" if ENCRYPT_FILENAMES else "off"
    dir_enc    = "true" if ENCRYPT_DIRECTORIES else "false"
    crypt_base = f"gdrive_dest:{DEST_DRIVE_ROOT_FOLDER}" if DEST_DRIVE_ROOT_FOLDER else "gdrive_dest:"

    conf_lines = []
    if SOURCE_TYPE == "Google Drive":
        conf_lines += [
            "[gdrive_source]", "type = drive", "scope = drive.readonly",
            f"client_id = {google_client_id}", f"client_secret = {google_client_secret}",
            f"token = {src_token_str}", "",
        ]
    conf_lines += [
        "[gdrive_dest]", "type = drive", "scope = drive",
        f"client_id = {google_client_id}", f"client_secret = {google_client_secret}",
        f"token = {dest_token_str}", "",
        "[gdrive_crypt]", "type = crypt", f"remote = {crypt_base}",
        f"filename_encryption = {fname_enc}", f"directory_name_encryption = {dir_enc}",
        f"password = {obs_password}", f"password2 = {obs_salt}", "",
    ]
    with open(CONFIG_PATH, "w") as fh:
        fh.write("\n".join(conf_lines))
    print(f"rclone.conf written to RAM: {CONFIG_PATH}")
    print()

    # Connectivity tests
    remotes = [("gdrive_dest", "gdrive_dest:")]
    if SOURCE_TYPE == "Google Drive":
        remotes.insert(0, ("gdrive_source", "gdrive_source:"))

    all_ok = True
    for name, remote in remotes:
        t = subprocess.run(
            ["rclone", "about", remote, "--config", CONFIG_PATH, "--json"],
            capture_output=True, text=True,
        )
        if t.returncode == 0:
            try:
                info   = json.loads(t.stdout)
                total  = info.get("total", 0) / 1024**3
                used   = info.get("used",  0) / 1024**3
                free   = info.get("free",  0) / 1024**3
                print(f"[OK] {name}: {used:.1f} GB used / {total:.1f} GB total ({free:.1f} GB free)")
            except Exception:
                print(f"[OK] {name}: connected")
        else:
            print(f"[FAIL] {name}: {t.stderr.strip()[:120]}")
            all_ok = False

    print()
    if all_ok:
        print("All connections OK. Proceeding to pipeline.")
    else:
        raise SystemExit("One or more connections failed. Check your token JSON values.")

    return dest_path


# ── Step 6 — Run encryption pipeline ─────────────────────────────────────────

def step6_run_pipeline(dest_path):
    """
    NOTE — The "double progress" quirk:
    rclone tracks download and upload as separate I/O phases, so progress
    hits 100% twice:

        Transferred: 68.000 GiB / 68.000 GiB, 100%  ← download done
        Transferred: 68.000 GiB / 136.000 GiB, 50%  ← upload starts
        Transferred: 136.000 GiB / 136.000 GiB, 100% ← upload done

    Do NOT stop the script when it first hits 100%. Wait for TRANSFER COMPLETE.
    """
    print("=" * 60)
    print("PRE-FLIGHT CHECKS")
    print("=" * 60)
    pf_errors = []

    # RAM check
    mem      = psutil.virtual_memory()
    avail_gb = mem.available / 1024**3
    total_gb = mem.total / 1024**3
    print(f"RAM     : {avail_gb:.1f} GB free of {total_gb:.1f} GB total")
    if avail_gb < 4:
        pf_errors.append(f"Low RAM: only {avail_gb:.1f} GB free.")

    # /dev/shm check
    shm_free = shutil.disk_usage("/dev/shm").free / 1024**3
    print(f"/dev/shm: {shm_free:.1f} GB free")

    # Config check
    if os.path.exists(CONFIG_PATH):
        print(f"Config  : {CONFIG_PATH} [OK]")
    else:
        pf_errors.append("rclone.conf missing — run step 5 first.")
        print("Config  : NOT FOUND [FAIL]")

    # rclone binary
    bin_path = shutil.which("rclone")
    if bin_path:
        print(f"rclone  : {bin_path} [OK]")
    else:
        pf_errors.append("rclone not found — run step 1 first.")
        print("rclone  : NOT FOUND [FAIL]")

    # Source check
    if SOURCE_TYPE == "Direct Download Link (DDL)":
        print("Source  : DDL")
        try:
            req = urllib.request.Request(DDL_URL, method="HEAD")
            if DDL_AUTH_HEADER:
                k, v = DDL_AUTH_HEADER.split(":", 1)
                req.add_header(k.strip(), v.strip())
            with urllib.request.urlopen(req, timeout=15) as resp:
                cl     = resp.headers.get("Content-Length")
                status = resp.status
            if cl:
                print(f"  URL   : HTTP {status}, size: {int(cl)/1024**3:.3f} GB [OK]")
            else:
                print(f"  URL   : HTTP {status}, size unknown [OK]")
        except urllib.error.HTTPError as e:
            if e.code == 405:
                print("  URL   : reachable (server rejected HEAD) [OK]")
            else:
                pf_errors.append(f"DDL URL returned HTTP {e.code}")
                print(f"  URL   : HTTP {e.code} [FAIL]")
        except Exception as e:
            pf_errors.append(f"DDL unreachable: {e}")
            print(f"  URL   : unreachable [FAIL] — {e}")
    else:
        src_remote = f"gdrive_source:{GDRIVE_SOURCE_PATH}"
        print(f"Source  : {src_remote}")
        ls = subprocess.run(
            ["rclone", "lsf", src_remote, "--config", CONFIG_PATH],
            capture_output=True, text=True,
        )
        if ls.returncode == 0 and ls.stdout.strip():
            print("  File  : found [OK]")
        else:
            pf_errors.append(f"Source file not found: {src_remote}")
            print("  File  : NOT FOUND [FAIL]")

    print(f"Dest    : {dest_path}")
    print("=" * 60)

    if pf_errors:
        for e in pf_errors:
            print(f"[FAIL] {e}")
        raise SystemExit("Fix the issues above and re-run.")

    print("All checks passed.")
    print()
    print("ENCRYPTION PIPELINE STARTING")
    print(f"  Source : {'DDL' if SOURCE_TYPE == 'Direct Download Link (DDL)' else 'gdrive_source:' + GDRIVE_SOURCE_PATH}")
    print(f"  Dest   : {dest_path}")
    print("  RAM    : 9728 MiB buffer | 256 MiB Drive chunks")
    print("  Note   : progress hits 100% TWICE — this is normal, wait for TRANSFER COMPLETE!")
    print()

    t0 = time.time()

    if SOURCE_TYPE == "Direct Download Link (DDL)":
        header_flags = ["--header", DDL_AUTH_HEADER] if DDL_AUTH_HEADER else []
        run_rclone(
            ["copyurl", DDL_URL, dest_path, "--auto-filename=false"],
            extra_flags=header_flags or None,
        )
    else:
        run_rclone(["copyto", f"gdrive_source:{GDRIVE_SOURCE_PATH}", dest_path])

    elapsed = time.time() - t0
    mins = int(elapsed // 60)
    secs = int(elapsed % 60)
    print()
    print("=" * 60)
    print("TRANSFER COMPLETE")
    print(f"  Time elapsed : {mins}m {secs}s")
    print(f"  Destination  : {dest_path}")
    print("=" * 60)

    return dest_path


# ── Optional — Verify destination ────────────────────────────────────────────

def verify_destination():
    remote_crypt = f"gdrive_crypt:{DEST_FOLDER_IN_REMOTE}" if DEST_FOLDER_IN_REMOTE else "gdrive_crypt:"
    remote_raw   = f"gdrive_dest:{DEST_DRIVE_ROOT_FOLDER}"  if DEST_DRIVE_ROOT_FOLDER  else "gdrive_dest:"

    def _ls(remote):
        r = subprocess.run(
            ["rclone", "ls", remote, "--config", CONFIG_PATH, "--max-depth", "2"],
            capture_output=True, text=True,
        )
        return r.stdout.strip() if r.returncode == 0 else f"Error: {r.stderr.strip()}"

    print("Decrypted view (logical filenames via gdrive_crypt):")
    print(_ls(remote_crypt) or "  (empty)")
    print()
    print(f"Raw view on destination Drive ({remote_raw}):")
    print(_ls(remote_raw) or "  (empty)")


# ── Main ──────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    step1_install()
    print()
    step2_summarise_source()
    print()
    step3_summarise_dest()
    print()
    step4_summarise_encryption()
    print()
    dest_path = step5_build_and_verify()
    print()
    step6_run_pipeline(dest_path)
    print()
    verify_destination()

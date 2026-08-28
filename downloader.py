"""
downloader.py  —  FLAC playlist downloader (production-hardened)
Reads track names from .txt playlist files, searches Pirate Bay via APIBay,
peeks at torrent contents before adding, then streams only the matching .flac
file through qBittorrent with live speed monitoring and automatic fallback.
"""

import sys
sys.stdout.reconfigure(encoding="utf-8")

import os
import re
import time
import shutil
import signal
import unicodedata
import urllib.parse
import threading
import concurrent.futures
from pathlib import Path

import requests
import qbittorrentapi

QBIT_HOST       = "http://127.0.0.1:8080"
QBIT_USER       = "admin"
QBIT_PASS       = "adminadmin"

MAX_DOWNLOAD_TRIES  = 5     # real qBittorrent add+download attempts per track
MAX_PEEK_CANDIDATES = 25    # max API-peek candidates to inspect per track
MIN_SPEED_KB        = 30    # KB/s threshold — below this is "stalled"
LOW_SPEED_SECS      = 35    # continuous seconds at low speed before switching
API_RETRY_COUNT     = 3     # retries for every external HTTP call
API_RETRY_BACKOFF   = 2.0   # seconds between retries (doubles each attempt)
API_PEEK_DELAY      = 0.4   # seconds between f.php calls to avoid rate-limits
METADATA_WAIT_SECS  = 90    # max seconds to wait for torrent metadata
QBIT_RECONNECT_TRIES= 5     # reconnect attempts if qBittorrent drops mid-dl

# Pirate Bay category IDs — used to exclude video/image torrents from search
# 101 = Music (MP3, etc.)  |  104 = FLAC  |  0 = search all categories
CAT_MUSIC = "101"           # audio-only results, no TV episodes or movies
CAT_FLAC  = "104"           # FLAC-specific category (subset of Music)

# Preferred download quality order.
# The script always tries FLAC first. If every candidate fails,
# it retries the full search/download cycle accepting MP3 as a fallback.
PREFER_FLAC_THEN_MP3 = True

MAX_CONCURRENT_TRACKS = 10


# Module-level client reference so we can reconnect without passing it around
_qbit_client: qbittorrentapi.Client | None = None
_api_lock = threading.Lock()
_log_lock = threading.Lock()
_stop_event = threading.Event()


# ══════════════════════════════════════════════════════════════════════════════
#  UTILITIES
# ══════════════════════════════════════════════════════════════════════════════

def _http_get_with_retry(url: str, timeout: int = 10) -> requests.Response | None:
    """
    GET a URL with exponential-backoff retries.
    Returns the Response on success, None if all attempts fail.
    """
    delay = API_RETRY_BACKOFF
    for attempt in range(1, API_RETRY_COUNT + 1):
        try:
            with _api_lock:
                resp = requests.get(url, timeout=timeout)
            resp.raise_for_status()
            return resp
        except requests.exceptions.HTTPError as e:
            # 5xx → worth retrying; 4xx (except 429) → pointless
            if resp.status_code in (429, 500, 502, 503, 504):
                pass
            else:
                return None
        except (requests.exceptions.ConnectionError,
                requests.exceptions.Timeout):
            pass
        except Exception:
            return None

        if attempt < API_RETRY_COUNT:
            time.sleep(delay)
            delay *= 2

    return None


def _normalize(text: str) -> str:
    """
    Produce a clean, lowercase, ASCII token string suitable for fuzzy matching.
    Steps:
      1. Remove parenthetical phrases like (feat. X), (Remaster), (Live at ...)
      2. Strip all punctuation (including hyphens which are PB exclusion ops)
      3. Decompose Unicode accents and drop non-ASCII (bôa → boa)
      4. Lowercase and collapse whitespace
    """
    text = re.sub(r"\([^)]*\)", " ", text)          # drop (feat. ...) etc.
    text = re.sub(r"[^\w\s]", " ", text)            # strip punctuation
    text = unicodedata.normalize("NFKD", text)
    text = text.encode("ascii", "ignore").decode("utf-8")
    text = text.lower()                             # ← FIX: was missing
    text = re.sub(r"\s+", " ", text).strip()
    return text


def _score_filename(fname: str, track_words: list[str]) -> int:
    """
    Fuzzy score: count how many track_words appear in the BASENAME of fname.
    Using the basename (not the full path) ensures folder names don't confuse
    the match when .flac files are nested deep inside album sub-directories.
    Extra tolerance: words like 'remaster', 'live', 'version' in the filename
    do NOT count against the score — we just ignore them.
    """
    # Extract just the filename portion from a full path like Artist/Album/01.flac
    basename = Path(fname).name
    clean    = re.sub(r"[^\w\s]", " ", basename).lower()
    return sum(1 for w in track_words if w in clean)


def _extract_artist_words(track_name: str) -> list[str]:
    """
    Pull the artist name out of a 'Artist - Title' formatted string and return
    its significant words (length > 2, normalized to ASCII lowercase).

    Examples:
      "HYBS - Tip Toe"                  → ["hybs"]
      "Drake - The Motion"              → ["drake"]
      "Mark Ronson - Uptown Funk ..."   → ["mark", "ronson"]
      "Vishal & Shekhar, ... - Kukkad"  → ["vishal", "shekhar"]

    Returns [] if no ' - ' separator is found (can't identify the artist).
    """
    if " - " not in track_name:
        return []
    artist_part = track_name.split(" - ", 1)[0]
    # Normalize: strip accents, punctuation, lowercase
    clean = _normalize(artist_part)
    return [w for w in clean.split() if len(w) > 2]


def torrent_title_has_artist(candidate: dict, track_name: str) -> bool:
    """
    Fast pre-filter: verify the ARTIST from the track name appears in the
    torrent's own title string before spending time on API peeks or downloads.

    This prevents "HYBS - Tip Toe" from matching Jason Derulo's "Tip Toe"
    single just because both contain the word "Tip Toe" in a filename.

    Strategy:
      - Extract artist words from the track name (e.g. ["hybs"])
      - Require at least ONE artist word to appear in the torrent title
      - If we can't identify an artist (no ' - ' in track name), pass through

    Returns True  → artist likely matches, worth investigating further
    Returns False → clearly a different artist, skip immediately
    """
    artist_words = _extract_artist_words(track_name)
    if not artist_words:
        return True   # No artist to check against — give benefit of the doubt

    torrent_title = _normalize(candidate.get("title", ""))
    matches = sum(1 for w in artist_words if w in torrent_title)

    # Require at least 1 artist word match. For single-word artists like
    # "HYBS" or "Drake" this is strict. For "Vishal & Shekhar" it's lenient.
    return matches >= 1


def parse_playlist_file(filepath: Path) -> list[str]:
    """
    Return non-blank, non-comment lines from a playlist .txt file.
    Uses 'utf-8-sig' encoding to silently strip the UTF-8 BOM that Windows
    Notepad writes at the start of files (which caused '\\ufeffHYBS' earlier).
    """
    tracks = []
    with open(filepath, "r", encoding="utf-8-sig", errors="ignore") as fh:
        for line in fh:
            line = line.strip()
            if line and not line.startswith("#"):
                tracks.append(line)
    return tracks


def sanitize_filename(name: str) -> str:
    """Strip characters that are illegal in Windows file/directory names."""
    return re.sub(r'[\\/*?:"<>|]', "", name).strip()


# ══════════════════════════════════════════════════════════════════════════════
#  QBITTORRENT
# ══════════════════════════════════════════════════════════════════════════════

def connect_qbittorrent() -> qbittorrentapi.Client:
    """Connect (and auth) to qBittorrent WebUI. Prompts user if unreachable."""
    global _qbit_client
    while True:
        try:
            client = qbittorrentapi.Client(
                host=QBIT_HOST, REQUESTS_ARGS={"timeout": 5}
            )
            try:
                client.auth_log_in(username=QBIT_USER, password=QBIT_PASS)
            except Exception:
                pass  # No-auth mode still works
            version = client.app.version
            print(f"\n[+] Successfully connected to qBittorrent v{version}!", flush=True)
            _qbit_client = client
            return client
        except Exception as e:
            input("\n[!] Could not connect to qBittorrent.\n[*] Please open qBittorrent, ensure the Web UI is enabled, and press ENTER to check again...")


def _qbit_call(fn, *args, **kwargs):
    """
    Call a qBittorrent API function with automatic reconnection.
    If qBittorrent drops connection mid-download, we transparently reconnect
    and retry the call rather than crashing the entire script.
    """
    global _qbit_client
    for attempt in range(QBIT_RECONNECT_TRIES):
        try:
            return fn(*args, **kwargs)
        except qbittorrentapi.exceptions.APIConnectionError:
            if attempt < QBIT_RECONNECT_TRIES - 1:
                print(f"\n    [!] qBittorrent connection lost. Reconnecting ({attempt+1}/{QBIT_RECONNECT_TRIES})...")
                time.sleep(3)
                try:
                    _qbit_client = connect_qbittorrent()
                    # Re-bind the function to the new client instance
                    fn = getattr(_qbit_client, fn.__name__)
                except Exception:
                    pass
            else:
                raise


# ══════════════════════════════════════════════════════════════════════════════
#  SEARCH & FILTERING
# ══════════════════════════════════════════════════════════════════════════════

def build_search_queries(track_name: str, ext: str = ".flac") -> list[str]:
    """
    Return an ordered list of Pirate Bay search queries (most specific first).
    Multiple fallbacks help surface obscure tracks that PB only indexes by
    album, or that live under a slightly different artist spelling.

    Pirate Bay quirks we handle:
      • Hyphens  →  exclusion operator, must be removed
      • Parens   →  noisy, removed
      • Accents  →  break PB's indexer, normalised to ASCII
    """
    base  = _normalize(track_name)   # e.g. "tame impala borderline"
    parts = base.split()
    ext_clean = ext.strip('.')       # "flac" or "mp3"

    queries = [base]                                # Q1: clean full name
    queries.append(base + f" {ext_clean}")          # Q2: + format hint

    # Q3: artist name only — crucial fallback for obscure tracks
    if " - " in track_name:
        artist_only = _normalize(track_name.split(" - ", 1)[0])
        if artist_only and artist_only not in queries:
            queries.append(artist_only)

    # De-duplicate while preserving order
    seen, unique = set(), []
    for q in queries:
        if q not in seen:
            seen.add(q)
            unique.append(q)
    return unique


def search_apibay(query: str, cat: str = CAT_MUSIC) -> list[dict]:
    """
    Query apibay.org and return a list of candidate dicts sorted by seeders.
    
    cat parameter filters by Pirate Bay category:
      CAT_MUSIC ("101") = Music only — eliminates TV episodes, movies, etc.
      CAT_FLAC  ("104") = FLAC-only uploads
      ""               = All categories (no filter)
    
    Includes exponential-backoff retries for network failures.
    """
    cat_suffix = f"&cat={cat}" if cat else ""
    url  = f"https://apibay.org/q.php?q={urllib.parse.quote(query)}{cat_suffix}"
    resp = _http_get_with_retry(url, timeout=10)
    if resp is None:
        print(f"    [!] Search failed for {query!r} (network error).")
        return []

    try:
        data = resp.json()
    except Exception:
        print(f"    [!] Search returned non-JSON for {query!r}.")
        return []

    if not isinstance(data, list) or not data or data[0].get("id") == "0":
        return []

    candidates = []
    for item in data:
        info_hash = item.get("info_hash", "")
        if not info_hash or info_hash == "0" * 40:
            continue
        title   = item.get("name", "Unknown")
        seeders = int(item.get("seeders", 0))
        trackers = [
            "udp://tracker.opentrackr.org:1337/announce",
            "udp://9.rarbg.com:2810/announce",
            "udp://tracker.openbittorrent.com:80/announce",
            "udp://exodus.desync.com:6969/announce",
            "udp://tracker.torrent.eu.org:451/announce"
        ]
        tr_string = "".join(f"&tr={urllib.parse.quote(t)}" for t in trackers)
        magnet  = (
            f"magnet:?xt=urn:btih:{info_hash}"
            f"&dn={urllib.parse.quote(title)}"
            f"{tr_string}"
        )
        candidates.append({
            "title":   title,
            "magnet":  magnet,
            "seeders": seeders,
            "id":      item.get("id"),
        })

    candidates.sort(key=lambda x: x["seeders"], reverse=True)
    return candidates


def _extract_fname(raw) -> str:
    """
    Safely extract a filename string from the various shapes apibay f.php
    returns: list, dict with numeric keys, or plain string.
    """
    if isinstance(raw, list) and raw:
        return str(raw[0])
    if isinstance(raw, dict):
        return str(raw.get("0", ""))
    if isinstance(raw, str):
        return raw
    return ""


def api_peek_has_track(candidate: dict, track_name: str, ext: str = ".flac") -> bool:
    """
    Use apibay.org/f.php to inspect the torrent's file list *before* adding it
    to qBittorrent, so we never ghost-download wrong albums.

    ext: the audio extension to look for — ".flac" (default) or ".mp3"

    Returns True  → torrent contains a plausible audio file matching the track
    Returns False → torrent is clearly wrong (wrong album, video, etc.)
    """
    torrent_id = candidate.get("id")
    if not torrent_id:
        return True

    time.sleep(API_PEEK_DELAY)

    resp = _http_get_with_retry(
        f"https://apibay.org/f.php?id={torrent_id}", timeout=6
    )
    if resp is None:
        return True

    try:
        files = resp.json()
    except Exception:
        return True

    if not isinstance(files, list):
        return True

    track_words = [w for w in _normalize(track_name).split() if len(w) > 2]
    if not track_words:
        return True

    audio_count = 0
    best_score  = 0

    for f in files:
        fname = _extract_fname(f.get("name"))
        if "filelist not found" in fname.lower():
            return True  # apibay is blind for this torrent; let qBittorrent verify it
        if not fname.lower().endswith(ext):
            continue
        audio_count += 1
        score = _score_filename(fname, track_words)
        if score > best_score:
            best_score = score

    if best_score > 0:
        return True     # At least one file matches the track name
    if audio_count == 1:
        return True     # Single-track release → trust blindly
    return False        # Multi-track, none named after our track → reject


# ══════════════════════════════════════════════════════════════════════════════
#  DOWNLOAD ENGINE
# ══════════════════════════════════════════════════════════════════════════════

def select_and_prioritise_flac(
    client: qbittorrentapi.Client,
    torrent_hash: str,
    track_name: str,
    ext: str = ".flac",
) -> str | None:
    """
    Wait for qBittorrent to fetch torrent metadata, then:
      1. Find the best-matching audio file (ext = ".flac" or ".mp3") by fuzzy-scoring
      2. Set priority=0 on all other files
      3. Set priority=1 on the chosen file

    Returns the selected file's internal relative path on success, None if failed.
    """
    track_words = [w for w in _normalize(track_name).split() if len(w) > 2]

    files      = []
    deadline   = time.time() + METADATA_WAIT_SECS
    poll_sleep = 2

    while time.time() < deadline:
        try:
            files = _qbit_call(client.torrents_files, torrent_hash=torrent_hash)
            if files:
                break
        except Exception:
            pass
        time.sleep(poll_sleep)

    if not files:
        print(f"    [!] Metadata not available after {METADATA_WAIT_SECS}s.")
        return None

    best_idx, best_score = None, 0
    audio_indices = []

    for idx, f in enumerate(files):
        fname = f["name"]
        if not fname.lower().endswith(ext):
            continue
        audio_indices.append(idx)

        score = _score_filename(fname, track_words)
        if score > best_score:
            best_score = score
            best_idx   = idx

    if best_idx is None:
        if len(audio_indices) == 1:
            best_idx = audio_indices[0]
            print(f"    [+] Single {ext.upper().lstrip('.')} — assuming it's the correct track.")
        else:
            print(f"    [!] No matching {ext.upper().lstrip('.')} found inside torrent.")
            return None

    selected_file_path = files[best_idx]["name"]
    print(f"    [+] Selecting: {Path(selected_file_path).name}")

    skip_ids = [i for i in range(len(files)) if i != best_idx]
    try:
        if skip_ids:
            _qbit_call(
                client.torrents_file_priority,
                torrent_hash=torrent_hash,
                file_ids=skip_ids,
                priority=0,
            )
        _qbit_call(
            client.torrents_file_priority,
            torrent_hash=torrent_hash,
            file_ids=[best_idx],
            priority=1,
        )
    except Exception as e:
        print(f"    [!] Could not set file priorities: {e}")
        return None

    return selected_file_path


def attempt_download(
    client: qbittorrentapi.Client,
    candidate: dict,
    save_dir: Path,
    track_name: str,
    ext: str = ".flac",
) -> bool | str:
    """
    Full download cycle for a single candidate torrent:
      Add (paused) → locate by hash → select audio file → resume → monitor speed

    ext: ".flac" (default) or ".mp3" for the MP3 fallback pass

    Returns:
        True     — download finished successfully
        False    — stalled / connection error (caller should try next candidate)
        "SKIP"   — torrent content is wrong (caller should try next silently)
    """
    magnet = candidate["magnet"]

    # Extract the info-hash from the magnet so we can look up the torrent reliably
    hash_match  = re.search(r"btih:([a-fA-F0-9]+)", magnet, re.I)
    target_hash = hash_match.group(1).lower() if hash_match else ""

    # ── 1. Add torrent ACTIVE (not paused) so metadata fetches instantly ──
    # If added paused, qBittorrent might refuse to fetch metadata from peers.
    try:
        _qbit_call(
            client.torrents_add,
            urls=magnet,
            save_path=str(save_dir),
            is_paused=False,
        )
    except qbittorrentapi.exceptions.Conflict409Error:
        print("    [*] Torrent already in qBittorrent (reusing existing).")
    except Exception as e:
        print(f"    [!] Failed to add torrent: {e}")
        return False

    time.sleep(3)

    # ── 2. Locate torrent by hash (never use [0] fallback — it's unreliable) ──
    try:
        all_torrents = _qbit_call(client.torrents_info)
        torrent      = next(
            (t for t in all_torrents if t["hash"].lower() == target_hash), None
        )
    except Exception as e:
        print(f"    [!] Could not list qBittorrent torrents: {e}")
        return False

    if torrent is None:
        if target_hash:
            print(f"    [!] Torrent hash {target_hash[:8]}... not found in qBittorrent.")
        else:
            print("    [!] Could not parse hash from magnet link.")
        return False

    t_hash = torrent["hash"]

    # ── 3. Select and prioritise the correct audio file ───────────────────────
    selected_file = select_and_prioritise_flac(client, t_hash, track_name, ext=ext)
    if not selected_file:
        try:
            _qbit_call(client.torrents_delete, delete_files=True, torrent_hashes=t_hash)
        except Exception:
            pass
        return "SKIP"

    # ── 4. Monitor ────────────────────────────────────────────────────────────
    print(f"    [*] Downloading '{track_name}'...")

    start_time     = time.time()
    low_speed_secs = 0

    while True:
        time.sleep(3)

        try:
            info_list = _qbit_call(client.torrents_info, torrent_hashes=t_hash)
        except Exception as e:
            print(f"\n    [!] Lost contact with qBittorrent: {e}")
            return False

        if not info_list:
            print("\n    [!] Torrent disappeared from qBittorrent.")
            return False

        info     = info_list[0]
        progress = info["progress"]
        speed_kb = info["dlspeed"] / 1024
        state    = info.get("state", "")

        # Sometimes qBittorrent considers a torrent "completed" or "uploading" 
        # when the *selected* files reach 100%, even if progress < 1.0 globally.
        if progress >= 1.0 or state in ("uploading", "stalledUP", "pausedUP", "complete"):
            print("\n    [+] Download complete!")
            # Remove from qBit, but KEEP files temporarily
            try:
                _qbit_call(client.torrents_delete, delete_files=False, torrent_hashes=t_hash)
            except Exception:
                pass
            
            # Flatten the file out of the album folder directly into the playlist folder
            try:
                source_path = Path(info["save_path"]) / selected_file
                dest_path   = save_dir / f"{sanitize_filename(track_name)}{ext}"
                
                if source_path.exists():
                    if dest_path.exists():
                        dest_path.unlink()
                    shutil.move(str(source_path), str(dest_path))
                    
                # Clean up the junk album folder created by the torrent
                rel_parts = Path(selected_file).parts
                if len(rel_parts) > 1:
                    junk_dir = Path(info["save_path"]) / rel_parts[0]
                    if junk_dir.exists() and junk_dir.is_dir():
                        shutil.rmtree(str(junk_dir), ignore_errors=True)
            except Exception as e:
                print(f"    [!] Error moving file: {e}")

            return True

        elapsed = time.time() - start_time
        # Print an update every 15 seconds to avoid console spam in concurrent mode
        if int(elapsed) > 0 and int(elapsed) % 15 == 0:
            print(f"    [{track_name}] {progress * 100:5.1f}% | {speed_kb:7.1f} KB/s")

        if elapsed > 15:
            if speed_kb < MIN_SPEED_KB:
                low_speed_secs += 3
            else:
                low_speed_secs = 0

            if low_speed_secs >= LOW_SPEED_SECS:
                print(
                    f"    [!] [{track_name}] Speed under {MIN_SPEED_KB} KB/s for "
                    f"{LOW_SPEED_SECS}s — discarding and switching."
                )
                try:
                    _qbit_call(client.torrents_delete, delete_files=True, torrent_hashes=t_hash)
                except Exception:
                    pass
                return False


# ══════════════════════════════════════════════════════════════════════════════
#  MAIN ORCHESTRATOR
# ══════════════════════════════════════════════════════════════════════════════

def _load_processed_tracks(summary_log: Path) -> set[str]:
    """Parse the download_summary.txt to find all tracks that were already attempted."""
    processed = set()
    if not summary_log.exists():
        return processed
        
    with open(summary_log, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            # Format: SUCCESS | Track Name | FLAC | ...
            # Format: FAILED  | Track Name | ...
            # Format: ERROR   | Track Name | ...
            parts = line.split(" | ")
            if len(parts) >= 2 and parts[0] in ("SUCCESS", "FAILED", "ERROR"):
                processed.add(parts[1])
    return processed


def _cleanup_orphans(client: qbittorrentapi.Client, output_dir: Path):
    """Delete incomplete torrents mapped to the music directory (orphans from an aborted run)."""
    try:
        torrents = client.torrents_info()
        orphan_hashes = []
        out_str = str(output_dir)
        for t in torrents:
            if out_str in str(t.get("save_path", "")) and t.get("progress", 0) < 1.0:
                orphan_hashes.append(t["hash"])
        
        if orphan_hashes:
            print(f"\n[*] Found {len(orphan_hashes)} incomplete orphan torrents from a previous run. Cleaning up...")
            client.torrents_delete(torrent_hashes=orphan_hashes, delete_files=True)
    except Exception as e:
        print(f"[!] Warning: Could not clean up orphans: {e}")

def process_playlists(playlist_path: Path, output_dir: Path):
    client = connect_qbittorrent()
    _cleanup_orphans(client, output_dir)

    if playlist_path.is_file():
        playlist_files = [playlist_path]
    else:
        playlist_files = sorted(playlist_path.glob("*.txt"))
        
    if not playlist_files:
        print(f"[!] No .txt files found in {playlist_path}")
        return

    print(f"[+] Found {len(playlist_files)} playlist(s) to process.")

    output_dir.mkdir(parents=True, exist_ok=True)
    summary_log = output_dir / "download_summary.txt"
    
    processed_tracks = _load_processed_tracks(summary_log)
    if processed_tracks:
        print(f"[*] Found {len(processed_tracks)} previously processed tracks. These will be skipped.")

    with open(summary_log, "a", encoding="utf-8") as fh:
        fh.write(f"\n{'='*60}\nSession: {time.ctime()}\n{'='*60}\n")

    # Collect all tasks across all playlists that haven't been processed
    all_tasks = []
    skipped_disk = 0
    for pl_file in playlist_files:
        playlist_name = pl_file.stem
        save_dir      = output_dir / sanitize_filename(playlist_name)
        save_dir.mkdir(parents=True, exist_ok=True)

        tracks = parse_playlist_file(pl_file)
        for track in tracks:
            if track in processed_tracks:
                continue
                
            clean_name = sanitize_filename(track)
            if (save_dir / f"{clean_name}.flac").exists() or (save_dir / f"{clean_name}.mp3").exists():
                skipped_disk += 1
                processed_tracks.add(track)
                continue
                
            all_tasks.append((track, save_dir, summary_log))

    if skipped_disk > 0:
        print(f"[*] Found {skipped_disk} tracks already downloaded on disk. Skipping them instantly.")

    print(f"\n[*] Processing {len(all_tasks)} tracks with {MAX_CONCURRENT_TRACKS} concurrent workers...\n")

    def worker(task_args):
        if _stop_event.is_set():
            return
            
        track, save_dir, summary_log = task_args
        try:
            _process_single_track(client, track, save_dir, summary_log)
        except Exception as e:
            print(f"\n    [!!] Unhandled error on '{track}': {e}")
            with _log_lock:
                with open(summary_log, "a", encoding="utf-8") as fh:
                    fh.write(f"ERROR   | {track} | unhandled: {e}\n")

    executor = concurrent.futures.ThreadPoolExecutor(max_workers=MAX_CONCURRENT_TRACKS)
    futures = [executor.submit(worker, task) for task in all_tasks]
    
    try:
        # A timeout loop allows the main Python thread to wake up and catch Ctrl+C (KeyboardInterrupt)
        for future in futures:
            while True:
                try:
                    future.result(timeout=0.5)
                    break
                except concurrent.futures.TimeoutError:
                    pass
    except KeyboardInterrupt:
        print("\n\n[!] Ctrl+C detected! Stopping new downloads. Waiting for active downloads to finish (this may take a minute).")
        print("    Press Ctrl+C again to force quit immediately.\n")
        _stop_event.set()
        try:
            # Continue waiting for already-active downloads to finish
            for future in futures:
                while True:
                    try:
                        future.result(timeout=0.5)
                        break
                    except concurrent.futures.TimeoutError:
                        pass
        except KeyboardInterrupt:
            print("\n[!] Force quitting...")
            os._exit(1)
    finally:
        executor.shutdown(wait=False)

    if _stop_event.is_set():
        print(f"\n[-] Script paused/stopped safely. State saved to: {summary_log}")
    else:
        print(f"\n[+] All playlists processed. Summary: {summary_log}")


def _search_with_fallbacks(track: str, cat: str, ext: str) -> list[dict]:
    """
    Run all search query variants for the track using the given category.
    Aggregates all candidates, deduplicates them, and sorts them globally
    by seeders. This ensures we ALWAYS attempt the torrent with the highest
    seeders, even if it was found by a fallback query (like an artist search).
    """
    all_candidates = {}
    
    for q in build_search_queries(track, ext=ext):
        if _stop_event.is_set():
            return []
        print(f"    [*] Searching (cat={cat or 'all'}): {q!r}")
        candidates = search_apibay(q, cat=cat)
        for cand in candidates:
            if cand["id"] not in all_candidates:
                all_candidates[cand["id"]] = cand
                
    # Sort all accumulated, unique candidates by seeders descending
    sorted_cands = sorted(all_candidates.values(), key=lambda x: x["seeders"], reverse=True)
    return sorted_cands


def _attempt_pass(
    client: qbittorrentapi.Client,
    track: str,
    save_dir: Path,
    summary_log: Path,
    ext: str,
    label: str,
) -> bool:
    """
    One full search + download pass for a given audio extension (FLAC or MP3).
    Returns True if the track was successfully downloaded, False otherwise.
    """
    # For FLAC, first try the dedicated FLAC category, then Music, then no filter
    if ext == ".flac":
        candidates = _search_with_fallbacks(track, cat=CAT_FLAC, ext=ext)
        if not candidates:
            candidates = _search_with_fallbacks(track, cat=CAT_MUSIC, ext=ext)
        if not candidates:
            # Last resort: no category filter
            candidates = _search_with_fallbacks(track, cat="", ext=ext)
    else:
        candidates = _search_with_fallbacks(track, cat=CAT_MUSIC, ext=ext)
        if not candidates:
            candidates = _search_with_fallbacks(track, cat="", ext=ext)

    if not candidates:
        print(f"    [!] No {label} torrents found.")
        return False

    download_tries = 0

    for cand in candidates[:MAX_PEEK_CANDIDATES]:
        if _stop_event.is_set():
            return False
            
        if download_tries >= MAX_DOWNLOAD_TRIES:
            print(f"    [!] Reached {MAX_DOWNLOAD_TRIES} download attempts ({label}). Giving up.")
            break

        if cand["seeders"] == 0:
            continue

        # ── Step 1: Free title-level artist check (no API call) ───────────────
        # Reject torrents where the artist name doesn't appear in the title at
        # all — e.g. skip Jason Derulo's "Tip Toe" when looking for HYBS.
        if not torrent_title_has_artist(cand, track):
            print(f"    [SKIP artist] {cand['title']}")
            continue

        # ── Step 2: Deep file-list peek via API (catches wrong albums) ─────────
        if not api_peek_has_track(cand, track, ext=ext):
            print(f"    [SKIP files] {cand['title']}")
            continue

        download_tries += 1
        print(f"    [TRY {download_tries}/{MAX_DOWNLOAD_TRIES}] "
              f"{cand['title']}  ({cand['seeders']} seeders)")

        result = attempt_download(client, cand, save_dir, track, ext=ext)

        if result is True:
            fmt = "FLAC" if ext == ".flac" else "MP3"
            with _log_lock:
                with open(summary_log, "a", encoding="utf-8") as fh:
                    fh.write(f"SUCCESS | {track} | {fmt} | {cand['title']}\n")
            return True

    return False


def _process_single_track(
    client: qbittorrentapi.Client,
    track: str,
    save_dir: Path,
    summary_log: Path,
):
    """Download logic for exactly one track. Called inside a try/except."""
    print(f"\n[->] {track}")

    # ── Pass 1: FLAC ──────────────────────────────────────────────────────────
    if _attempt_pass(client, track, save_dir, summary_log, ext=".flac", label="FLAC"):
        return

    # ── Pass 2: MP3 fallback (only if PREFER_FLAC_THEN_MP3 is enabled) ────────
    if PREFER_FLAC_THEN_MP3:
        print(f"    [~] No FLAC found. Falling back to MP3...")
        if _attempt_pass(client, track, save_dir, summary_log, ext=".mp3", label="MP3"):
            return

    # ── Both passes failed ────────────────────────────────────────────────────
    fmt = "FLAC or MP3" if PREFER_FLAC_THEN_MP3 else "FLAC"
    print(f"    [!] Could not find a {fmt} download for '{track}'.")
    with _log_lock:
        with open(summary_log, "a", encoding="utf-8") as fh:
            fh.write(f"FAILED  | {track} | not found as {fmt}\n")


if __name__ == "__main__":
    print("=" * 60)
    print("      FLAC/MP3 Playlist Downloader (qBittorrent)")
    print("=" * 60)
    
    # 1. Ask for Playlist file/folder
    while True:
        p_in = input("\n[1] Enter the path to your playlist (.txt file or folder): ").strip('"').strip("'")
        if not p_in:
            continue
        playlist_path = Path(p_in)
        if not playlist_path.exists():
            print("    [!] Path does not exist. Please try again.")
        else:
            break

    # 2. Ask for Output folder
    while True:
        o_in = input("\n[2] Enter the destination folder for downloads: ").strip('"').strip("'")
        if not o_in:
            continue
        output_dir = Path(o_in)
        # We don't require it to exist yet, we will create it if needed.
        break
        
    print("\n[3] Please ensure qBittorrent is OPEN on your computer.")
    input("    Press ENTER when qBittorrent is ready...")

    # Start processing!
    process_playlists(playlist_path, output_dir)

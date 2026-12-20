# language: python, file: m3u8.py
# HLS archive downloader: fetch m3u8 → parallel seg download → 3.86GB chunks → remux MKV → GoFile RR upload
import os, sys, json, time, shutil, subprocess, requests, uuid, re, threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urljoin, urlparse
from upstash_redis import Redis

TMP_DIR         = os.environ.get("TMP_DIR", "/tmp/m3u8_downloader")
CHUNK_SIZE_GB   = float(os.environ.get("CHUNK_SIZE_GB", "3.86"))
MAX_RETRY       = int(os.environ.get("MAX_RETRY", "5"))
SEG_CONCURRENCY = int(os.environ.get("SEG_CONCURRENCY", "8"))
WAVE_SIZE       = int(os.environ.get("WAVE_SIZE", "32"))
DEFAULT_UA      = os.environ.get("DEFAULT_UA", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)")

TASK_ID       = os.environ.get("TASK_ID")
UPSTASH_URL   = os.environ.get("UPSTASH_URL")
UPSTASH_TOKEN = os.environ.get("UPSTASH_TOKEN")
if not TASK_ID or not UPSTASH_URL:
    sys.exit("[m3u8] TASK_ID / UPSTASH_URL missing")

redis = Redis(url=UPSTASH_URL, token=UPSTASH_TOKEN)

# ---------- GoFile uploader: 2 tokens + RR + guest fallback ----------
IDX_KEY = "upload:gofile_idx_m3u8"

def _load_tokens():
    toks = []
    for i in (1, 2):
        v = (os.environ.get(f"GOFILE_TOKEN_{i}") or "").strip()
        if v: toks.append(v)
    legacy = (os.environ.get("GOFILE_TOKEN") or "").strip()
    if legacy and legacy not in toks:
        toks.append(legacy)
    return toks

GOFILE_TOKENS = _load_tokens()

def load_idx() -> int:
    try:
        v = redis.get(IDX_KEY)
        return int(v) if v is not None else 0
    except Exception:
        return 0

def save_idx(i: int):
    try: redis.set(IDX_KEY, str(i))
    except Exception: pass

def _guest_token() -> str:
    return requests.post("https://api.gofile.io/accounts", timeout=30).json()["data"]["token"]

def _upload_one(path: str, token: str, timeout: int = 3600) -> str:
    srv = requests.get("https://api.gofile.io/servers", timeout=30).json()["data"]["servers"][0]["name"]
    cmd = ["curl", "-sS", "--fail",
           "--retry", "3", "--retry-delay", "5",
           "--speed-limit", "1024", "--speed-time", "30",
           "--connect-timeout", "30", "--max-time", str(timeout),
           "-F", f"file=@{path}", "-F", f"token={token}",
           f"https://{srv}.gofile.io/uploadFile"]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"curl rc={r.returncode}: {r.stderr[:200]}")
    try:
        j = json.loads(r.stdout)
    except Exception:
        raise RuntimeError(f"non-json: {r.stdout[:200]}")
    if j.get("status") != "ok":
        raise RuntimeError(f"gofile: {j}")
    url = j.get("data", {}).get("downloadPage")
    if not url:
        raise RuntimeError(f"no url: {j}")
    return url

def upload_round_robin(path: str, status_cb=None) -> str:
    tokens = list(GOFILE_TOKENS) or [_guest_token()]
    n = len(tokens)
    start = load_idx() % n
    errors = []
    stop_hb = threading.Event()

    def heartbeat():
        while not stop_hb.is_set():
            try:
                if status_cb: status_cb(f"Uploading {os.path.basename(path)}...")
            except Exception: pass
            stop_hb.wait(10)

    t = threading.Thread(target=heartbeat, daemon=True)
    t.start()
    try:
        for step in range(n):
            idx = (start + step) % n
            tok = tokens[idx]
            try:
                url = _upload_one(path, tok)
                save_idx((idx + 1) % n)
                print(f"[UPLOAD] token[{idx}] ok -> {url}", flush=True)
                return url
            except Exception as e:
                errors.append(f"token[{idx}]: {e}")
                print(f"[UPLOAD] token[{idx}] fail: {e}", flush=True)
    finally:
        stop_hb.set()
        t.join(timeout=15)

    try:
        url = _upload_one(path, _guest_token())
        print(f"[UPLOAD] guest fallback ok -> {url}", flush=True)
        return url
    except Exception as e:
        errors.append(f"guest: {e}")

    raise RuntimeError("all uploaders failed:\n" + "\n".join(errors))

# ---------- Helpers ----------
def log(tag, msg): print(f"[{tag}] {msg}", flush=True)
def fmt_size(b): return f"{b/1024**3:.2f} GB" if b >= 1024**3 else f"{b/1024**2:.2f} MB"
def fmt_time(sec): return f"{int(sec)}s" if sec < 60 else f"{int(sec//60)}m {int(sec%60)}s"

def update_status(status, msg="", link_num=0, total_links=0, chunk=0, total_chunks=0):
    try:
        redis.set(f"task:{TASK_ID}", json.dumps({
            "status": status, "message": msg,
            "link_num": link_num, "total_links": total_links,
            "chunk": chunk, "total_chunks": total_chunks,
        }))
    except Exception: pass

def check_stop():
    try:
        if redis.get(f"cmd:vod:{TASK_ID}") == "stop":
            log("STOP", "Stop signal."); sys.exit(0)
    except Exception: pass

def safe_name(name: str, fallback: str) -> str:
    name = (name or "").strip()
    name = re.sub(r'[\\/:*?"<>|\r\n\t]+', '_', name)
    name = re.sub(r'\.(ts|mkv|mp4|m3u8)$', '', name, flags=re.I)
    name = name.strip(" .")[:120]
    return name or fallback

# ---------- m3u8 ----------
def fetch_text(url, headers, timeout=30, max_retry=3):
    for attempt in range(max_retry):
        try:
            r = requests.get(url, headers=headers, timeout=timeout)
            if r.status_code == 200: return r.text
            if r.status_code in (401, 403, 410):
                raise RuntimeError(f"HTTP {r.status_code} (token expired?)")
            time.sleep(2)
        except RuntimeError: raise
        except Exception:
            if attempt == max_retry - 1: raise
            time.sleep(2)
    raise RuntimeError("fetch failed")

def parse_m3u8(text, base_url, headers):
    """Media playlist -> list of absolute segment URLs. Master playlist -> pick highest BANDWIDTH."""
    lines = [l.strip() for l in text.splitlines() if l.strip()]

    # master?
    if any(l.startswith("#EXT-X-STREAM-INF") for l in lines):
        best_bw, best_url = -1, None
        for i, l in enumerate(lines):
            if l.startswith("#EXT-X-STREAM-INF"):
                m = re.search(r"BANDWIDTH=(\d+)", l)
                bw = int(m.group(1)) if m else 0
                for j in range(i + 1, len(lines)):
                    if not lines[j].startswith("#"):
                        if bw > best_bw:
                            best_bw, best_url = bw, lines[j]
                        break
        if best_url:
            sub = urljoin(base_url, best_url)
            return parse_m3u8(fetch_text(sub, headers), sub, headers)

    if re.search(r"#EXT-X-KEY:METHOD=(?!NONE)", text):
        raise RuntimeError("Encrypted m3u8 (AES/DRM) not supported by this pipeline")

    u = urlparse(base_url)
    base = f"{u.scheme}://{u.netloc}{u.path.rsplit('/', 1)[0]}/"
    return [urljoin(base, l) for l in lines if not l.startswith("#") and l]

# ---------- Segment download ----------
class TokenExpired(RuntimeError): pass

def download_one_segment(url, headers, path, max_retry=3):
    for attempt in range(max_retry):
        try:
            r = requests.get(url, headers=headers, timeout=30, stream=True)
            if r.status_code == 403:
                r.close(); raise TokenExpired(f"403 at {url[:80]}")
            if r.status_code != 200:
                r.close(); raise RuntimeError(f"HTTP {r.status_code}")
            with open(path, "wb") as f:
                for chunk in r.iter_content(65536):
                    if chunk: f.write(chunk)
            return path if os.path.exists(path) and os.path.getsize(path) > 0 else None
        except TokenExpired: raise
        except Exception:
            if attempt == max_retry - 1:
                return None
            time.sleep(2)
    return None

def download_wave(segment_urls, headers, seg_dir, wave_start, concurrency=8):
    os.makedirs(seg_dir, exist_ok=True)
    paths = [os.path.join(seg_dir, f"seg_{wave_start + i:05d}.ts") for i in range(len(segment_urls))]

    def dl(args):
        i, url, path = args
        if os.path.exists(path) and os.path.getsize(path) > 100:
            return path
        return download_one_segment(url, headers, path)

    results = [None] * len(segment_urls)
    with ThreadPoolExecutor(max_workers=concurrency) as ex:
        futures = {ex.submit(dl, (i, u, paths[i])): i for i, u in enumerate(segment_urls)}
        for fut in as_completed(futures):
            i = futures[fut]
            try:
                results[i] = fut.result()
            except TokenExpired:
                raise
            except Exception as e:
                print(f"[SEG {wave_start+i}] {e}", flush=True)
    return results

# ---------- Remux ----------
def remux_ts_to_mkv(ts_path, mkv_path):
    rand_id = str(uuid.uuid4())[:8]

    log("MKVMERGE", "Attempt 1: MKVMerge...")
    if os.path.exists(mkv_path): os.remove(mkv_path)
    res = subprocess.run(["mkvmerge", "-o", mkv_path, ts_path], capture_output=True, text=True)
    if res.returncode in (0, 1) and os.path.exists(mkv_path) and os.path.getsize(mkv_path) > 1_000_000:
        log("MKVMERGE", "✅ Success"); return True
    log("MKVMERGE", f"❌ rc={res.returncode}: {res.stderr[:120]}")

    log("FFMPEG", "Attempt 2: FFmpeg MKV copy...")
    if os.path.exists(mkv_path): os.remove(mkv_path)
    res = subprocess.run(["ffmpeg", "-hide_banner", "-loglevel", "error",
                          "-fflags", "+igndts+genpts+discardcorrupt",
                          "-i", ts_path, "-c", "copy",
                          "-max_muxing_queue_size", "9999",
                          "-map_metadata", "-1", "-metadata", f"title=VOD_{rand_id}", mkv_path],
                         capture_output=True, text=True)
    if res.returncode == 0 and os.path.exists(mkv_path) and os.path.getsize(mkv_path) > 1_000_000:
        log("FFMPEG", "✅ Success"); return True
    log("FFMPEG", f"❌ rc={res.returncode}: {res.stderr[:120]}")

    log("FFMPEG", "Attempt 3: audio fix...")
    if os.path.exists(mkv_path): os.remove(mkv_path)
    res = subprocess.run(["ffmpeg", "-hide_banner", "-loglevel", "error",
                          "-err_detect", "ignore_err", "-fflags", "+igndts+genpts",
                          "-i", ts_path, "-map", "0:v:0", "-map", "0:a:0?",
                          "-c:v", "copy",
                          "-c:a", "aac", "-b:a", "192k", "-ac", "2", "-ar", "48000",
                          "-max_muxing_queue_size", "9999", "-ignore_unknown",
                          "-map_metadata", "-1", "-metadata", f"title=VOD_{rand_id}", mkv_path],
                         capture_output=True, text=True)
    if res.returncode == 0 and os.path.exists(mkv_path) and os.path.getsize(mkv_path) > 1_000_000:
        log("FFMPEG", "✅ Success (audio fixed)"); return True
    log("FFMPEG", f"❌ rc={res.returncode}: {res.stderr[:120]}")

    log("FFMPEG", "Attempt 4: full re-encode ultrafast...")
    if os.path.exists(mkv_path): os.remove(mkv_path)
    res = subprocess.run(["ffmpeg", "-hide_banner", "-loglevel", "error",
                          "-err_detect", "ignore_err", "-fflags", "+igndts+genpts+discardcorrupt",
                          "-i", ts_path, "-map", "0:v:0", "-map", "0:a:0?",
                          "-c:v", "libx264", "-preset", "ultrafast", "-crf", "23",
                          "-c:a", "aac", "-b:a", "192k", "-ac", "2",
                          "-max_muxing_queue_size", "9999",
                          "-map_metadata", "-1", "-metadata", f"title=VOD_{rand_id}", mkv_path],
                         capture_output=True, text=True)
    if res.returncode == 0 and os.path.exists(mkv_path) and os.path.getsize(mkv_path) > 1_000_000:
        log("FFMPEG", "✅ Success (re-encoded)"); return True
    log("FFMPEG", f"❌ all failed: {res.stderr[:150]}")
    if os.path.exists(mkv_path): os.remove(mkv_path)
    return False

# ---------- Chunk processing ----------
def process_chunk(chunk_parts, base_name, chunk_num, link_idx, total_links, total_chunks_est,
                  all_results, next_seg_idx):
    if not chunk_parts: return

    ts_path  = os.path.join(TMP_DIR, f"{base_name}_part{chunk_num:03d}.ts")
    mkv_path = os.path.join(TMP_DIR, f"{base_name}_part{chunk_num:03d}.mkv")

    log("CONCAT", f"Chunk {chunk_num}: combining {len(chunk_parts)} segments...")
    with open(ts_path, "wb") as out:
        for p in chunk_parts:
            if os.path.exists(p):
                with open(p, "rb") as f:
                    shutil.copyfileobj(f, out, length=1024 * 1024)

    log("CONCAT", f"Chunk {chunk_num}: TS = {fmt_size(os.path.getsize(ts_path))}")
    update_status("processing", f"Remuxing chunk {chunk_num}...",
                  link_idx, total_links, chunk_num, total_chunks_est)

    if remux_ts_to_mkv(ts_path, mkv_path):
        upload_path = mkv_path
        if os.path.exists(ts_path): os.remove(ts_path)
    else:
        log("WARN", "Remux failed; uploading raw TS.")
        upload_path = ts_path

    update_status("uploading", f"Uploading chunk {chunk_num}...",
                  link_idx, total_links, chunk_num, total_chunks_est)
    link = upload_round_robin(
        upload_path,
        status_cb=lambda m: update_status("uploading", m, link_idx, total_links, chunk_num, total_chunks_est)
    )
    log("SUCCESS", f"Chunk {chunk_num} -> {link}")
    all_results.setdefault(str(link_idx), []).append(link)
    redis.set(f"vod:{TASK_ID}:results", json.dumps(all_results))
    try: redis.set(f"vod:{TASK_ID}:seg_progress:{link_idx}", str(next_seg_idx))
    except Exception: pass

    if os.path.exists(upload_path): os.remove(upload_path)

# ---------- Link processing ----------
def process_link(url, headers, base_name, link_idx, total_links, all_results):
    hdrs = dict(headers or {})
    hdrs.setdefault("User-Agent", DEFAULT_UA)

    log("M3U8", f"Fetching playlist (link {link_idx})...")
    m3u8_text = fetch_text(url, hdrs)
    segments = parse_m3u8(m3u8_text, url, hdrs)
    log("M3U8", f"{len(segments)} segments")

    if not segments:
        raise RuntimeError("no segments")

    # rough estimate for UI
    total_dur = sum(float(m.group(1)) for m in re.finditer(r"#EXTINF:([\d.]+),", m3u8_text))
    est_size  = total_dur * 20 / 8 * 1024 * 1024  # assume 20Mbps
    CHUNK_BYTES = int(CHUNK_SIZE_GB * 1024 ** 3)
    total_chunks_est = max(1, int(est_size / CHUNK_BYTES) + 1)

    # resume
    existing = len(all_results.get(str(link_idx), []))
    saved_raw = redis.get(f"vod:{TASK_ID}:seg_progress:{link_idx}")
    start_seg = int(saved_raw) if saved_raw else 0
    if start_seg > 0:
        log("RESUME", f"Resuming from seg {start_seg} (chunks already uploaded: {existing})")

    SEG_DIR = os.path.join(TMP_DIR, f"segs_{link_idx}")
    os.makedirs(SEG_DIR, exist_ok=True)

    chunk_parts, chunk_size = [], 0
    chunk_num = existing + 1

    update_status("downloading",
                  f"Link {link_idx}: downloading {len(segments) - start_seg} segs",
                  link_idx, total_links, chunk_num, total_chunks_est)

    for wave_start in range(start_seg, len(segments), WAVE_SIZE):
        check_stop()
        wave_urls = segments[wave_start:wave_start + WAVE_SIZE]
        log("WAVE", f"{wave_start // WAVE_SIZE + 1}: {len(wave_urls)} segs")

        try:
            paths = download_wave(wave_urls, hdrs, SEG_DIR, wave_start, concurrency=SEG_CONCURRENCY)
        except TokenExpired as e:
            raise RuntimeError(f"Token expired during segment fetch: {e}")

        failed = 0
        for i, path in enumerate(paths):
            if not path or not os.path.exists(path):
                failed += 1
                if failed > 5:
                    raise RuntimeError("Too many failed segments; aborting link")
                log("WARN", f"seg {wave_start + i} missing")
                continue

            seg_size = os.path.getsize(path)
            if chunk_parts and (chunk_size + seg_size > CHUNK_BYTES):
                process_chunk(chunk_parts, base_name, chunk_num, link_idx,
                              total_links, total_chunks_est, all_results, wave_start + i)
                chunk_num += 1
                for p in chunk_parts:
                    if os.path.exists(p): os.remove(p)
                chunk_parts, chunk_size = [], 0

            chunk_parts.append(path)
            chunk_size += seg_size

            if (wave_start + i) % 16 == 0 or i == len(paths) - 1:
                update_status("downloading",
                              f"Link {link_idx}: seg {wave_start + i + 1}/{len(segments)} | "
                              f"chunk {chunk_num} ({fmt_size(chunk_size)})",
                              link_idx, total_links, chunk_num, total_chunks_est)

    if chunk_parts:
        process_chunk(chunk_parts, base_name, chunk_num, link_idx,
                      total_links, total_chunks_est, all_results, len(segments))
        for p in chunk_parts:
            if os.path.exists(p): os.remove(p)

    shutil.rmtree(SEG_DIR, ignore_errors=True)

# ---------- Main ----------
def main():
    os.makedirs(TMP_DIR, exist_ok=True)
    raw_data = redis.get(f"vod:{TASK_ID}:links")
    if not raw_data:
        update_status("error", "Links not found")
        return
    links_data = json.loads(raw_data)
    total_links = len(links_data)

    results_raw = redis.get(f"vod:{TASK_ID}:results")
    all_results = json.loads(results_raw) if results_raw else {}
    update_status("init", "Starting...", 0, total_links)

    for link_idx, item in enumerate(links_data, 1):
        check_stop()
        url     = item["url"]
        headers = item.get("headers", {}) or {}
        orig    = item.get("filename", "")
        base    = safe_name(orig, f"link_{link_idx}")

        log("START", f"Link {link_idx}/{total_links}: {base}")
        try:
            process_link(url, headers, base, link_idx, total_links, all_results)
        except Exception as e:
            log("ERR", f"Link {link_idx} failed: {e}")
            continue

        shutil.rmtree(TMP_DIR, ignore_errors=True)
        os.makedirs(TMP_DIR, exist_ok=True)

    update_status("done", "All links processed")
    log("DONE", "Task Completed")

if __name__ == "__main__":
    main()

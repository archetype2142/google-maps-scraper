#!/usr/bin/env python3
"""
Google Maps scraper pipeline — any US state, any search term.

Fetches every city/town/village in a state from OpenStreetMap, generates
one Google Maps search query per place per term, runs the gosom/google-maps-scraper
Docker image across all queries, then deduplicates and filters the results.

Output layout:
  output/
    places/   <state>.json          ← OSM place index (cached)
    queries/  <state>.txt           ← one search query per line (cached)
    results/
      <state>/
        raw.json                    ← raw scraper output (append-safe)
        results_clean.jsonl         ← deduplicated, open places
        excluded_closed.jsonl       ← permanently-closed places (dropped)
    logs/     <state>.log           ← full run log (appended across runs)

Usage:
  python pipeline.py --state "California" --queries "coffee shops"
  python pipeline.py --state "Texas"      --queries "restaurants" "food trucks"
  python pipeline.py --state "Florida"    --queries "hotels" --concurrency 8
  python pipeline.py --state "New York"   --queries "dentists" --depth 2
  python pipeline.py --state "Ohio"       --queries "car dealerships" --skip-scrape

Resume after interruption:
  Just re-run the same command — the pipeline detects the checkpoint
  and picks up where it left off automatically.
"""

import argparse
import json
import logging
import subprocess
import sys
import time
import urllib.parse as _urlparse
from collections import Counter
from pathlib import Path

import requests

# ── US state → abbreviation ───────────────────────────────────────────────────

STATE_ABBR = {
    "Alabama": "AL", "Alaska": "AK", "Arizona": "AZ", "Arkansas": "AR",
    "California": "CA", "Colorado": "CO", "Connecticut": "CT", "Delaware": "DE",
    "Florida": "FL", "Georgia": "GA", "Hawaii": "HI", "Idaho": "ID",
    "Illinois": "IL", "Indiana": "IN", "Iowa": "IA", "Kansas": "KS",
    "Kentucky": "KY", "Louisiana": "LA", "Maine": "ME", "Maryland": "MD",
    "Massachusetts": "MA", "Michigan": "MI", "Minnesota": "MN", "Mississippi": "MS",
    "Missouri": "MO", "Montana": "MT", "Nebraska": "NE", "Nevada": "NV",
    "New Hampshire": "NH", "New Jersey": "NJ", "New Mexico": "NM", "New York": "NY",
    "North Carolina": "NC", "North Dakota": "ND", "Ohio": "OH", "Oklahoma": "OK",
    "Oregon": "OR", "Pennsylvania": "PA", "Rhode Island": "RI", "South Carolina": "SC",
    "South Dakota": "SD", "Tennessee": "TN", "Texas": "TX", "Utah": "UT",
    "Vermont": "VT", "Virginia": "VA", "Washington": "WA", "West Virginia": "WV",
    "Wisconsin": "WI", "Wyoming": "WY", "District of Columbia": "DC",
}

OVERPASS_MIRRORS = [
    "https://osm.hpi.de/overpass/api/interpreter",
    "https://overpass-api.de/api/interpreter",
    "https://overpass.private.coffee/api/interpreter",
    "https://overpass.openstreetmap.ru/api/interpreter",
]

PLACE_ORDER = {
    "city": 0, "town": 1, "village": 2, "hamlet": 3,
    "quarter": 4, "neighbourhood": 5, "suburb": 6,
}


# ── Logging ───────────────────────────────────────────────────────────────────

def setup_logging(log_file: Path) -> logging.Logger:
    log_file.parent.mkdir(parents=True, exist_ok=True)
    fmt  = "%(asctime)s | %(levelname)-8s | %(message)s"
    root = logging.getLogger()
    root.setLevel(logging.DEBUG)
    root.handlers.clear()

    sh = logging.StreamHandler(sys.stdout)
    sh.setLevel(logging.INFO)
    sh.setFormatter(logging.Formatter(fmt))

    fh = logging.FileHandler(log_file, mode="a")   # append — never overwrites
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(logging.Formatter(fmt))

    root.addHandler(sh)
    root.addHandler(fh)
    return logging.getLogger("pipeline")


def divider(log, title: str):
    log.info("")
    log.info("━" * 62)
    log.info(f"  {title}")
    log.info("━" * 62)


def file_stats(path: Path) -> str:
    if not path.exists():
        return "(not found)"
    kb    = path.stat().st_size / 1024
    lines = (
        sum(1 for _ in open(path, errors="ignore"))
        if path.suffix in (".json", ".jsonl", ".txt")
        else 0
    )
    return f"{kb:,.1f} KB" + (f" / {lines:,} lines" if lines else "")


# ── Step 1: Fetch places from OpenStreetMap ───────────────────────────────────

OVERPASS_QUERY = """
[out:json][timeout:300];
area["name"="{state}"]["admin_level"="4"]->.state;
node["place"~"city|town|village|hamlet|suburb|neighbourhood|quarter"](area.state);
out;
"""


def fetch_places(state_name: str, log) -> list:
    query = OVERPASS_QUERY.format(state=state_name)
    for i, mirror in enumerate(OVERPASS_MIRRORS, 1):
        log.info(f"  [{i}/{len(OVERPASS_MIRRORS)}] Querying {mirror}")
        try:
            t0 = time.time()
            r  = requests.post(mirror, data={"data": query}, timeout=360)
            elapsed = time.time() - t0
            if r.status_code == 200:
                data     = r.json()
                elements = data.get("elements", [])
                log.info(f"  ✓ {len(elements)} elements in {elapsed:.1f}s")
                return elements
            log.warning(f"  HTTP {r.status_code} ({elapsed:.1f}s) — trying next mirror")
        except Exception as e:
            log.warning(f"  Error: {e} — trying next mirror")
        time.sleep(3)
    raise RuntimeError("All Overpass mirrors failed — check your connection or try again later")


def parse_places(elements: list, log) -> list:
    seen, places = set(), []
    unnamed = dupes = 0
    total   = len(elements)

    for i, el in enumerate(elements, 1):
        tags = el.get("tags", {})
        name = tags.get("name", "").strip()
        if not name:
            unnamed += 1
        elif name.lower() in seen:
            dupes += 1
        else:
            seen.add(name.lower())
            places.append({
                "name":       name,
                "place_type": tags.get("place", "unknown"),
                "lat":        el["lat"],
                "lng":        el["lon"],
            })

        if i % 500 == 0 or i == total:
            print(
                f"\r  parsing places  {i:>6}/{total}  "
                f"✓ kept {len(places)}  ✗ dupes {dupes}  – unnamed {unnamed}   ",
                end="", flush=True,
            )

    print()
    places.sort(key=lambda x: (PLACE_ORDER.get(x["place_type"], 9), x["name"]))
    log.info(f"  {len(places):,} unique  |  {dupes} dupes removed  |  {unnamed} unnamed skipped")

    by_type = Counter(p["place_type"] for p in places)
    for pt, n in sorted(by_type.items(), key=lambda x: -x[1]):
        bar = "█" * (n // max(1, max(by_type.values()) // 20))
        log.info(f"    {pt:16} {n:5d}  {bar}")

    return places


# ── Step 2: Generate search queries ──────────────────────────────────────────

def generate_queries(places: list, terms: list, abbr: str, log) -> list:
    lines        = []
    seen_queries = set()
    dupes        = 0
    total        = len(terms) * len(places)

    for term in terms:
        for p in places:
            name = p if isinstance(p, str) else p["name"]
            q    = f"{term} in {name} {abbr}"
            if q in seen_queries:
                dupes += 1
            else:
                seen_queries.add(q)
                lines.append(q)

            done = len(lines) + dupes
            if done % 1000 == 0 or done == total:
                print(
                    f"\r  building queries  {done:>6}/{total}  "
                    f"✓ {len(lines):,} queries  ✗ {dupes} dupes   ",
                    end="", flush=True,
                )

    print()
    log.info(f"  {len(terms)} term(s) × {len(places):,} places = {len(lines):,} queries  ({dupes} dupes removed)")
    for term in terms:
        log.info(f"    • {term}  ({len(places):,} queries)")

    return lines


# ── Step 3: Docker scraper ────────────────────────────────────────────────────

def _extract_search_query(job_str: str) -> str | None:
    """Extract 'term in City ST' from a job-finished log line's job field.

    The job field looks like:
      Job{ID: ..., Method: GET, URL: https://www.google.com/maps/search/coffee+shops+in+Oakland+CA, ...}
    Returns 'coffee shops in Oakland CA', or None for place-detail fetches.
    """
    if "/maps/search/" not in job_str:
        return None
    try:
        url_start = job_str.index("URL: ") + 5
        url_end   = job_str.index(",", url_start)
        url       = job_str[url_start:url_end].strip()
        path      = _urlparse.urlparse(url).path
        encoded   = path.split("/maps/search/", 1)[-1]
        return _urlparse.unquote_plus(encoded)
    except (ValueError, IndexError):
        return None


def run_scraper(
    queries_file: Path,
    results_file: Path,
    depth: int,
    concurrency: int,
    extra_reviews: bool,
    pages_per_browser: int,
    log,
):
    out_dir         = results_file.parent
    checkpoint_file = out_dir / ".checkpoint"

    # ── Resume: figure out which queries still need to run ───────────────
    all_queries = [l.strip() for l in queries_file.read_text().splitlines() if l.strip()]
    n_total     = len(all_queries)

    already_done: set[str] = set()
    if checkpoint_file.exists():
        already_done = {l for l in checkpoint_file.read_text().splitlines() if l.strip()}

    remaining   = [q for q in all_queries if q not in already_done]
    n_remaining = len(remaining)
    is_resume   = bool(already_done) and n_remaining < n_total

    if is_resume:
        log.info(f"  Checkpoint : {len(already_done):,} / {n_total:,} queries already done")
        log.info(f"  Resuming   : {n_remaining:,} queries remaining")
        run_queries_file = out_dir / ".remaining_queries.txt"
        run_queries_file.write_text("\n".join(remaining) + "\n")
        # Docker writes to a chunk file; appended to raw.json after completion
        run_results_file = out_dir / ".raw_chunk.json"
    else:
        if already_done:
            log.info(f"  Checkpoint shows all {n_total:,} queries done — re-running from scratch")
        if checkpoint_file.exists():
            checkpoint_file.unlink()
        run_queries_file = queries_file
        run_results_file = results_file

    run_queries_abs = run_queries_file.resolve()
    run_out_dir     = run_results_file.parent.resolve()

    cmd = [
        "docker", "run", "--rm",
        "-v", "gmaps-playwright-cache:/opt",
        "-v", f"{run_queries_abs}:/queries.txt:ro",
        "-v", f"{run_out_dir}:/out",
        "gosom/google-maps-scraper",
        "-input",             "/queries.txt",
        "-results",           f"/out/{run_results_file.name}",
        "-json",
        "-depth",             str(depth),
        "-c",                 str(concurrency),
        "-pages-per-browser", str(pages_per_browser),
        "-exit-on-inactivity", "5m",
    ]
    if extra_reviews:
        cmd.append("-extra-reviews")

    est_min = max(1, n_remaining * 16 // (concurrency * 60))
    log.info(f"  Queries     : {n_remaining:,}{f' remaining (of {n_total:,} total)' if is_resume else ''}")
    log.info(f"  Depth       : {depth}")
    log.info(f"  Concurrency : {concurrency}  (pages-per-browser: {pages_per_browser})")
    log.info(f"  Est. time   : ~{est_min} min  (~16 results/query at -c {concurrency})")
    log.info("")
    log.info("  Docker command:")
    log.info("    " + " \\\n      ".join(cmd))
    log.info("")

    t0            = time.time()
    queries_done  = 0
    results_found = 0

    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )

    def _print_progress():
        total_done = len(already_done) + queries_done
        pct        = total_done / n_total * 100 if n_total else 0
        elapsed_s  = time.time() - t0
        rate       = queries_done / elapsed_s if elapsed_s > 0 else 0
        eta_min    = (n_remaining - queries_done) / rate / 60 if rate > 0 else 0
        bar_width  = 20
        filled     = int(bar_width * total_done / n_total) if n_total else 0
        bar        = "█" * filled + "░" * (bar_width - filled)
        eta_str    = f"eta: {eta_min:.0f}m" if rate > 0 else "eta: --"
        print(
            f"\r  [{bar}] {pct:5.1f}%  "
            f"queries: {total_done:,}/{n_total:,}  "
            f"results: {results_found:,}  "
            f"rate: {rate:.1f}/s  "
            f"{eta_str}   ",
            end="", flush=True,
        )

    # Keep checkpoint open for the run — each completed search query is
    # flushed immediately so Ctrl-C leaves a valid checkpoint.
    with open(checkpoint_file, "a") as chk:
        for raw_line in proc.stdout:
            line = raw_line.rstrip()
            if not line:
                continue
            try:
                entry = json.loads(line)
                msg   = entry.get("message", "")

                if "places found" in msg:
                    try:
                        results_found += int(msg.split()[0])
                    except (ValueError, IndexError):
                        pass

                if msg == "job finished":
                    query = _extract_search_query(entry.get("job", ""))
                    if query:
                        chk.write(query + "\n")
                        chk.flush()
                    queries_done += 1
                    _print_progress()

                elif "scrapemate stats" in msg:
                    _print_progress()

                log.debug(f"[docker] {line}")

            except json.JSONDecodeError:
                # Banner / plain-text startup lines — print through
                print(f"\r  {line:<100}")
                log.debug(f"[docker] {line}")

    proc.wait()
    print()  # newline after inline bar

    elapsed = time.time() - t0
    log.info(f"  Scraper finished in {elapsed / 60:.1f} min  (exit code: {proc.returncode})")
    log.info(f"  Queries this run : {queries_done:,} / {n_remaining:,}")
    log.info(f"  Raw results found: {results_found:,}")

    if proc.returncode not in (0, 1):
        raise RuntimeError(f"Scraper failed with exit code {proc.returncode}")

    # ── Merge chunk into raw.json after a resume run ─────────────────────
    if is_resume:
        chunk = out_dir / ".raw_chunk.json"
        if chunk.exists() and chunk.stat().st_size > 0:
            log.info("  Appending chunk results → raw.json ...")
            with open(results_file, "a") as f_out, open(chunk) as f_in:
                for ln in f_in:
                    f_out.write(ln)
            chunk.unlink()
            log.info(f"  raw.json updated: {file_stats(results_file)}")
        tmp = out_dir / ".remaining_queries.txt"
        if tmp.exists():
            tmp.unlink()


# ── Step 4: Deduplicate & filter ──────────────────────────────────────────────

def _is_closed(r: dict) -> bool:
    status = (r.get("status") or "").upper()
    name   = (r.get("title")  or "").lower()
    return (
        status in ("PERMANENTLY_CLOSED", "CLOSED_PERMANENTLY")
        or "permanently closed" in name
    )


def _print_dedup_progress(line: int, counts: Counter):
    print(
        f"\r  processing  line {line:>7,}  "
        f"✓ kept {counts.get('open', 0):,}  "
        f"✗ closed {counts.get('closed', 0):,}  "
        f"✗ dupes {counts.get('duplicate', 0):,}   ",
        end="", flush=True,
    )


def process_results(results_file: Path, out_dir: Path, log) -> dict:
    counts      = Counter()
    seen_ids    = set()
    total_lines = 0

    out_clean  = out_dir / "results_clean.jsonl"
    out_closed = out_dir / "excluded_closed.jsonl"

    t0 = time.time()

    with open(out_clean, "w") as fc, open(out_closed, "w") as fx:
        with open(results_file, errors="ignore") as f:
            for raw in f:
                total_lines += 1
                raw = raw.strip()
                if not raw:
                    continue

                try:
                    r = json.loads(raw)
                except json.JSONDecodeError as e:
                    log.debug(f"  JSON parse error line {total_lines}: {e}")
                    counts["parse_error"] += 1
                    continue

                # Deduplicate by CID / place_id / listing URL
                uid = r.get("cid") or r.get("place_id") or r.get("link")
                if uid:
                    if uid in seen_ids:
                        counts["duplicate"] += 1
                        if total_lines % 500 == 0:
                            _print_dedup_progress(total_lines, counts)
                        continue
                    seen_ids.add(uid)

                if _is_closed(r):
                    counts["closed"] += 1
                    fx.write(json.dumps(r) + "\n")
                else:
                    counts["open"] += 1
                    fc.write(json.dumps(r) + "\n")

                if total_lines % 500 == 0:
                    _print_dedup_progress(total_lines, counts)

    print()

    elapsed = time.time() - t0
    unique  = counts.get("open", 0) + counts.get("closed", 0)
    log.info(f"  Processed {total_lines:,} lines in {elapsed:.1f}s")
    log.info(f"  Unique records  : {unique:,}")
    log.info(f"  Duplicates      : {counts.get('duplicate', 0):,}  (removed)")
    log.info(f"  Parse errors    : {counts.get('parse_error', 0):,}")
    log.info("")
    log.info(f"  ✓ results_clean.jsonl    : {counts.get('open', 0):,}  {file_stats(out_clean)}")
    log.info(f"  ✗ excluded_closed.jsonl  : {counts.get('closed', 0):,}  {file_stats(out_closed)}")

    return dict(counts)


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="End-to-end Google Maps scraper pipeline — any US state, any search term.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument(
        "--state", required=True,
        help='Full US state name, e.g. "California"',
    )
    parser.add_argument(
        "--queries", nargs="+", required=True,
        metavar="TERM",
        help='One or more search terms, e.g. --queries "coffee shops" "bookstores"',
    )
    parser.add_argument("--depth",             type=int, default=1, help="Scroll depth per query (default: 1)")
    parser.add_argument("--concurrency", "-c", type=int, default=4, help="Parallel browser jobs (default: 4)")
    parser.add_argument("--pages-per-browser", type=int, default=4, help="Tabs per browser process (default: 4)")
    parser.add_argument("--extra-reviews",     action="store_true", help="Collect up to ~300 reviews per place")
    parser.add_argument("--force",             action="store_true", help="Re-run all steps even if output already exists")
    parser.add_argument("--force-places",      action="store_true", help="Re-fetch places from OSM")
    parser.add_argument("--force-queries",     action="store_true", help="Regenerate query list")
    parser.add_argument("--force-scrape",      action="store_true", help="Re-run Docker scraper from scratch, clearing checkpoint")
    parser.add_argument("--skip-scrape",       action="store_true", help="Skip Docker — re-process existing raw.json only")
    parser.add_argument("--output-dir",        default="output",    help="Base output directory (default: output/)")
    args = parser.parse_args()

    # ── Validate state ────────────────────────────────────────────────────
    state_name = " ".join(w.capitalize() for w in args.state.strip().split())
    if state_name not in STATE_ABBR:
        candidates = [s for s in STATE_ABBR if state_name.lower()[:4] in s.lower()]
        print(f"ERROR: Unknown state '{state_name}'.")
        if candidates:
            print(f"  Did you mean: {', '.join(candidates[:5])}")
        sys.exit(1)

    state_abbr = STATE_ABBR[state_name]
    terms      = args.queries
    slug       = state_name.lower().replace(" ", "_")

    # ── Directory layout ──────────────────────────────────────────────────
    base        = Path(args.output_dir)
    places_dir  = base / "places"
    queries_dir = base / "queries"
    results_dir = base / "results" / slug
    logs_dir    = base / "logs"

    for d in (places_dir, queries_dir, results_dir, logs_dir):
        d.mkdir(parents=True, exist_ok=True)

    places_file  = places_dir  / f"{slug}.json"
    queries_file = queries_dir / f"{slug}.txt"
    results_file = results_dir / "raw.json"
    log_file     = logs_dir    / f"{slug}.log"

    log = setup_logging(log_file)

    divider(log, f"PIPELINE  ·  {state_name} ({state_abbr})")
    log.info(f"  State       : {state_name} ({state_abbr})")
    log.info(f"  Terms       : {len(terms)}")
    for t in terms:
        log.info(f"    • {t}")
    log.info(f"  Depth       : {args.depth}")
    log.info(f"  Concurrency : {args.concurrency}  (pages/browser: {args.pages_per_browser})")
    log.info(f"  Force       : {'yes — re-running all steps' if args.force else 'no (existing files reused)'}")
    log.info(f"  Output      : {base.resolve()}/")
    log.info(f"    places/   : {places_file.name}")
    log.info(f"    queries/  : {queries_file.name}")
    log.info(f"    results/  : results/{slug}/")
    log.info(f"    logs/     : logs/{slug}.log")

    pipeline_start = time.time()

    # ── Step 1 ────────────────────────────────────────────────────────────
    divider(log, "STEP 1 / 4  ·  Fetch places from OpenStreetMap")
    need_places = args.force or args.force_places or not places_file.exists()
    if not need_places:
        raw = json.loads(places_file.read_text())
        if isinstance(raw, dict) and "elements" in raw:
            # Auto-migrate raw Overpass dump to clean list format
            log.info(f"  ✓ Found raw Overpass dump — converting  ({file_stats(places_file)})")
            places = parse_places(raw["elements"], log)
            places_file.write_text(json.dumps(places, indent=2))
            log.info(f"  Saved in clean format → {places_file}  ({file_stats(places_file)})")
        elif isinstance(raw, list):
            places = raw
            log.info(f"  ✓ Using existing file  ({file_stats(places_file)})")
            log.info(f"  Loaded {len(places):,} places  — use --force-places to re-fetch")
        else:
            log.warning("  Unrecognised places file format — re-fetching from OSM")
            need_places = True

    if need_places:
        t0       = time.time()
        elements = fetch_places(state_name, log)
        places   = parse_places(elements, log)
        places_file.write_text(json.dumps(places, indent=2))
        log.info(f"  Saved → {places_file}  ({file_stats(places_file)})  [{time.time()-t0:.1f}s]")

    # ── Step 2 ────────────────────────────────────────────────────────────
    divider(log, "STEP 2 / 4  ·  Generate search queries")
    need_queries = args.force or args.force_queries or not queries_file.exists()
    if not need_queries:
        n_queries = sum(1 for _ in queries_file.open())
        log.info(f"  ✓ Using existing file  ({n_queries:,} queries)  — use --force-queries to regenerate")
    else:
        t0        = time.time()
        lines     = generate_queries(places, terms, state_abbr, log)
        queries_file.write_text("\n".join(lines) + "\n")
        n_queries = len(lines)
        log.info(f"  Saved → {queries_file}  ({file_stats(queries_file)})  [{time.time()-t0:.1f}s]")

    est_min = max(1, n_queries * 16 // (args.concurrency * 60))
    log.info(f"  Estimated scrape time: ~{est_min} min at -c {args.concurrency}")

    # ── Step 3 ────────────────────────────────────────────────────────────
    divider(log, "STEP 3 / 4  ·  Scrape Google Maps (Docker)")

    checkpoint_file    = results_dir / ".checkpoint"
    already_done_count = 0
    if checkpoint_file.exists():
        already_done_count = sum(
            1 for l in checkpoint_file.read_text().splitlines() if l.strip()
        )
    is_partial = already_done_count > 0 and already_done_count < n_queries

    raw_complete = results_file.exists() and results_file.stat().st_size > 1024 and not is_partial
    need_scrape  = args.force or args.force_scrape or not raw_complete

    if args.skip_scrape:
        log.info("  --skip-scrape set — using existing raw.json")
    elif not need_scrape:
        log.info(f"  ✓ Using existing file  ({file_stats(results_file)})  — use --force-scrape to re-run")
    elif is_partial:
        log.info(f"  ↻ Partial run detected  ({already_done_count:,} / {n_queries:,} queries done)  — resuming")
        run_scraper(
            queries_file, results_file,
            args.depth, args.concurrency,
            args.extra_reviews, args.pages_per_browser,
            log,
        )
    else:
        run_scraper(
            queries_file, results_file,
            args.depth, args.concurrency,
            args.extra_reviews, args.pages_per_browser,
            log,
        )

    if not results_file.exists():
        log.error("  raw.json not found — scraper may have failed. Check Docker logs above.")
        sys.exit(1)

    log.info(f"  raw.json: {file_stats(results_file)}")

    # ── Step 4 ────────────────────────────────────────────────────────────
    divider(log, "STEP 4 / 4  ·  Deduplicate & filter results")
    t0     = time.time()
    counts = process_results(results_file, results_dir, log)
    log.info(f"  Done  [{time.time()-t0:.1f}s]")

    # ── Final summary ─────────────────────────────────────────────────────
    total_elapsed = time.time() - pipeline_start
    divider(log, f"DONE  ·  {state_name}  ·  {total_elapsed / 60:.1f} min total")
    log.info(f"  Places indexed  : {len(places):,}")
    log.info(f"  Queries run     : {n_queries:,}")
    log.info(f"  Results kept    : {counts.get('open', 0):,}")
    log.info(f"  Closed/dropped  : {counts.get('closed', 0):,}")
    log.info(f"  Deduped         : {counts.get('duplicate', 0):,}")
    log.info("")
    log.info("  Output files:")
    log.info(f"    {results_dir}/results_clean.jsonl   ← clean deduplicated results")
    log.info(f"    {results_dir}/excluded_closed.jsonl ← permanently closed (excluded)")
    log.info(f"    {results_dir}/raw.json              ← full raw scraper output")
    log.info("━" * 62)


if __name__ == "__main__":
    main()

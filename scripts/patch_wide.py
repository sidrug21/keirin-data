import argparse
import time
from pathlib import Path
import pandas as pd
from keirin_scraper import parse_race

DATA = Path("keirin_data")
CKPT = DATA / "checkpoints/patch_payouts_done.txt"
COLS = ["ni_sha_tan", "san_ren_tan", "san_ren_fuku", "wide"]

def atomic_text(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(path)

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--year", type=int)
    p.add_argument("--month", type=int)
    p.add_argument("--resume", action="store_true")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--limit", type=int, default=0)
    p.add_argument("--max_runtime_minutes", type=int, default=0)
    a = p.parse_args()
    files = sorted(f for f in DATA.glob("20??_??_keirin.csv")
                   if "2022_01" <= f.name[:7] <= "2026_11"
                   and (not a.year or int(f.name[:4]) == a.year)
                   and (not a.month or int(f.name[5:7]) == a.month))
    if not files:
        raise SystemExit("No matching CSV files")
    done = set(CKPT.read_text(encoding="utf-8").splitlines()) if CKPT.exists() else set()
    start = time.monotonic()
    updated = failed = attempted = 0
    stopped = False
    def read(f):
        d = pd.read_csv(f, dtype=str, keep_default_na=False, encoding="utf-8-sig")
        for c in COLS:
            if c not in d: d[c] = ""
        return d
    def missing(d):
        return d[COLS].apply(lambda x: x.str.strip().eq("")).any(axis=1)
    for f in files:
        d = read(f)
        dirty = False
        def save():
            if not a.dry_run and dirty:
                tmp = f.with_suffix(".tmp")
                d.to_csv(tmp, index=False, encoding="utf-8-sig")
                tmp.replace(f)
                atomic_text(CKPT, "\n".join(sorted(done)))
        try:
            for (venue, rid), g in d.groupby(["venue_slug", "race_id"], sort=False):
                if not missing(g).any(): continue
                if (a.limit and attempted >= a.limit) or (a.max_runtime_minutes and time.monotonic()-start >= a.max_runtime_minutes*60):
                    stopped = True
                    break
                attempted += 1
                changed = False
                try:
                    rows = parse_race(venue, rid) or []
                    for c in COLS:
                        values = {str(r.get(c) or "").strip() for r in rows}
                        values.discard("")
                        if len(values) == 1:
                            idx = g.index[d.loc[g.index,c].str.strip().eq("")]
                            if len(idx):
                                d.loc[idx,c] = values.pop()
                                dirty = changed = True
                    if not missing(d.loc[g.index]).any():
                        done.add(f"{venue}|{rid}")
                    else:
                        failed += 1
                    updated += int(changed)
                except Exception as e:
                    failed += 1
                    print(f"{rid}: {e}", flush=True)
                print(f"{f.name}: {rid} updated={updated} incomplete={failed}", flush=True)
                if attempted % 25 == 0: save()
                time.sleep(3)
        finally:
            save()
        if stopped: break
    remaining = sum(read(f).pipe(lambda d: d.loc[missing(d), ["venue_slug","race_id"]].drop_duplicates().shape[0]) for f in files)
    status = f"updated={updated}\nskipped={failed}\nremaining={remaining}\ntime_limit_hit={str(stopped).lower()}\n"
    print(status)
    if not a.dry_run: atomic_text(Path("patch_wide_status.txt"), status)

if __name__ == "__main__":
    main()

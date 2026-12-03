# -*- coding: utf-8 -*-
import sys, io as _io
if hasattr(sys.stdout, 'buffer'):
    sys.stdout = _io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')
if hasattr(sys.stderr, 'buffer'):
    sys.stderr = _io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8', errors='replace')

"""
競輪データ収集スクリプト v3.0
ソース: 楽天Kドリームス (keirin.kdreams.jp)

【v3.0 修正点】
  - 正しいURL構造: /{venue_slug}/racedetail/{race_id}/?pageType=showResult
  - venue_slugを日付別一覧ページから自動取得
  - テーブル番号を実データで確認済み（[1][33][34][35]）
  - ban対策（ランダム待機・UAローテ・セッション管理・指数バックオフ）
  - チェックポイント保存/再開

使い方:
  pip install requests beautifulsoup4 pandas tqdm lxml html5lib
  python keirin_scraper.py --year 2024 --month 10
  python keirin_scraper.py --year 2024 --start_month 1 --end_month 12
  python keirin_scraper.py --year 2024 --month 10 --resume
"""

import requests
from bs4 import BeautifulSoup
import pandas as pd
from io import StringIO
import time, re, json, random, argparse
from datetime import datetime
from tqdm import tqdm
from pathlib import Path

# ========== 設定 ==========
BASE_URL = "https://keirin.kdreams.jp"
OUTPUT_DIR = Path("./keirin_data")
CHECKPOINT_DIR = OUTPUT_DIR / "checkpoints"

INTERVAL_MIN = 1.0      # 短縮（2.5→1.0秒）
INTERVAL_MAX = 2.0      # 短縮（5.5→2.0秒）
BATCH_SIZE = 20
BATCH_REST_MIN = 5      # 短縮（15→5秒）
BATCH_REST_MAX = 10     # 短縮（30→10秒）
BACKOFF_BASE = 10.0

UA_POOL = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:123.0) Gecko/20100101 Firefox/123.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_3_1) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.3.1 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36 Edg/122.0.0.0",
]

def make_headers(ua=None):
    return {
        "User-Agent": ua or random.choice(UA_POOL),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": "ja,en-US;q=0.9,en;q=0.8",
        "Accept-Encoding": "gzip, deflate, br",
        "Connection": "keep-alive",
        "Upgrade-Insecure-Requests": "1",
        "Sec-Fetch-Dest": "document",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Site": "none",
        "Cache-Control": "max-age=0",
    }

# ========== セッション管理 ==========
_session = None
_session_count = 0
SESSION_REFRESH = 100

def new_session():
    s = requests.Session()
    s.headers.update(make_headers())
    try:
        s.get(f"{BASE_URL}/", timeout=10)
        time.sleep(random.uniform(1.5, 3.0))
    except Exception:
        pass
    return s

def get_session():
    global _session, _session_count
    if _session is None or _session_count >= SESSION_REFRESH:
        _session = new_session()
        _session_count = 0
    _session_count += 1
    return _session

def human_wait(extra=0.0):
    time.sleep(random.uniform(INTERVAL_MIN, INTERVAL_MAX) + extra)

def batch_rest(n):
    global _session
    wait = random.uniform(BATCH_REST_MIN, BATCH_REST_MAX)
    print(f"\n  ☕ バッチ{n}完了 - {wait:.0f}秒休憩...")
    time.sleep(wait)
    _session = None

def fetch(url, retries=4):
    session = get_session()
    for attempt in range(retries):
        try:
            resp = session.get(url, headers=make_headers(), timeout=15)
            if resp.status_code == 200:
                return resp
            elif resp.status_code == 404:
                return None
            elif resp.status_code in (429, 503):
                wait = BACKOFF_BASE * (2 ** attempt) + random.uniform(0, 5)
                print(f"\n  ⚠️  HTTP {resp.status_code} → {wait:.0f}秒後リトライ")
                time.sleep(wait)
                global _session
                _session = None
            elif resp.status_code in (403, 406):
                time.sleep(BACKOFF_BASE * (attempt + 1))
            else:
                time.sleep(BACKOFF_BASE)
        except requests.exceptions.ConnectionError:
            time.sleep(BACKOFF_BASE * (attempt + 1))
        except requests.exceptions.Timeout:
            time.sleep(BACKOFF_BASE)
        except Exception as e:
            print(f"  エラー: {e}")
            time.sleep(BACKOFF_BASE)
    return None

# ========== チェックポイント ==========

def save_checkpoint(year, month, done_items, rows):
    """done_items = [(venue_slug, race_id), ...]"""
    CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)
    cp = {
        "year": year, "month": month,
        "done_items": done_items,
        "saved_at": datetime.now().isoformat(),
    }
    with open(CHECKPOINT_DIR / f"{year}_{month:02d}_checkpoint.json", "w", encoding="utf-8") as f:
        json.dump(cp, f, ensure_ascii=False, indent=2)
    if rows:
        pd.DataFrame(rows).to_csv(
            CHECKPOINT_DIR / f"{year}_{month:02d}_partial.csv",
            index=False, encoding="utf-8-sig"
        )

def load_checkpoint(year, month):
    cp_path = CHECKPOINT_DIR / f"{year}_{month:02d}_checkpoint.json"
    tmp_path = CHECKPOINT_DIR / f"{year}_{month:02d}_partial.csv"
    if not cp_path.exists():
        return [], []
    with open(cp_path, encoding="utf-8") as f:
        cp = json.load(f)
    done_items = [tuple(x) for x in cp.get("done_items", [])]
    rows = []
    if tmp_path.exists():
        rows = pd.read_csv(tmp_path, encoding="utf-8-sig").to_dict(orient="records")
    print(f"  📂 復元: {len(done_items)}件完了済み ({cp['saved_at']})")
    return done_items, rows

# ========== 会場ページから締切時間を取得 ==========

def get_venue_close_times(venue_slug):
    """
    会場トップページから各レースの締切時間を取得。
    返り値: {race_no(int): '15:49', ...}
    """
    url = f"{BASE_URL}/{venue_slug}/"
    resp = fetch(url)
    if resp is None:
        return {}
    try:
        from bs4 import BeautifulSoup as _BS
        soup = _BS(resp.text, "html.parser")
        for tbl in soup.find_all("table"):
            rows = tbl.find_all("tr")
            race_row = time_row = None
            for row in rows:
                cells = [td.get_text(strip=True) for td in row.find_all(["td", "th"])]
                if cells and "1R" in cells:
                    race_row = cells
                if cells and any("締切時間" in c for c in cells):
                    time_row = cells
            if race_row and time_row:
                result = {}
                for r, t in zip(race_row, time_row):
                    rno_m = re.search(r"(\d+)R", r)
                    t_m   = re.search(r"(\d{1,2}:\d{2})", t)
                    if rno_m and t_m:
                        result[int(rno_m.group(1))] = t_m.group(1)
                return result
    except Exception:
        pass
    return {}

# ========== Step1: 日付別ページからレース一覧取得 ==========

def get_races_for_day(year, month, day):
    """
    返り値: [(venue_slug, race_id), ...]
    URL例: /raceresult/2024/10/01/
    リンク例: /hakodate/racedetail/1120241001010001/?pageType=showResult
    """
    url = f"{BASE_URL}/raceresult/{year}/{month:02d}/{day:02d}/"
    resp = fetch(url)
    if resp is None:
        return []

    soup = BeautifulSoup(resp.text, "html.parser")
    races = []
    seen = set()
    for a in soup.find_all("a", href=True):
        m = re.search(r"/([a-z]+)/racedetail/(\d+)/", a["href"])
        if m:
            slug, rid = m.group(1), m.group(2)
            key = (slug, rid)
            if key not in seen:
                seen.add(key)
                races.append(key)
    return races

def get_races_for_month(year, month):
    if month == 12:
        days = (datetime(year + 1, 1, 1) - datetime(year, 12, 1)).days
    else:
        days = (datetime(year, month + 1, 1) - datetime(year, month, 1)).days

    all_races = []
    print(f"\n📅 {year}年{month}月 レース一覧取得中...")
    for day in tqdm(range(1, days + 1), desc="日付スキャン"):
        all_races.extend(get_races_for_day(year, month, day))
        human_wait()
    print(f"  → {len(all_races)}レース発見")
    return all_races

# ========== Step2: レース詳細ページをパース ==========


PREFS = "北海道 青森 岩手 宮城 秋田 山形 福島 茨城 栃木 群馬 埼玉 千葉 東京 神奈川 新潟 富山 石川 福井 山梨 長野 岐阜 静岡 愛知 三重 滋賀 京都 大阪 兵庫 奈良 和歌山 鳥取 島根 岡山 広島 山口 徳島 香川 愛媛 高知 福岡 佐賀 長崎 熊本 大分 宮崎 鹿児島 沖縄".split()
def clean(v):
    return "" if pd.isna(v) or str(v).strip().lower() in ("nan", "none", "<na>") else str(v).strip()
def split_player(raw):
    for pref in sorted(PREFS, key=len, reverse=True):
        pattern = r"^(.+?)\s+" + r"\s*".join(pref) + r"\s*/\s*(\d+)\s*/\s*(\d+)\s*$"
        m = re.match(pattern, raw, re.S)
        if m: return m[1].strip(), pref, m[2], m[3]
    return raw, "", "", ""
def car(v):
    s = clean(v)
    return s[0] if re.fullmatch(r"[1-9](?:\.0)?", s) else ""
def result_rows(tables):
    aliases = {"rank": ("着順",), "banum": ("車番",), "agari": ("上り", "上がり"), "finish_type": ("決まり手", "決り手", "決まリ手"), "margin": ("着差",), "win_lose": ("勝敗因", "勝敗原因")}
    def norm(x): return re.sub(r"\s+", "", clean(x))
    best = {}
    for t in tables:
        headers = [[norm(x) for x in (c if isinstance(c, tuple) else (c,))] for c in t.columns]
        candidates = [(headers, 0)] + [([[norm(x)] for x in t.iloc[i]], i+1) for i in range(min(4,len(t)))]
        for h, start in candidates:
            ix = {k: next((i for i, parts in enumerate(h) if any(x in names for x in parts)), None) for k,names in aliases.items()}
            if ix['rank'] is None or ix['banum'] is None: continue
            if not any(ix[k] is not None for k in ('agari','finish_type','margin')): continue
            found = {}
            for row in t.iloc[start:].itertuples(index=False, name=None):
                b = car(row[ix['banum']]); rank = clean(row[ix['rank']])
                if not b or not re.fullmatch(r"[1-9](?:\.0)?|[1-9]着|失格|失|落車|落|棄権|棄|欠場|欠|中止|再乗|同着",rank): continue
                found[b] = {k: clean(row[i]) if i is not None else "" for k,i in ix.items() if k != 'banum'}
                found[b]['rank'] = re.sub(r"(?:\.0|着)$", "", rank) if rank != '同着' else rank
            if len(found)>len(best): best=found
    return best

def extract_lineup(html, rows):
    soup = BeautifulSoup(html, "html.parser")
    expected = {r['banum'] for r in rows}
    for dl in soup.select('dl.racecard_footer-contents'):
        dt = dl.find('dt')
        if not dt or dt.get_text(strip=True) != '並び予想': continue
        for pos in dl.select('.line_position'):
            groups, current = [], []
            for item in pos.select('.icon_p'):
                if 'space' in item.get('class', []):
                    if current: groups.append(current); current = []
                    continue
                nums = [x.get_text(strip=True) for x in item.find_all('span') if any(re.fullmatch(r'p00[1-9]', c) for c in x.get('class', []))]
                if len(nums) == 1: current.append(nums[0])
            if current: groups.append(current)
            flat = [n for g in groups for n in g]
            if flat and len(flat) == len(expected) and set(flat) == expected:
                return ' / '.join('-'.join(g) for g in groups)
    return ''

def parse_race(venue_slug, race_id):
    """
    1ページに出走表・結果・払戻が全て含まれる。
    テーブル構成（デバッグ確認済み）:
      [1]  出走表メイン（車番・選手名・級班・脚質・競走得点）
      [33] ライン情報（予想・周回・戦法）
      [34] レース結果（着順・車番・選手名・上り・決まり手）
      [35] 払戻金（二車単・三連単等）
    """
    url = f"{BASE_URL}/{venue_slug}/racedetail/{race_id}/?pageType=showResult"
    resp = fetch(url)
    if resp is None:
        return []

    # race_idから日付・競輪場・レース番号を解析
    # 構造: venue_id(2) + year(4) + month(2) + day(2) + 開催回(2) + レースNo(4)
    date_str = f"{race_id[2:6]}-{race_id[6:8]}-{race_id[8:10]}"
    try:
        race_no = int(race_id[12:16])
    except (ValueError, IndexError):
        race_no = None

    try:
        tables = pd.read_html(StringIO(resp.text))
    except Exception as e:
        print(f"  ⚠️  テーブル取得失敗 {race_id}: {e}")
        return []

    # --- 出走表テーブルを特定（列数に依存しないキーワード検索）---
    def normalize_str(s):
        """スペースを除去して正規化"""
        return str(s).replace(" ", "").replace("\u3000", "")

    racecard_df = None
    for t in tables:
        cols_str = " ".join(normalize_str(c) for c in t.columns)
        # テーブル内の全文字列も検索（ヘッダーが行データに含まれる場合）
        try:
            full_str = cols_str + " " + " ".join(normalize_str(v) for v in t.values.flatten() if str(v) not in ("nan", "NaN"))
        except Exception:
            full_str = cols_str
        has_score = "競走得点" in cols_str or "競走得点" in full_str
        has_style = "脚質" in cols_str or "脚質" in full_str
        has_name = "選手名" in cols_str or "選手名" in full_str
        if has_score and has_style and has_name:
            racecard_df = t.copy()
            break
    if racecard_df is None:
        # デバッグ: 全テーブルの列プレビュー
        col_previews = [" ".join(normalize_str(c) for c in t.columns)[:60] for t in tables[:8]]
        print(f"  ⚠️  出走表テーブル見つからず {race_id}: テーブル数={len(tables)}, 列プレビュー={col_previews}")
        return []

    # 列名を文字列にフラット化（MultiIndexの場合も対応）
    def flatten_col(c):
        if isinstance(c, tuple):
            return " ".join(str(x) for x in c if "Unnamed" not in str(x))
        return str(c)
    racecard_df.columns = [flatten_col(c) for c in racecard_df.columns]

    # 必要な列をキーワードで特定
    def find_col(df, keywords):
        for col in df.columns:
            if all(kw in col for kw in keywords):
                return col
        return None

    col_banum     = find_col(racecard_df, ["車 番"]) or find_col(racecard_df, ["車番"])
    col_name      = find_col(racecard_df, ["選手名"])
    col_class     = find_col(racecard_df, ["級 班"]) or find_col(racecard_df, ["級班"])
    col_style     = find_col(racecard_df, ["脚 質"]) or find_col(racecard_df, ["脚質"])
    col_gear      = find_col(racecard_df, ["ギヤ"])
    col_score     = find_col(racecard_df, ["競走得点"])
    col_mark      = find_col(racecard_df, ["予 想"]) or find_col(racecard_df, ["予想"])
    col_win_rate  = find_col(racecard_df, ["勝 率"]) or find_col(racecard_df, ["勝率"])
    col_top2_rate = find_col(racecard_df, ["2連"])
    col_top3_rate = find_col(racecard_df, ["3連"])
    col_nige_4m   = find_col(racecard_df, ["直近", "逃"]) or find_col(racecard_df, ["4ヶ月", "逃"])
    col_maku_4m   = find_col(racecard_df, ["直近", "捲"]) or find_col(racecard_df, ["4ヶ月", "捲"])

    # --- ライン情報（テーブルを番号でなく内容で特定）---
    lineup_text = ""
    try:
        for t in tables:
            t_str = t.to_string()
            if "最 終 B S" in t_str or "周 回 ・ 戦 法" in t_str:
                if len(t) >= 2:
                    marks  = [str(v) for v in t.iloc[0].values[1:] if str(v) not in ("nan", "NaN")]
                    banums = [str(v) for v in t.iloc[1].values[1:] if str(v) not in ("nan", "NaN")]
                    lineup_text = " ".join(f"{m}{b}" for m, b in zip(marks, banums))
                break
    except Exception:
        pass

    result_lookup = result_rows(tables)

    # --- 払戻金テーブル（2車単・3連単・3連複・ワイド）---
    ni_sha_tan = ""
    san_ren_tan = ""
    san_ren_fuku = ""
    wide_list = []

    try:
        for t in tables:
            s = "".join(
                str(v) for v in t.to_numpy().flatten()
                if pd.notna(v)
            )
            s = re.sub(r"\s+", "", s)

            if not any(x in s for x in [
                "2車連単", "3連勝単", "3連勝複", "ワイド"
            ]):
                continue

            m = re.search(r"2車連単(\d-\d)([\d,]+円(?:\(\d+\))?)", s)
            if m:
                ni_sha_tan = f"{m.group(1)} {m.group(2)}"

            m = re.search(r"3連勝単(\d-\d-\d)([\d,]+円(?:\(\d+\))?)", s)
            if m:
                san_ren_tan = f"{m.group(1)} {m.group(2)}"

            m = re.search(r"3連勝複(\d=\d=\d)([\d,]+円(?:\(\d+\))?)", s)
            if m:
                san_ren_fuku = f"{m.group(1)} {m.group(2)}"

            # ワイドは最初の記載だけ取得し、重複を防ぐ
            if "ワイド" in s:
                wide_section = s.split("ワイド", 1)[1]
                wide_section = wide_section.split("2枠連単", 1)[0]

                wide_list = [
                    f"{pair} {payout}"
                    for pair, payout in re.findall(
                        r"(\d=\d)([\d,]+円(?:\(\d+\))?)",
                        wide_section
                    )
                ]

            break

    except Exception as e:
        print(f"  払戻金取得エラー {race_id}: {e}")

    wide = " / ".join(dict.fromkeys(wide_list))

    MARK_MAP = {"◎": 6, "○": 5, "△": 4, "▲": 3, "注": 2, "×": 1}

    # --- 選手単位のレコードに変換 ---
    rows = []
    for _, player in racecard_df.iterrows():
        try:
            banum_raw = player[col_banum] if col_banum else ""
            banum = str(int(float(str(banum_raw))))
        except Exception:
            continue

        # 選手名・府県・年齢・期別を分割（例: "外崎 一成  北海道/37/94"）
        raw_name = str(player[col_name]) if col_name else ""
        name, pref, age, term = split_player(raw_name)

        row = {
            "race_id":      race_id,
            "venue_slug":   venue_slug,
            "date":         date_str,
            "race_no":      race_no,
            "lineup":       "",
            "lineup_marks": lineup_text,
            "ni_sha_tan":   ni_sha_tan,
            "san_ren_tan":  san_ren_tan,
            "san_ren_fuku": san_ren_fuku,
            "wide":         wide,
            # 選手情報
            "banum":        banum,
            "player_name":  name,
            "pref":         pref,
            "age":          age,
            "term":         term,
            "player_class": str(player[col_class])  if col_class  else "",
            "running_style":str(player[col_style])  if col_style  else "",
            "gear":         str(player[col_gear])   if col_gear   else "",
            "race_score":   str(player[col_score])  if col_score  else "",
            # 追加: 予想印・直近4ヶ月成績
            "mark":         str(player[col_mark]).strip()     if col_mark      else "",
            "mark_num":     MARK_MAP.get(str(player[col_mark]).strip(), 0) if col_mark else 0,
            "win_rate_4m":  str(player[col_win_rate])         if col_win_rate  else "",
            "top2_rate_4m": str(player[col_top2_rate])        if col_top2_rate else "",
            "top3_rate_4m": str(player[col_top3_rate])        if col_top3_rate else "",
            "nige_4m":      str(player[col_nige_4m])          if col_nige_4m   else "",
            "maku_4m":      str(player[col_maku_4m])          if col_maku_4m   else "",
        }

        # 結果を結合
        if banum in result_lookup:
            row.update(result_lookup[banum])
        else:
            row.update({"rank": "", "agari": "", "finish_type": "", "margin": "", "win_lose": ""})

        rows.append(row)

    lineup = extract_lineup(resp.text, rows)
    for row in rows:
        row["lineup"] = lineup
    return rows

# ========== メイン処理 ==========

def scrape_month(year, month, resume=False):
    print(f"\n{'='*55}")
    print(f"[keirin] 競輪データ収集 v3.0: {year}年{month}月")
    print(f"{'='*55}")

    done_items, all_rows = [], []
    if resume:
        done_items, all_rows = load_checkpoint(year, month)

    all_races = get_races_for_month(year, month)
    if not all_races:
        print("⚠️  レースが見つかりませんでした")
        return []

    done_set = set(done_items)
    remaining = [r for r in all_races if r not in done_set]
    print(f"  未処理: {len(remaining)}件 / 全{len(all_races)}件")

    batch_count = 0
    parse_success = 0
    parse_empty = 0

    for i, (venue_slug, race_id) in enumerate(tqdm(remaining, desc="レース取得")):
        try:
            rows = parse_race(venue_slug, race_id)
            if rows:
                parse_success += 1
                all_rows.extend(rows)
            else:
                parse_empty += 1
                if parse_empty <= 5:  # 最初の5件だけ警告表示
                    print(f"  ⚠️  空データ: {venue_slug}/{race_id}")
            if rows:
                done_items.append((venue_slug, race_id))
            human_wait()

            if (i + 1) % BATCH_SIZE == 0:
                batch_count += 1
                save_checkpoint(year, month, done_items, all_rows)
                print(f"  📊 進捗: 成功={parse_success} 空={parse_empty} 累計行数={len(all_rows)}")
                batch_rest(batch_count)

        except KeyboardInterrupt:
            print("\n\n⚡ 中断 → チェックポイント保存中...")
            save_checkpoint(year, month, done_items, all_rows)
            print("  → 次回: --resume で再開")
            raise
        except Exception as e:
            print(f"  ⚠️  スキップ {venue_slug}/{race_id}: {e}")
            continue

    print(f"\n📊 最終集計: 成功={parse_success} 空={parse_empty} 累計行数={len(all_rows)}")
    save_checkpoint(year, month, done_items, all_rows)
    return all_rows

def save_month_csv(year, month, rows):
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    fp = OUTPUT_DIR / f"{year}_{month:02d}_keirin.csv"
    if not rows:
        print("Empty result: existing CSV preserved")
        return fp
    tmp = fp.with_suffix(".tmp")
    pd.DataFrame(rows).to_csv(tmp, index=False, encoding="utf-8-sig")
    tmp.replace(fp)
    print(f"\n💾 保存: {fp} ({len(rows)}行)")
    return fp

def main():
    parser = argparse.ArgumentParser(description="競輪データ収集 v3.0")
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int)
    parser.add_argument("--start_month", type=int)
    parser.add_argument("--end_month", type=int)
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()

    if args.month:
        months = [args.month]
    elif args.start_month and args.end_month:
        months = list(range(args.start_month, args.end_month + 1))
    else:
        print("エラー: --month または --start_month/--end_month を指定してください")
        return

    all_total = []
    for month in months:
        rows = scrape_month(args.year, month, args.resume)
        print(f"\n📋 scrape_month 戻り値: {len(rows)}行")
        # rowsが空でもCSVを保存（デバッグ用・auto_runner.pyがCSV存在確認するため）
        save_month_csv(args.year, month, rows)
        if rows:
            all_total.extend(rows)
            print(f"  サンプル（先頭3行）:")
            print(pd.DataFrame(rows).head(3).to_string())
        else:
            print(f"  ⚠️  データが空です。parse_raceの戻り値を確認してください。")

    if len(months) > 1 and all_total:
        fp = OUTPUT_DIR / f"{args.year}_all_keirin.csv"
        pd.DataFrame(all_total).to_csv(fp, index=False, encoding="utf-8-sig")
        print(f"\n✅ 年間統合: {fp} ({len(all_total)}行)")

    print("\n🎉 完了！")

if __name__ == "__main__":
    main()
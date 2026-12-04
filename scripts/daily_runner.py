"""Incremental result collection; never replace existing monthly CSV wholesale."""
import os
import time
from datetime import datetime, timedelta, date
from zoneinfo import ZoneInfo
from pathlib import Path
import pandas as pd
import auto_runner as notices
import keirin_scraper as scraper

DATA = Path('keirin_data')
KEY = ['venue_slug', 'race_id', 'banum']
PAYOUT = ['ni_sha_tan', 'san_ren_tan', 'san_ren_fuku', 'wide']

def clean(v):
    s = str(v).strip()
    return '' if s.lower() in ('nan', 'none', '<na>') else s

def complete(rows):
    return bool(rows) and all(clean(r.get('rank','')) for r in rows) and all(any(clean(r.get(c,'')) for r in rows) for c in PAYOUT)

def merge(old, rows):
    new = pd.DataFrame(rows).fillna('').astype(str)
    if old.empty:
        return new
    old = old.copy()
    for c in new.columns:
        if c not in old: old[c] = ''
    for c in old.columns:
        if c not in new: new[c] = ''
    lookup = {tuple(r[k] for k in KEY): i for i,r in old.iterrows()}
    added = []
    for r in new.to_dict('records'):
        key = tuple(r[k] for k in KEY)
        if key in lookup:
            i = lookup[key]
            for c,v in r.items():
                if clean(v) and not clean(old.at[i,c]): old.at[i,c] = v
        else: added.append(r)
    return pd.concat([old,pd.DataFrame(added)],ignore_index=True).fillna('') if added else old

def main():
    DATA.mkdir(exist_ok=True)
    end = datetime.now(ZoneInfo('Asia/Tokyo')).date() - timedelta(days=1)
    y,m = os.getenv('FORCE_YEAR','').strip(),os.getenv('FORCE_MONTH','').strip()
    if bool(y)!=bool(m): raise ValueError('年と月は両方指定してください')
    if y:
        start = date(int(y),int(m),1)
        end = min(end, (start.replace(day=28)+timedelta(days=4)).replace(day=1)-timedelta(days=1))
    else:
        # Recheck the entire current month and the previous month's last seven days.
        start = max(date(2026,12,1), end.replace(day=1)-timedelta(days=7))
    if start>end: print('対象日なし'); return
    notices.notify('競輪データ収集 開始', f'{start} ～ {end}')
    started=time.monotonic(); frames={}; dirty=set(); seen=set(); failures=0; updated=0; skipped=0
    def save():
        for p in list(dirty):
            tmp=p.with_suffix('.tmp'); frames[p].to_csv(tmp,index=False,encoding='utf-8-sig'); tmp.replace(p); dirty.remove(p)
    try:
        day=start
        while day<=end:
            if time.monotonic()-started>300*60: raise RuntimeError('安全時間上限: 次回再開')
            p=DATA/f'{day.year}_{day.month:02d}_keirin.csv'
            if p not in frames:
                frames[p]=pd.read_csv(p,dtype=str,keep_default_na=False,encoding='utf-8-sig') if p.exists() else pd.DataFrame()
                if not frames[p].empty and not set(KEY)<=set(frames[p].columns): raise ValueError(f'必須列不足: {p}')
            df=frames[p]
            groups={} if df.empty else {k:g.to_dict('records') for k,g in df.groupby(KEY[:2],sort=False)}
            races=scraper.get_races_for_day(day.year,day.month,day.day)
            print(f'{day}: 発見 {len(races)} レース',flush=True)
            if not races: failures+=1; print(f'要確認: {day} 一覧なし',flush=True)
            scraper.human_wait()
            for venue,rid in races:
                if time.monotonic()-started>300*60: raise RuntimeError('安全時間上限: 次回再開')
                k=(venue,rid)
                if k in seen: continue
                seen.add(k)
                if complete(groups.get(k,[])): skipped+=1; continue
                try:
                    rows=scraper.parse_race(venue,rid)
                    if not complete(rows): raise ValueError('結果または払戻未取得')
                    cars=[clean(r.get('banum','')) for r in rows]
                    if not all(cars) or len(set(cars))!=len(cars): raise ValueError('車番異常')
                    for r in rows: r['date']=day.isoformat()
                    frames[p]=merge(frames[p],rows); dirty.add(p); updated+=1
                    if updated%20==0: save()
                except Exception as e:
                    failures+=1; print(f'取得失敗 {venue}/{rid}: {e}',flush=True)
                finally: scraper.human_wait()
            save(); day+=timedelta(days=1)
    finally:
        save(); print(f'取得・補完={updated} 既存完了={skipped} 要再確認={failures}',flush=True)
    notices.notify('競輪データ収集 終了',f'取得・補完={updated} 既存完了={skipped} 要再確認={failures}')
    notices.notion_log('日次収集終了','✅ 完了' if not failures else '❌ エラー',end.year,end.month,race_count=updated,elapsed_min=(time.monotonic()-started)/60,error_msg=f'要再確認={failures}')
    if failures: raise SystemExit(1)

if __name__=='__main__': main()

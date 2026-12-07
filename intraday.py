"""ACE 이브닝콜 - 장중 리포트 수집기 (intraday.json)

장 마감 리포트(data.json · history/)와 완전히 분리된 가벼운 장중 스냅샷.
- 실행: 평일 09:30~15:20 사이에만 (그 외 시간은 아무것도 하지 않음)
- KRX 호출 약 11회: 지수 2 + 시장 수급 2 + 업종(분류·업종지수, 일간만) 4 + 종목 시세 2 + ETF 시세 1
  (업종별·종목별 투자자 순매수는 KRX가 장중에 제공하지 않아 생략)
- 구글 뉴스 3회 + 업종 상승요인용 대표 종목 검색 최대 5회, Gemini 1회
- intraday.json은 매번 덮어쓰고, 같은 내용을 history/intra/YYYY-MM-DD.json에도 보관
  (같은 날 여러 번 실행하면 마지막 실행본). 목록은 history/intra/index.json. 마감 기록(history/index.json)과 분리.
- 장중 값은 모두 잠정치.
"""
import json
import os
import re
import sys
import time
from datetime import timedelta

import requests

import fetch_market as fm

OUT_PATH = "intraday.json"
INTRA_HIST_DIR = os.path.join("history", "intra")
INTRA_NEWS_QUERIES = ["코스피 장중", "코스피 오전 외국인", "코스닥 장중"]
INTRA_SECTIONS = [("market", "지수·시장"), ("flow", "수급"), ("sector", "업종·테마"), ("issue", "이슈")]


def log(msg):
    fm.log(f"[장중] {msg}")


def archive_intra(payload: dict):
    """history/intra/YYYY-MM-DD.json 보관 + history/intra/index.json 목록 갱신 (같은 날은 마지막 실행본으로 덮어씀)."""
    os.makedirs(INTRA_HIST_DIR, exist_ok=True)
    d = payload["trade_date"]
    fm.atomic_write_json(os.path.join(INTRA_HIST_DIR, f"{d}.json"), payload)
    idx_path = os.path.join(INTRA_HIST_DIR, "index.json")
    try:
        with open(idx_path, encoding="utf-8") as f:
            idx = json.load(f)
        if not isinstance(idx, list):
            idx = []
    except Exception:
        idx = []
    ind = payload.get("indices") or {}
    k, q = ind.get("kospi") or {}, ind.get("kosdaq") or {}
    fl = (payload.get("flow") or {}).get("kospi") or {}
    br = payload.get("ai_briefing") or {}
    idx = [x for x in idx if x.get("date") != d]
    idx.append({
        "date": d, "as_of_time": payload.get("as_of_time"), "updated_at": payload.get("updated_at"),
        "kospi": k.get("price"), "kospi_pct": k.get("daily_pct"),
        "kosdaq": q.get("price"), "kosdaq_pct": q.get("daily_pct"),
        "foreign": fl.get("daily_foreign"), "inst": fl.get("daily_inst"), "retail": fl.get("daily_retail"),
        "headline": ((br.get("daily") or {}).get("headline") or ""),
        "brief_src": br.get("source"), "brief_model": br.get("model"),
        "ver": (payload.get("data_quality") or {}).get("ver"),
    })
    idx.sort(key=lambda x: x["date"], reverse=True)
    fm.atomic_write_json(idx_path, idx)
    log(f"장중 기록 보관: {INTRA_HIST_DIR}/{d}.json (누적 {len(idx)}일)")


def in_session(now) -> bool:
    return now.weekday() < 5 and (9, 30) <= (now.hour, now.minute) < (15, 20)


def etf_rows(trade: str) -> list:
    names = fm.etf_names()
    snap = fm.etf_snapshot(trade) if names else None
    if not snap:
        return []
    rows = []
    for code, v in snap.items():
        if code not in names or v["d1"] != v["d1"]:
            continue
        rows.append({"code": code, "name": str(names[code]), "d1": fm.r2(v["d1"]), "w1": None, "m1": None,
                     "price": int(v["price"]) if v["price"] == v["price"] else 0,
                     "value": fm.eok(v["value"]) if v["value"] == v["value"] else 0,
                     "aum": fm.eok(v["aum"]) if v["aum"] == v["aum"] else 0})
    return rows


def movers(today: str) -> dict:
    """거래대금 상위·급등락 상위 (시장별 KRX 1회). 종목명은 업종분류 수집 때 채운 STOCK_RET 사용."""
    out = {}
    for key, market in fm.MARKETS:
        df = fm.krx_call(f"{market} 종목 시세", (lambda d, m: fm.stock.get_market_ohlcv(d, market=m)) if fm.stock else None, fm.ymd(today), market)
        if df is None or "거래대금" not in df.columns:
            continue
        rows = []
        for code, r in df.iterrows():
            code = str(code)
            val = fm._num(r["거래대금"])
            ret = fm._num(r["등락률"]) if "등락률" in df.columns else float("nan")
            if val != val or ret != ret or val <= 0:
                continue
            nm = (fm.STOCK_RET.get(code) or {}).get("name") or code
            rows.append({"code": code, "name": nm, "ret": round(ret, 2), "value": fm.eok(val)})
        liq = [x for x in rows if x["value"] >= 50]  # 급등락은 거래대금 50억 원 이상만 (소형 잡음 제외)
        out[key] = {
            "value_top": sorted(rows, key=lambda x: -x["value"])[:10],
            "gainers": sorted(liq, key=lambda x: -x["ret"])[:5],
            "losers": sorted(liq, key=lambda x: x["ret"])[:5],
        }
    return out


def slim(p: dict) -> dict:
    """Gemini 입력용 요약."""
    def si(m):
        d = ((p.get("sector_indices") or {}).get(m) or {}).get("daily") or []
        return {"top": [{"n": x["name"], "p": x["pct"], "drv": [y["name"] for y in x.get("drivers", [])]} for x in d[:4]],
                "bottom": [{"n": x["name"], "p": x["pct"], "drv": [y["name"] for y in x.get("drivers", [])]} for x in d[-4:]]}
    th = p.get("themes_list") or []
    return {
        "time": p["as_of_time"],
        "indices": {k: {"price": v.get("price"), "pct": v.get("daily_pct")} for k, v in p["indices"].items() if k in ("kospi", "kosdaq", "usdkrw")},
        "flow": {k: {i: v.get(f"daily_{i}") for i in ("foreign", "inst", "retail")} for k, v in (p.get("flow") or {}).items()},
        "breadth": p.get("breadth"),
        "sector": {"kospi": si("kospi"), "kosdaq": si("kosdaq")},
        "value_top": {k: [f"{x['name']} {x['ret']:+.1f}% ({x['value']:,}억)" for x in v.get("value_top", [])[:6]] for k, v in (p.get("movers") or {}).items()},
        "gainers": {k: [f"{x['name']} {x['ret']:+.1f}%" for x in v.get("gainers", [])] for k, v in (p.get("movers") or {}).items()},
        "losers": {k: [f"{x['name']} {x['ret']:+.1f}%" for x in v.get("losers", [])] for k, v in (p.get("movers") or {}).items()},
        "themes_top": [{"t": t["theme"], "p": t["bench"]["d1"]} for t in th[:5]],
        "themes_bottom": [{"t": t["theme"], "p": t["bench"]["d1"]} for t in th[-5:]],
    }


def rule_brief(p: dict) -> dict:
    k, q = p["indices"]["kospi"], p["indices"]["kosdaq"]
    f = (p.get("flow") or {}).get("kospi") or {}
    def dirw(v):
        return "상승" if (v or 0) > 0 else "하락" if (v or 0) < 0 else "보합"
    head = f"코스피 {k.get('daily_pct', 0):+.2f}% {dirw(k.get('daily_pct'))}, 코스닥 {q.get('daily_pct', 0):+.2f}%"
    summary = [f"{p['as_of_time']} 기준 코스피 {k.get('price', 0):,.2f}pt ({k.get('daily_pct', 0):+.2f}%)",
               f"코스피 외국인 {fm.fmt_eok(f.get('daily_foreign') or 0)}, 기관 {fm.fmt_eok(f.get('daily_inst') or 0)} (잠정)"]
    th = p.get("themes_list") or []
    if len(th) >= 2:
        summary.append(f"강세 테마 {th[0]['theme']} {th[0]['bench']['d1']:+.2f}%, 약세 테마 {th[-1]['theme']} {th[-1]['bench']['d1']:+.2f}%")
    return {"headline": head, "summary": summary, "sections": [], "checkpoints": [], "source": "rule"}


INTRA_WHY_TOP, INTRA_WHY_BOTTOM, INTRA_WHY_MAX_Q = 3, 2, 5  # 장중은 업종·검색 수를 줄임


def gemini_brief(p: dict, sector_info: list = None) -> dict:
    fallback = rule_brief(p)
    sw_prompt = fm.sector_why_prompt(sector_info)
    key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not key:
        return fallback
    news = [f"[{n['id']}] {n['title']} ({n['source']}, {n['published']})" for n in (p.get("news") or {}).get("items", [])]
    prompt = (
        "당신은 한국 증시 시니어 애널리스트입니다. 아래는 오늘 장중(마감 전) 잠정 데이터입니다. '장중 리포트'를 작성하세요.\n"
        "1) headline: 지금까지 시장의 결론 한 문장(35자 내외).\n"
        "2) summary: 핵심 3개, 각 1문장. ①지수 방향과 원인 ②시장 전체 수급 ③업종·테마·거래대금 쏠림.\n"
        "(종목별 투자자 수급은 장중 미제공: 종목은 거래대금·등락으로만 언급)\n"
        "3) sections: market/flow/sector/issue 각 {\"gist\":요지 20자, \"items\":[{\"k\":2~8자 항목명,\"v\":수치 포함 35자}]} 2~3개. issue는 기사 [번호] 인용.\n"
        "4) checkpoints: 오후장·마감까지 볼 것 2~3개.\n"
        "- 모든 문장은 명사로 끝맺음(예: '외국인 3,200억 원 순매도', '반도체 약세'). '~함/~됨/~다' 금지.\n"
        "- 장중 잠정치임을 전제로 단정 표현 자제(예: '마감' 대신 '오전장', '현재'). 데이터에 없는 수치 금지, 기사 수치보다 데이터 우선.\n"
        "- 수급 단위 억 원, 1만억 이상은 조 단위. 지수는 5,100.50pt 형식. 투자 권유 표현 금지. 특정 운용사 상품명 언급 금지.\n"
        '반드시 JSON으로만: {"headline":"...","summary":["..."],"sections":{"market":{...},"flow":{...},"sector":{...},"issue":{...}},"checkpoints":["..."]}\n\n'
        f"[데이터]\n{json.dumps(slim(p), ensure_ascii=False)}\n\n[기사]\n" + ("\n".join(news) if news else "(없음)")
        + (sw_prompt + "\n- 장중 기사 기준이므로 why는 '~ 기대', '~ 소식'처럼 잠정 표현." if sw_prompt else "")
    )
    S_, A_ = {"type": "STRING"}, (lambda it: {"type": "ARRAY", "items": it})
    O_ = lambda props, req=None: {"type": "OBJECT", "properties": props, "required": req if req is not None else list(props)}
    sec = O_({"gist": S_, "items": A_(O_({"k": S_, "v": S_}))})
    schema = O_({"headline": S_, "summary": A_(S_), "sections": O_({k: sec for k, _ in INTRA_SECTIONS}, []), "checkpoints": A_(S_)})
    if sw_prompt:
        schema["properties"]["sector_why"] = fm.SECTOR_WHY_SCHEMA
        schema["required"] = list(schema["properties"])  # 선택 항목이면 대체 모델(lite)이 빼먹음(12/1 장중)
    body = {"contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json", "responseSchema": schema, "temperature": 0.3, "maxOutputTokens": 8192}}
    headers = {"x-goog-api-key": key, "Content-Type": "application/json"}
    for model in list(fm.GEMINI_MODELS) * 2:  # 503(과부하)이 잦아 한 바퀴 더
        try:
            res = requests.post(f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                                headers=headers, json=body, timeout=60)
            if res.status_code != 200:
                log(f"Gemini {model} HTTP {res.status_code} → 다음 모델")
                time.sleep(15 if res.status_code == 503 else 2)
                continue
            parsed = json.loads(res.json()["candidates"][0]["content"]["parts"][0]["text"])
            sections = []
            for k, title in INTRA_SECTIONS:
                s = fm.normalize_section((parsed.get("sections") or {}).get(k))
                s["items"] = [it for it in s["items"] if not fm.OTHER_BRANDS.search(it["k"] + " " + it["v"])]
                if s["items"]:
                    sections.append({"key": k, "title": title, **s})
            out = fm.polish_brief({"headline": str(parsed.get("headline", "")).strip(), "summary": fm.clean_list(parsed.get("summary"), 4),
                                   "sections": sections, "strategy": fm.clean_list(parsed.get("checkpoints"), 3)})
            if not out["headline"] or len(out["summary"]) < 2:
                raise ValueError("형식 불충분")
            out["checkpoints"] = out.pop("strategy")
            out["source"], out["model"] = "gemini", model
            out["sector_why"] = parsed.get("sector_why") if sw_prompt else None
            log(f"Gemini 장중 브리핑 완료 ({model})")
            return out
        except Exception as e:
            log(f"Gemini {model} 오류: {type(e).__name__}: {str(e)[:120]}")
    return fallback


def main() -> int:
    now = fm.now_kst()
    if not in_session(now) and not fm.FORCE_UPDATE:
        log(f"장중 리포트는 평일 09:30~15:20에만 → 생략 ({now:%m-%d %H:%M})")
        return 0
    today = now.strftime("%Y-%m-%d")
    fm.krx_login_check()
    start = (now - timedelta(days=45)).strftime("%Y-%m-%d")
    indices, kospi_df = fm.fetch_indices(start, {}, intraday=True)
    k = indices.get("kospi") or {}
    if k.get("stale") or k.get("date") != today or kospi_df is None:
        log(f"오늘({today}) 장중 지수 없음 (받은 기준일 {k.get('date')}) → 휴장일 또는 KRX 미제공, intraday.json 유지")
        return 0
    dates = [d.strftime("%Y-%m-%d") for d in kospi_df.index]
    hm = now.strftime("%H:%M")

    def guarded(label, fn, default):
        try:
            return fn()
        except Exception as e:
            log(f"{label} 실패(생략): {type(e).__name__}: {e}")
            return default

    flow = guarded("시장 수급", lambda: {key: fm.get_market_flow(mk, today) for key, mk in fm.MARKETS}, {})
    si, sf, ts, br = guarded("업종", lambda: fm.fetch_sector_block(dates, {}, periods=("daily",), with_flows=False), ({}, {}, {}, {}))
    mv = guarded("종목 시세", lambda: movers(today), {})
    rows = guarded("ETF", lambda: etf_rows(today), [])
    themes = guarded("테마", lambda: fm.build_themes(rows, "d1"), []) if rows else []
    fm.NEWS_QUERIES = INTRA_NEWS_QUERIES
    news = guarded("뉴스", lambda: fm.fetch_news({}, today), {"items": []})

    if not flow or not any(flow.values()):
        log("장중 수급 수집 실패 → 기존 intraday.json 유지")
        return 0
    payload = {
        "kind": "intraday",
        "updated_at": now.strftime("%Y-%m-%d %H:%M KST"),
        "trade_date": today,
        "as_of_time": hm,
        "indices": indices,
        "flow": flow,
        "breadth": br,
        "sector_indices": si,
        "sector_flow": sf,
        "top_stocks": ts,
        "movers": mv,
        "leverage": guarded("레버리지", lambda: fm.build_leverage(rows), {}) if rows else {},
        "themes": {"daily": [{key: t.get(key) for key in ("theme", "bench", "bundle", "count", "ace_count", "ace", "others", "aum_total")} for t in themes]},
        "news": news,
        "data_quality": {"final": False, "is_today": True, "intraday": True, "stale_items": [], "ver": fm.PIPELINE_VER},
        "as_of": {
            "index": f"한국거래소 {today} {hm} 현재 (장중 잠정)",
            "fx": f"원/달러 {hm} 수집 (FinanceDataReader)",
            "flow": f"한국거래소 투자자별 매매 · {hm} 수집 · 장중 잠정치",
            "breadth": f"한국거래소 {hm} 기준 종목 등락",
            "sector": f"한국거래소 업종지수·업종 수급 {hm} 수집 · 장중 잠정",
            "stock": f"한국거래소 종목 시세 · {hm} 수집 · 장중 잠정",
            "etf": f"한국거래소 ETF {hm} 시세 · 장중 잠정",
            "news": f"구글 뉴스 {today} 08:00 ~ {hm}",
        },
    }
    payload["themes_list"] = payload["themes"]["daily"]
    sector_info = guarded("업종 상승요인", lambda: fm.prepare_sector_why(si, today, INTRA_WHY_TOP, INTRA_WHY_BOTTOM, INTRA_WHY_MAX_Q), [])
    brief = guarded("브리핑", lambda: gemini_brief(payload, sector_info), rule_brief(payload))
    guarded("업종 상승요인 반영", lambda: fm.apply_sector_why(sector_info, brief.pop("sector_why", None)), 0)
    payload.pop("themes_list")
    payload["as_of"]["briefing"] = f"{brief.get('model') or '규칙 기반'} · {hm} 작성"
    payload["ai_briefing"] = {"daily": {k: brief.get(k) for k in ("headline", "summary", "sections")} | {"strategy": brief.get("checkpoints") or []},
                              "source": brief.get("source"), "model": brief.get("model")}
    fm.atomic_write_json(OUT_PATH, payload)
    log(f"intraday.json 갱신 완료 ({today} {hm})")
    try:
        archive_intra(payload)
    except Exception as e:  # 보관 실패가 장중 리포트 갱신을 막지 않도록
        log(f"장중 기록 보관 실패(생략): {type(e).__name__}: {e}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

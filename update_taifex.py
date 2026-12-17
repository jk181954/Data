import requests
import json
import os
import time
from datetime import datetime, timedelta, timezone

JS_FILE = "taifex_data.js"
MAX_DAYS = 2500

TW_TZ = timezone(timedelta(hours=8))


# ─────────────────────────────────────────────
# 判斷今天是否為交易日
# 做法：直接查詢 TWSE 當天的市場成交資訊
# 若回傳有效資料 → 交易日；若回傳空白/錯誤 → 非交易日
# ─────────────────────────────────────────────
def is_trading_day(date_str: str) -> bool:
    """
    date_str 格式：YYYYMMDD
    呼叫 TWSE 公開 API 確認當日是否有開盤。
    回傳 True = 交易日，False = 非交易日。
    """
    url = (
        "https://www.twse.com.tw/rwd/zh/afterTrading/FMTQIK"
        f"?date={date_str}&response=json"
    )
    try:
        res = requests.get(url, timeout=15)
        data = res.json()
        # stat == "OK" 且 data 非空 → 有成交，為交易日
        if data.get("stat") == "OK" and data.get("data"):
            return True
        return False
    except Exception as e:
        print(f"[交易日判斷] 查詢失敗: {e}")
        # 查詢失敗時保守處理：視為非交易日，避免重複抓空資料
        return False


def fetch_large_trader(start_date, end_date):
    all_rows = []
    cursor = datetime.strptime(start_date, "%Y/%m/%d")
    end_dt = datetime.strptime(end_date, "%Y/%m/%d")

    while cursor <= end_dt:
        chunk_end = min(cursor + timedelta(days=88), end_dt)
        s_str = cursor.strftime("%Y/%m/%d")
        e_str = chunk_end.strftime("%Y/%m/%d")
        print(f"[TAIFEX] 抓取區間: {s_str} ~ {e_str}")

        try:
            res = requests.post(
                "https://www.taifex.com.tw/cht/3/largeTraderFutDown",
                data={"queryStartDate": s_str, "queryEndDate": e_str},
                timeout=30,
            )
            text = res.content.decode("ms950", errors="ignore")
            lines = text.strip().splitlines()

            if len(lines) > 1 and "," in text:
                header = [h.strip() for h in lines[0].split(",")]
                for line in lines[1:]:
                    vals = [v.strip() for v in line.split(",")]
                    if len(vals) == len(header):
                        all_rows.append(dict(zip(header, vals)))
        except Exception as e:
            print(f"[TAIFEX] 錯誤: {e}")

        cursor = chunk_end + timedelta(days=1)
        time.sleep(1)

    return all_rows


def fetch_inst(symbol, start_date, end_date):
    s_str = start_date.replace("/", "-")
    e_str = end_date.replace("/", "-")
    print(f"[FinMind] 抓取 {symbol}: {s_str} ~ {e_str}")

    url = (
        "https://api.finmindtrade.com/api/v4/data"
        f"?dataset=TaiwanFuturesInstitutionalInvestors"
        f"&data_id={symbol}"
        f"&start_date={s_str}"
        f"&end_date={e_str}"
    )

    try:
        res = requests.get(url, timeout=30)
        data = res.json().get("data", [])
        return [d for d in data if "外資" in d.get("institutional_investors", "")]
    except Exception as e:
        print(f"[FinMind] 錯誤: {e}")
        return []


def to_int(value):
    try:
        return int(str(value).replace(",", "").strip())
    except Exception:
        return 0


def trunc10(thousands):
    """千元 -> 萬元, 無條件捨去小數 (和大富資訊一致: 622149千元 -> 62214萬元)"""
    try:
        v = int(str(thousands).replace(",", "").strip())
    except Exception:
        return 0
    return int(v / 10) if v >= 0 else -int(-v / 10)


def fetch_oi_csv(url, s_str, e_str):
    """抓一個 TAIFEX 選擇權 CSV, 期交所偶爾會回應很慢或截斷, 失敗重試 3 次"""
    for attempt in range(3):
        try:
            res = requests.post(
                url,
                data={"queryStartDate": s_str, "queryEndDate": e_str, "commodityId": "TXO"},
                timeout=60,
            )
            text = res.content.decode("ms950", errors="ignore")
            lines = text.strip().splitlines()
            if len(lines) > 1 and "," in text:
                return lines
            print(f"[TAIFEX OI] 回應為空, 重試 {attempt + 1}/3: {url}")
        except Exception as e:
            print(f"[TAIFEX OI] 錯誤, 重試 {attempt + 1}/3: {url} {e}")
        time.sleep(2)
    return []


def fetch_oi(start_date, end_date):
    """外資台指選擇權 OI (TAIFEX optContractsDateDown / callsAndPutsDateDown, TXO)
    回傳 {date: {"call": CALL OI 差額(萬元), "put": PUT OI 差額(萬元), "opt_net": 選擇權淨口數}}"""
    oi = {}
    cursor = datetime.strptime(start_date, "%Y/%m/%d")
    end_dt = datetime.strptime(end_date, "%Y/%m/%d")

    while cursor <= end_dt:
        chunk_end = min(cursor + timedelta(days=28), end_dt)
        s_str = cursor.strftime("%Y/%m/%d")
        e_str = chunk_end.strftime("%Y/%m/%d")
        print(f"[TAIFEX OI] 抓取區間: {s_str} ~ {e_str}")

        for url, key in [
            ("https://www.taifex.com.tw/cht/3/optContractsDateDown", "opt"),
            ("https://www.taifex.com.tw/cht/3/callsAndPutsDateDown", "cp"),
        ]:
            lines = fetch_oi_csv(url, s_str, e_str)
            if not lines:
                continue
            header = [h.strip() for h in lines[0].split(",")]
            for line in lines[1:]:
                vals = [v.strip() for v in line.split(",")]
                if len(vals) != len(header):
                    continue
                r = dict(zip(header, vals))
                if r.get("商品名稱", "").strip() != "臺指選擇權":
                    continue
                if r.get("身份別", "").strip() != "外資及陸資":
                    continue
                date = r.get("日期", "").strip()
                if not date:
                    continue
                row = oi.setdefault(date, {})
                if key == "opt":
                    row["opt_net"] = to_int(r.get("多空未平倉口數淨額", 0))
                else:
                    amt = trunc10(r.get("未平倉契約金額買賣淨額(千元)", 0))
                    if r.get("買賣權別", "").strip() == "CALL":
                        row["call"] = amt
                    elif r.get("買賣權別", "").strip() == "PUT":
                        row["put"] = amt

        cursor = chunk_end + timedelta(days=1)
        time.sleep(1)

    return {d: v for d, v in oi.items() if "call" in v and "put" in v and "opt_net" in v}


def process_data(start_date, end_date):
    large_raw = fetch_large_trader(start_date, end_date)
    inst_tx_raw = fetch_inst("TX", start_date, end_date)
    inst_mtx_raw = fetch_inst("MTX", start_date, end_date)
    oi_raw = fetch_oi(start_date, end_date)

    daily_data = {}

    for d in inst_tx_raw:
        date = d["date"].replace("-", "/")
        l = d.get("long_open_interest_balance_volume", 0)
        s = d.get("short_open_interest_balance_volume", 0)
        if date not in daily_data:
            daily_data[date] = {"date": date}
        daily_data[date]["inst_tx"] = {"long": l, "short": s, "net": l - s}

    for d in inst_mtx_raw:
        date = d["date"].replace("-", "/")
        l = d.get("long_open_interest_balance_volume", 0)
        s = d.get("short_open_interest_balance_volume", 0)
        if date not in daily_data:
            daily_data[date] = {"date": date}
        daily_data[date]["inst_mtx"] = {"long": l, "short": s, "net": l - s}

    tx_large = [
        r for r in large_raw
        if r.get("商品名稱", r.get("商品(契約)", "")).strip() == "TX"
        and r.get("身份別", r.get("交易人類別", "")).strip() == "0"
    ]

    for r in tx_large:
        date = r.get("日期", "").strip()
        month = r.get("到期月份(週別)", "").strip()

        if not date:
            continue

        if date not in daily_data:
            daily_data[date] = {"date": date}

        t5l = to_int(r.get("前五大交易人買方", 0))
        t5s = to_int(r.get("前五大交易人賣方", 0))
        t10l = to_int(r.get("前十大交易人買方", 0))
        t10s = to_int(r.get("前十大交易人賣方", 0))

        payload = {
            "top5_l": t5l,
            "top5_s": t5s,
            "top5_net": t5l - t5s,
            "top10_l": t10l,
            "top10_s": t10s,
            "top10_net": t10l - t10s,
        }

        if month == "999999":
            daily_data[date]["allm"] = payload
        elif len(month) == 6 and month not in ("666666", "999912"):
            if "near" not in daily_data[date] or month < daily_data[date].get("_near_month", "999999"):
                daily_data[date]["near"] = payload
                daily_data[date]["_near_month"] = month

    for date, v in oi_raw.items():
        if date not in daily_data:
            daily_data[date] = {"date": date}
        daily_data[date]["oi"] = v

    for date in daily_data:
        daily_data[date].pop("_near_month", None)

    return list(daily_data.values())


def load_old_data():
    if not os.path.exists(JS_FILE):
        return []

    try:
        with open(JS_FILE, "r", encoding="utf-8") as f:
            content = f.read().strip()

        if content.startswith("window.TAIFEX_META"):
            parts = content.split("window.TAIFEX_DATA = ", 1)
            if len(parts) == 2:
                content = parts[1].strip()
        else:
            prefixes = [
                "window.TAIFEX_DATA = ",
                "window.TAIFEXDATA = ",
                "var myData = ",
            ]
            for prefix in prefixes:
                if content.startswith(prefix):
                    content = content[len(prefix):]
                    break

        if content.endswith(";"):
            content = content[:-1]

        return json.loads(content)
    except Exception as e:
        print(f"[LOAD] 舊資料讀取失敗: {e}")
        return []


def save_js(data):
    updated_at = datetime.now(TW_TZ).strftime("%Y/%m/%d %H:%M:%S")

    js_content = (
        "window.TAIFEX_META = "
        + json.dumps(
            {"updated_at": updated_at},
            ensure_ascii=False,
            separators=(",", ":"),
        )
        + ";\n"
        + "window.TAIFEX_DATA = "
        + json.dumps(
            data,
            ensure_ascii=False,
            separators=(",", ":"),
        )
        + ";\n"
    )

    with open(JS_FILE, "w", encoding="utf-8") as f:
        f.write(js_content)


def main():
    print("=== 啟動台指期資料更新 ===")

    now_tw = datetime.now(TW_TZ)
    today_str_api = now_tw.strftime("%Y%m%d")   # TWSE API 格式 YYYYMMDD
    today_str     = now_tw.strftime("%Y/%m/%d")  # 資料日期格式

    # ── 交易日檢查 ──────────────────────────────────
    # 週末直接跳過（避免多打一次 API）
    if now_tw.weekday() >= 5:  # 5=Saturday, 6=Sunday
        print(f"[跳過] 今天 {today_str} 是週末，非交易日，結束。")
        return

    print(f"[交易日判斷] 確認 {today_str} 是否開盤...")
    if not is_trading_day(today_str_api):
        print(f"[跳過] 今天 {today_str} 非交易日（國定假日或其他休市），結束。")
        return

    print(f"[交易日確認] {today_str} 為交易日，開始更新。")
    # ────────────────────────────────────────────────

    old_data = load_old_data()
    print(f"已讀取本地端資料: 共 {len(old_data)} 筆")

    if len(old_data) == 0:
        start_date = (now_tw - timedelta(days=3650)).strftime("%Y/%m/%d")
        print(f"首次執行，準備抓取 10 年資料: {start_date} ~ {today_str}")
    else:
#        start_date = (now_tw - timedelta(days=5)).strftime("%Y/%m/%d") #抓5天資料
#       print(f"執行增量更新: {start_date} ~ {today_str}")
        start_date = today_str  # ← 直接用今天，不回溯
        print(f"執行增量更新（僅當天）: {start_date}")
        
    new_data = process_data(start_date, today_str)
    print(f"本次成功抓取 {len(new_data)} 個交易日")

    data_dict = {d["date"]: d for d in old_data}
    for d in new_data:
        if "oi" not in d and d["date"] in data_dict and "oi" in data_dict[d["date"]]:
            d["oi"] = data_dict[d["date"]]["oi"]
        data_dict[d["date"]] = d

    final_data = sorted(
        list(data_dict.values()),
        key=lambda x: x["date"],
        reverse=True,
    )

    if len(final_data) > MAX_DAYS:
        final_data = final_data[:MAX_DAYS]

    save_js(final_data)
    print(f"=== 更新完成！總筆數: {len(final_data)} 筆，輸出檔案: {JS_FILE} ===")


if __name__ == "__main__":
    main()

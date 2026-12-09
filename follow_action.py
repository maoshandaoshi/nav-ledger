# -*- coding: utf-8 -*-
"""
Portfolio sync monitor — CI edition
====================================
每次运行(由外部调度触发):
  1. 渠道登录(RSA 签名)换取会话令牌
  2. 拉取组合权重 + 调仓流水
  3. 与 data/state.json 对比 -> 检测变化
  4. 变化 -> webhook 推送
  5. 收盘后第一次运行 -> 推送当日摘要
  6. 手动触发(workflow_dispatch) -> 随时推送完整快照
  7. 有变化时更新 data/ (由 workflow 加密后 commit 回仓库)

凭证全部来自环境变量(密钥库), 代码可公开, 不含任何密钥、地址或账号编号。

环境变量:
  API_USER        账号           (必须)
  API_PASS     凭证           (必须)
  API_PUBKEY   RSA 公钥 base64 单行 (必须)
  API_PRIVKEY  RSA 私钥 base64 单行 (必须, 可含换行自动剔除)
  NOTIFY_URL        推送地址       (可选, 不填则仅打印到日志)
                      支持多个(英文逗号/分号/空格/换行分隔)
  NOTIFY_URL_2 备用地址        (可选, 与 NOTIFY_URL 并存)
  MANUAL              1=跳过盘中判断, 强制执行并推送完整快照

地址与编号(API_BASE / API_BASE_2 / API_CHANNEL / API_UID /
API_DEV_ID / API_INVEST / API_TARGET)一律从环境变量读取,
代码里不留默认值 —— 公开仓库的默认值等于把入口写在门牌上。
本地调试写在 .env.local(已在 .gitignore)。
"""
import base64
import hashlib
import hmac
import json
import os
import re
import sys
import time
from datetime import datetime
from urllib.parse import urlparse, parse_qs
from zoneinfo import ZoneInfo

import logutil

import requests
from Crypto.Cipher import PKCS1_v1_5
from Crypto.Hash import MD5
from Crypto.PublicKey import RSA
from Crypto.Signature import PKCS1_v1_5 as Signer

NY_TZ = ZoneInfo("America/New_York")
DATA_DIR = os.environ.get("DATA_DIR", "data")
STATE_FILE = os.path.join(DATA_DIR, "state.json")

# ---------------- 配置：一律来自环境变量，代码里不留默认值 ----------------
def _load_dotenv(path: str = ".env.local") -> None:
    """本地调试用；CI 不读这个文件（不存在）。"""
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                s = line.strip()
                if not s or s.startswith("#") or "=" not in s:
                    continue
                k, v = s.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())
    except FileNotFoundError:
        pass


_load_dotenv()


def _cfg(name: str, required: bool = False) -> str:
    v = (os.environ.get(name) or "").strip()
    if not v and required:
        print(f"[CFG] 缺少环境变量 {name}", file=sys.stderr)
        sys.exit(2)
    return v


# 集中配置：可整块放进单个密钥(API_CONF 为 JSON)，也可逐项用环境变量覆盖。
# 公开仓库的 workflow 里因此不出现任何地址/编号/客户端指纹。
_CONF = {}
try:
    _CONF = json.loads(os.environ.get("API_CONF") or "{}") or {}
except Exception:
    _CONF = {}


def _opt(env_name: str, key: str, required: bool = False) -> str:
    v = (os.environ.get(env_name) or "").strip() or str(_CONF.get(key) or "").strip()
    if not v and required:
        print(f"[CFG] 缺少 {env_name} / API_CONF.{key}", file=sys.stderr)
        sys.exit(2)
    return v


API_BASE = _opt("API_BASE", "api_base", True)
API_BASE_2 = _opt("API_BASE_2", "api_base_2", True)
CHANNEL = _opt("API_CHANNEL", "channel", True)
AREA_CODE = _opt("API_AREA", "area") or "86"
X_UID = _opt("API_UID", "uid")
X_DEV_ID = _opt("API_DEV_ID", "dev_id")
INVEST_ID = _opt("API_INVEST", "invest")
STRATEGY_ID = _opt("API_TARGET", "target", True)

# 接口路径与客户端指纹：属于"入口形状"，同样不落在代码里
PATH_DETAIL = _opt("API_PATH_DETAIL", "path_detail", True)
PATH_SWITCH = _opt("API_PATH_SWITCH", "path_switch", True)
PATH_SNAPSHOT = _opt("API_PATH_SNAPSHOT", "path_snapshot", True)
REF_BASE = _opt("API_REF_BASE", "ref_base")
APP_UA = _opt("API_UA", "ua", True)
_FOLLOW_HOST = urlparse(API_BASE_2).netloc

# ---------------- 凭证 (来自 GitHub Secrets) ----------------
PHONE = os.environ.get("API_USER", "").strip()
PASSWORD = os.environ.get("API_PASS", "").strip()
PUBKEY = re.sub(r"\s+", "", os.environ.get("API_PUBKEY", ""))
PRIVKEY = re.sub(r"\s+", "", os.environ.get("API_PRIVKEY", ""))
NOTIFY_URL = os.environ.get("NOTIFY_URL", "").strip()
MANUAL = os.environ.get("MANUAL", "").strip().lower() in ("1", "true", "yes")

SESSION = requests.Session()
# CI(Linux 海外机器)默认直连; 本地 Windows 测试设 USE_SYSTEM_PROXY=1 走系统代理/VPN
SESSION.trust_env = os.environ.get("USE_SYSTEM_PROXY", "").strip() == "1"

_PUB = RSA.import_key(base64.b64decode(PUBKEY)) if PUBKEY else None
_PRIV = RSA.import_key(base64.b64decode(PRIVKEY)) if PRIVKEY else None
TOKEN = ""


# ---------------- 登录 ----------------
def _rsa_encrypt(text: str) -> str:
    return base64.urlsafe_b64encode(
        PKCS1_v1_5.new(_PUB).encrypt(text.encode("utf-8"))).decode()


def _sign(body: str) -> str:
    return base64.b64encode(
        Signer.new(_PRIV).sign(MD5.new(body.encode("utf-8")))).decode()


def login() -> str:
    body = json.dumps({
        "phoneNumber": _rsa_encrypt(PHONE),
        "password": _rsa_encrypt(PASSWORD),
        "areaCode": AREA_CODE,
    })
    r = SESSION.post(API_BASE + "/user-server/open-api/login",
                     data=body.encode("utf-8"),
                     headers={"Content-type": "application/json; charset=utf-8",
                              "X-Lang": "1", "X-Channel": CHANNEL,
                              "X-Sign": _sign(body)},
                     timeout=15)
    r.raise_for_status()
    j = r.json()
    if j.get("code") != 0:
        raise RuntimeError(f"登录失败 code={j.get('code')} msg={j.get('msg')}")
    return j["data"]["token"]


def _follow_headers() -> dict:
    return {
        "Host": _FOLLOW_HOST,
        "Authorization": TOKEN,
        "X-Uid": X_UID, "X-Dev-Id": X_DEV_ID,
        "X-Type": "2", "X-Ver": "10.1.1", "X-Dt": "t1",
        "X-Net-Type": "n1", "X-Dev-Info": "h5", "X-Lang": "2",
        "Origin": REF_BASE or ("https://" + _FOLLOW_HOST),
        "Referer": (REF_BASE or ("https://" + _FOLLOW_HOST)) + "/",
        "User-Agent": APP_UA,
        "Accept": "application/json, text/plain, */*",
    }


def fetch_detail() -> dict:
    r = SESSION.get(API_BASE_2 + PATH_DETAIL,
                    params={"strategyId": STRATEGY_ID, "investId": INVEST_ID},
                    headers=_follow_headers(), timeout=15)
    r.raise_for_status()
    j = r.json()
    if j.get("code") != 0:
        raise RuntimeError(f"持仓接口失败 code={j.get('code')} msg={j.get('msg')}")
    return j["data"]


def fetch_orders(limit=20) -> list:
    try:
        r = SESSION.get(API_BASE_2 + PATH_SWITCH,
                        params={"businessType": "S", "investId": INVEST_ID,
                                "offset": 0, "limit": limit},
                        headers=_follow_headers(), timeout=15)
        r.raise_for_status()
        j = r.json()
        if j.get("code") != 0:
            return []
        data = j.get("data") or []
        if isinstance(data, dict):
            data = (data.get("list") or data.get("records")
                    or data.get("rows") or [])
        return data if isinstance(data, list) else []
    except Exception:
        return []


def build_result(d: dict) -> dict:
    total = float(d.get("currentMoney", 0))
    cash = float(d.get("cash", 0))
    stocks = []
    for p in d.get("position") or []:
        mv = float(p.get("marketValue", 0))
        qty = float(p.get("amount", 0))
        stocks.append({
            "ticker": p.get("stockCode", ""),
            "name": p.get("stockName", ""),
            "quantity": qty,
            "market_value": mv,
            "price": float(p.get("curPrice", 0)),
            "cost": float(p.get("costPrice", 0)),
            "pct_of_total": round(mv / total * 100, 2) if total else 0.0,
        })
    stocks.sort(key=lambda x: -x["market_value"])
    return {
        "ts": datetime.now(NY_TZ).strftime("%Y-%m-%d %H:%M:%S"),
        "strategy": d.get("name", ""),
        "currency": "USD" if d.get("currency") == 3 else str(d.get("currency")),
        "total_asset": total,
        "cash": cash,
        "cash_pct": round(cash / total * 100, 2) if total else 0.0,
        "securities_value": float(d.get("totalMarketValue", 0)),
        "total_profit": float(d.get("currentProfit", 0)),
        "stocks": stocks,
    }


# ---------------- 盘中判断 ----------------
def market_open(now_ny) -> bool:
    if now_ny.weekday() >= 5:
        return False
    hm = (now_ny.hour, now_ny.minute)
    # 监控窗 = 美股**完整交易时段**(含盘前 4:00 起 / 盘后到 20:00 NY)。
    # 基准的调仓可能发生在盘前或夜盘, 检测本质是持仓股数 diff, 任何时段
    # 都能做; 旧版只在 9:30-16:05 检测 -> 盘前/夜盘调仓要等到下一个
    # regular session 才被发现(2026-10 下旬用户反馈"夜盘和盘前没有检测")。
    # 交易能力由 alpaca_trade.py 自己的窗口决定, 这里只管"看一眼、推一下"。
    return (4, 0) <= hm <= (20, 0)


# ---------------- 状态与 diff ----------------
def load_state() -> dict:
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"positions": {}, "known_order_ids": [], "last_summary_date": ""}


def save_state(st: dict):
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)


LATEST_FILE = os.path.join(DATA_DIR, "latest.json")


def write_latest(r: dict, rebalance: bool):
    """每轮写出当前目标权重+同步总值, 供 alpaca_trade.py 镜像执行"""
    os.makedirs(DATA_DIR, exist_ok=True)
    payload = {
        "ts": r["ts"],
        "total_asset": r["total_asset"],
        "currency": r["currency"],
        "weights": {s["ticker"]: s["pct_of_total"]
                    for s in r["stocks"] if s["quantity"] > 0},
        # 日报持仓表用: 每票基准成本价/现价 -> 持仓盈亏(2026-11-05 用户定稿,
        # 旧版用"股价自对战起点涨跌"被用户判为错误: 持仓多是起点前建好的,
        # ISRG 起点后才涨 11.7% 才买入, 显示 +11.8% 而持仓实际 +0.1%)
        "costs": {s["ticker"]: s["cost"]
                  for s in r["stocks"] if s["quantity"] > 0 and s["cost"]},
        "prices": {s["ticker"]: s["price"]
                   for s in r["stocks"] if s["quantity"] > 0 and s["price"]},
        "rebalance": rebalance,
    }
    with open(LATEST_FILE, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False)


def diff_positions(prev: dict, cur: dict) -> list:
    """返回 (ticker, 原股数, 新股数) 列表; 股数变化才是真调仓(比例会随行情波动)"""
    out = []
    for t in sorted(set(prev) | set(cur)):
        old, new = prev.get(t), cur.get(t)
        old = 0.0 if old is None else float(old)
        new = 0.0 if new is None else float(new)
        if abs(old - new) < 1e-9:
            continue
        out.append((t, old, new))
    return out


def order_brief(o: dict) -> str:
    oid = o.get("orderId") or o.get("id") or "?"
    code = o.get("stockCode") or o.get("code") or ""
    name = o.get("stockName") or o.get("name") or code or "?"
    vol = o.get("volume") or o.get("orderVolume") or 0
    price = o.get("price") or o.get("dealPrice") or 0
    typ = o.get("type") or o.get("switchType") or ""
    typ_label = {"1": "买入", "2": "卖出", 1: "买入", 2: "卖出"}.get(typ, str(typ))
    try:
        price = float(price)
        vol = float(vol)
        ps = f"@ {price:,.2f}"
        vs = f"{vol:g} 股"
    except Exception:
        ps, vs = f"@ {price}", f"{vol} 股"
    bt = o.get("businessTime") or ""
    if isinstance(bt, (int, float)) and bt > 1e12:
        bt = datetime.fromtimestamp(bt / 1000).strftime("%m-%d %H:%M")
    elif isinstance(bt, (int, float)):
        bt = ""
    return f"{name}({code}) {typ_label} {vs} {ps} {bt} [order {oid}]"


# ---------------- 推送 ----------------
def webhook_urls() -> list:
    """收集所有推送地址, 支持多渠道并存。

    来源1: NOTIFY_URL            (可用 英文逗号/分号/空格/换行 分隔多个地址)
    来源2: NOTIFY_URL_2     (飞书机器人专用, 与上面互不影响)
    """
    blobs = [NOTIFY_URL, os.environ.get("NOTIFY_URL_2", "").strip()]
    urls = []
    for blob in blobs:
        if not blob:
            continue
        for u in re.split(r"[,;\s]+", blob):
            u = u.strip()
            if u and u not in urls:
                urls.append(u)
    return urls


def _push_one(url: str, title: str, text: str):
    if "sctapi.ftqq.com" in url:  # Server酱
        r = SESSION.post(url, json={"title": title, "desp": text}, timeout=15)
    elif "qyapi.weixin.qq.com" in url:  # 企业微信群机器人
        r = SESSION.post(url, json={"msgtype": "markdown",
                                    "markdown": {"content": f"**{title}**\n{text}"}},
                         timeout=15)
    elif "oapi.dingtalk.com" in url:  # 钉钉群机器人
        r = SESSION.post(url, json={"msgtype": "markdown",
                                   "markdown": {"title": title, "text": text}},
                         timeout=15)
    elif "api.telegram.org" in url:  # Telegram Bot
        chat = os.environ.get("NOTIFY_CHAT", "")
        r = SESSION.post(url, json={"chat_id": chat,
                                    "text": f"{title}\n{text}"}, timeout=15)
    elif "open.feishu.cn" in url:  # 飞书自定义机器人
        # 签名校验模式: 地址填 webhook地址?secret=你的签名密钥
        payload = {"msg_type": "text", "content": {"text": f"{title}\n{text}"}}
        q = parse_qs(urlparse(url).query)
        if q.get("secret"):
            ts = str(int(time.time()))
            sign = base64.b64encode(hmac.new(
                f"{ts}\n{q['secret'][0]}".encode(), b"",
                hashlib.sha256).digest()).decode()
            payload["timestamp"] = ts
            payload["sign"] = sign
        r = SESSION.post(url.split("?")[0], json=payload, timeout=15)
    else:
        r = SESSION.post(url, json={"title": title, "content": text}, timeout=15)
    return r


def push(title: str, text: str):
    urls = webhook_urls()
    if not urls:
        print(f"[PUSH-DISABLED] {title}\n{text}")
        return
    for url in urls:
        host = urlparse(url).netloc or url[:30]
        try:
            r = _push_one(url, title, text)
            print(f"[PUSH -> {host}] {r.status_code} {r.text[:120]}")
        except Exception as e:
            print(f"[PUSH-ERROR -> {host}] {type(e).__name__}: {e}")


def snapshot_text(r: dict, changes=None, new_orders=None) -> str:
    """完整版, 仅用于 Actions 控制台日志(不推送)"""
    lines = [f"[{r['ts']} NY] 持仓 {len([s for s in r['stocks'] if s['quantity'] > 0])} 只, "
             f"总资产 {r['total_asset']:,.2f} {r['currency']}"]
    for s in r["stocks"]:
        if s["quantity"] == 0:
            continue
        lines.append(f"{s['ticker']:<8} {s['quantity']:>6g} 股  "
                     f"{s['market_value']:>12,.2f}  ({s['pct_of_total']}%)")
    if changes:
        lines += ["", "== 调仓明细 =="] + [f"  {c[0]}: {c[1]:g} -> {c[2]:g} 股" for c in changes]
    if new_orders:
        lines += ["", "== 最新订单 =="] + [f"  {order_brief(o)}" for o in new_orders[:6]]
    return "\n".join(lines)


def push_snapshot_text(r: dict) -> str:
    """推送版: 只有 股票代码 比例"""
    lines = [f"{s['ticker']} {s['pct_of_total']}%" for s in r["stocks"] if s["quantity"] > 0]
    return "\n".join(lines) if lines else "(空仓)"


def push_alert_text(result: dict, changes: list, prev_pcts: dict) -> str:
    """推送版: 变动的股票 之前比例 -> 目前比例"""
    lines = []
    for t, _old_q, _new_q in changes:
        cur_pct = next((s["pct_of_total"] for s in result["stocks"] if s["ticker"] == t), 0)
        prev = prev_pcts.get(t, 0)
        lines.append(f"{t} {prev}% -> {cur_pct}%")
    return "\n".join(lines) if lines else push_snapshot_text(result)


# ---------------- 主流程 ----------------
def main():
    now_ny = datetime.now(NY_TZ)
    print(f"[TIME] NY: {now_ny:%Y-%m-%d %H:%M:%S %Z}  manual={MANUAL}")

    if not MANUAL and not market_open(now_ny):
        print("[SKIP] 非美股盘中时段, 退出 (手动触发可强制运行)")
        return

    if not (PHONE and PASSWORD and PUBKEY and PRIVKEY):
        print("[FATAL] 缺少 Secrets: API_USER / API_PASS / "
              "API_PUBKEY / API_PRIVKEY")
        sys.exit(1)

    global TOKEN
    TOKEN = login()
    print("[TOKEN] 登录成功")

    result = build_result(fetch_detail())
    orders = fetch_orders()
    state = load_state()
    baseline = json.dumps(state, sort_keys=True)

    cur_pos = {s["ticker"]: s["quantity"] for s in result["stocks"]
               if s["quantity"] > 0}
    cur_pcts = {s["ticker"]: s["pct_of_total"] for s in result["stocks"]
                if s["quantity"] > 0}
    changes = diff_positions(state.get("positions", {}), cur_pos)

    known = list(state.get("known_order_ids") or [])
    new_orders = [o for o in orders
                  if str(o.get("orderId") or o.get("id") or "?") not in known]

    print(snapshot_text(result, changes, new_orders))

    # --- 每轮写出最新快照给镜像交易器 ---
    write_latest(result, bool(changes or new_orders))

    # --- 推送逻辑: 只在真实调仓(基准持仓股数变化)时推送;
    #     新订单流水只登记不推送(没成交不算调仓);
    #     收盘对战日报由 alpaca_trade.py 负责 ---
    if changes:
        push("调仓变动", push_alert_text(result, changes, state.get("pcts", {})))

    # --- 状态更新 (有实质变化才写, 避免每次运行都产生 commit) ---
    if changes or new_orders:
        state["positions"] = cur_pos
        state["pcts"] = cur_pcts
        state["ts"] = result["ts"]
    if new_orders:
        for o in new_orders:
            oid = str(o.get("orderId") or o.get("id") or "")
            if oid:
                known.append(oid)
        state["known_order_ids"] = known[-50:]
    if json.dumps(state, sort_keys=True) != baseline:
        save_state(state)
        print(f"[STATE] {STATE_FILE} updated (changes={bool(changes)}, "
              f"new_orders={len(new_orders)})")
    else:
        print("[STATE] no state change, skip commit")


if __name__ == "__main__":
    main()

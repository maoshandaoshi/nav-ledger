# -*- coding: utf-8 -*-
"""
Alpaca 镜像跟单执行器 (纸面 / 实盘)
===================================
配合 follow_action.py (监控基准持仓) 使用:
  monitor 每轮写 data/latest.json (目标权重 + 同步总值 + 是否发生调仓)
  本脚本读取后, 在 Alpaca 账户上镜像执行, 并记录"对战收益率"。
  执行账户由 EXEC_KEY 前缀自动识别: AK...=实盘 api.alpaca.markets,
  PK...=纸面 paper-api.alpaca.markets; 也可用 EXEC_BASE 显式覆盖。

执行策略 (2026-12-19 用户指定: 一档等待, 超时市价, 不再猜策略调仓时刻/价格):
  策略快照只有持仓权重, 拿不到它真正的调仓时间和成交价, 所以按"我们"
  发现目标后的等待时长分两段:
    0-10 分钟  买入挂 bid1 / 卖出挂 ask1   (第一档限价, 排队等成交)
    10 分钟后  市价单成交                  (确保跟上; 延长时段不能市价单,
                                             则留在买1/卖1 限价)
  在途挂单每轮重新定价: 换档强制撤旧挂新; 0-5 分钟内同档价格移动超过 0.1%
  才重挂(保队列); 进入第 5 分钟半程点后取消死区, 每轮对齐当前买1/卖1,
  撤单结果不明才暂停。

流动性护栏 (避免在成交差的票上付出过大冲击成本):
  - 盘口价差 > 3% 的票本轮跳过
  - 订单金额 > 该股 30 日均成交额(ADV) 10% 的票跳过并推送告警(每票每天一次)
  - 不做空: 卖出量以实际持仓为上限

收益率对战:
  - **起点 = 第一次"可执行的"镜像调仓那一轮**(盘中、非手动), 同一轮同一时刻
    取 基准 total_asset 与 Alpaca equity 作为双方基准 —— 起点这一刻两边
    收益率必然都是 0.00%; 收盘/周末/手动查询不会误启基线。
  - 之后 收益率 = 当前数额 / 起点数额 - 1, 每日收盘推送对比 + 执行滑点统计
  - 滑点 = (到达价-成交价)/到达价 (买) —— 正值 = 买得比信号到达时便宜

环境变量:
  EXEC_KEY / EXEC_SECRET   Alpaca 凭证 (必须; AK=实盘 / PK=纸面)
  EXEC_BASE                可选: 覆盖交易端点(默认按 key 前缀自动选)
  STRATEGY_CONF            目标别名 a/b/c -> 真实编号 (必须)
  NOTIFY_URL                   推送地址 (可选, 多个用 英文逗号/分号/换行 分隔)
  NOTIFY_URL_2            飞书机器人地址 (可选, 与 NOTIFY_URL 并存)
  MANUAL=1                       手动模式: 只报告状态, 不交易

推送约定(用户明确要求): 只有两类消息会推到手机 ——
  ① 调仓(由 follow_action.py 检测基准持仓变化后推送"股票代码+比例")
  ② 对战日报(固定**北京时间每个交易日 9:00**, 不随美东冬夏令时漂移;
     内容精简: 双方总收益+谁领先多少 pt + 持仓表(比例+自起点涨跌),
     其他一律不写; 全文只出现"基准"和"Alpaca")
流动性告警/镜像执行细节一律只打日志, 不推送。

时段(2026-10-22 扩展): 监控与镜像覆盖美股完整时段 4:00-20:00 NY,
  盘前/盘后的调仓同样跟单(extended hours 限价单)。免费行情是 IEX 源,
  IEX 自身只有 8:00-9:30 / 16:00-17:00 延长时段, 之外报价陈旧就跳过下单。
"""
import base64
import hashlib
import hmac
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime
from urllib.parse import urlparse, parse_qs
from zoneinfo import ZoneInfo

import requests

import logutil

NY_TZ = ZoneInfo("America/New_York")
BJ_TZ = ZoneInfo("Asia/Shanghai")   # 日报固定北京时间 9:00 发, 不随美东冬夏令时漂移
DATA_DIR = os.environ.get("DATA_DIR", "data")
LATEST_FILE = os.path.join(DATA_DIR, "latest.json")   # monitor 写入
STATE_FILE = os.path.join(DATA_DIR, "trader.json")    # 本脚本状态(由 workflow commit 回仓)

ALPACA_KEY = os.environ.get("EXEC_KEY", "").strip()
EXEC_SECRET = os.environ.get("EXEC_SECRET", "").strip()
NOTIFY_URL = os.environ.get("NOTIFY_URL", "").strip()
MANUAL = os.environ.get("MANUAL", "").strip().lower() in ("1", "true", "yes")

# ---- 交易端点: 实盘/纸面自动识别 (2026-12-19 实盘就绪) ----------------
# Alpaca 实盘 key 以 AK 开头、纸面 key 以 PK 开头, 端点不同:
#   实盘 https://api.alpaca.markets/v2   纸面 https://paper-api.alpaca.markets/v2
# 以前这里写死 paper 端点 -> 把 EXEC_KEY/EXEC_SECRET 换成实盘 key 会 401。
# 需要强制指定时用 EXEC_BASE 覆盖(例如自建 mock)。
_EXEC_BASE_ENV = os.environ.get("EXEC_BASE", "").strip().rstrip("/")
if _EXEC_BASE_ENV:
    BASE = _EXEC_BASE_ENV
elif ALPACA_KEY.startswith("AK"):
    BASE = "https://api.alpaca.markets/v2"
else:
    BASE = "https://paper-api.alpaca.markets/v2"
IS_LIVE = "paper-api" not in BASE
MODE = "live" if IS_LIVE else "paper"
DATA = "https://data.alpaca.markets/v2"
# 行情源: 默认免费 IEX(盘前只有 8:00-9:30 ET 且有成交的票才有报价,
# 4:00-8:00 ET / 隔夜完全无数据, 会被报价陈旧护栏拦下)。订阅 Alpaca
# Algo Trader Plus 后把仓库 Variable DATA_FEED 设为 sip 即可拿到全市场
# 盘前报价, 盘前也能按买1/卖1 挂单。
DATA_FEED = (os.environ.get("DATA_FEED", "iex").strip().lower() or "iex")


# ---- 多跟单账户 (2026-12-23) -------------------------------------------
# 可以同时跑多个 Alpaca 账户:
#   1) EXEC_KEY / EXEC_SECRET 原样有效: 作为 1 号账户 id="main",
#      继续用原状态文件 trader.json(历史持仓/挂单/滑点统计不断档);
#   2) 追加账户放仓库 secret EXEC_ACCOUNTS (JSON 列表):
#        [{"id":"p2","key":"PK...","secret":"...","label":"可选显示名"}]
#      id 只允许小写字母/数字/_/- (最长 16); 新账户状态文件 trader_<id>.json。
# 实盘账户(key 以 AK 开头, 或 base 不是 paper-api)永远排在纸面之前, 并优先
# 成为主账户(日报/对战账本里的 "Alpaca"); 同类别内保持配置顺序。
# 每个账户独立: 各自的对战账本净值/持仓/挂单/滑点统计/目标股数(按各自权益)。
_ACCT_ID = re.compile(r"^[a-z0-9][a-z0-9_-]{0,15}$")
_ACCTS_CACHE = None


def _mk_acct(aid, key, secret, base="", label=""):
    key, secret = str(key or "").strip(), str(secret or "").strip()
    aid = str(aid or "").strip().lower()
    if not (key and secret):
        return None
    if not _ACCT_ID.match(aid):
        print(f"[ACCT-CFG] 账户 id 不合法(需小写字母数字_-): {aid!r}, 跳过")
        return None
    base = str(base or "").strip().rstrip("/")
    if not base:
        base = ("https://api.alpaca.markets/v2" if key.startswith("AK")
                else "https://paper-api.alpaca.markets/v2")
    live = "paper-api" not in base
    st_file = (STATE_FILE if aid == "main"
               else os.path.join(DATA_DIR, "trader_%s.json" % aid))
    return {"id": aid, "key": key, "secret": secret, "base": base,
            "live": live, "mode": "live" if live else "paper",
            "label": str(label or "").strip(), "state_file": st_file}


def load_accounts() -> list:
    """解析全部跟单账户, 实盘优先排序(稳定: 同类保持配置顺序)。"""
    global _ACCTS_CACHE
    if _ACCTS_CACHE is not None:
        return _ACCTS_CACHE
    out = []
    k0 = os.environ.get("EXEC_KEY", "").strip()
    s0 = os.environ.get("EXEC_SECRET", "").strip()
    if k0 and s0:
        a0 = _mk_acct("main", k0, s0, os.environ.get("EXEC_BASE", ""))
        if a0:
            out.append(a0)
    raw = os.environ.get("EXEC_ACCOUNTS", "").strip()
    if raw:
        try:
            arr = json.loads(raw)
            if isinstance(arr, dict):
                arr = [dict(v, id=k) for k, v in arr.items() if isinstance(v, dict)]
            if not isinstance(arr, list):
                raise ValueError("需要 JSON 列表")
            for i, c in enumerate(arr):
                if not isinstance(c, dict):
                    continue
                a = _mk_acct(c.get("id") or ("acct%d" % (i + 2)), c.get("key"),
                             c.get("secret"), c.get("base"), c.get("label") or "")
                if a and all(a["id"] != x["id"] and a["key"] != x["key"] for x in out):
                    out.append(a)
                elif a:
                    print(f"[ACCT-CFG] 账户 id/key 重复 {a['id']}, 跳过")
        except Exception as e:
            # 不把原始值打进日志(可能含密钥)
            print(f"[ACCT-CFG] EXEC_ACCOUNTS 解析失败 {type(e).__name__}: {e}")
    out.sort(key=lambda a: (0 if a["live"] else 1))
    _ACCTS_CACHE = out
    return out


def use_account(acct: dict):
    """把模块级账户上下文切到 acct(顺序执行, 无并发)。"""
    global ALPACA_KEY, EXEC_SECRET, BASE, IS_LIVE, MODE, STATE_FILE
    ALPACA_KEY = acct["key"]
    EXEC_SECRET = acct["secret"]
    BASE = acct["base"]
    IS_LIVE = acct["live"]
    MODE = acct["mode"]
    STATE_FILE = acct["state_file"]


def acct_label(acct: dict, primary: bool) -> str:
    """日报/日志里的展示名。主账户为 "Alpaca", 副账户 "Alpaca p2";
    实盘账户追加 " 实盘" 后缀。"""
    if acct.get("label"):
        return acct["label"]
    base = "Alpaca" if primary else ("Alpaca " + acct["id"])
    return base + (" 实盘" if acct.get("live") else "")


# ---------------- 执行参数 (客观规则, 可调) ----------------
def _fenv(name, default):
    """env 可调: 便于一键回退到旧行为, 不必改代码重发版。"""
    try:
        return float(os.environ.get(name, default))
    except (TypeError, ValueError):
        return float(default)


def _qty_of(notional: float, px: float) -> int:
    """目标金额 -> 股数。round 消除 int() 的系统性少配(每票平均半股)。
    PRECISE_QTY=0 回退旧的向下取整。"""
    if px <= 0:
        return 0
    q = notional / px
    return max(int(round(q)) if PRECISE_QTY else int(q), 0)


MAX_SPREAD = 0.03          # 盘口价差 > 3% 跳过
MAX_ADV_PART = 0.10         # 订单金额 > ADV 10% 跳过
REPLACE_EPS = 0.001         # 现有挂单价格与新价差 <0.1% 时不重挂(保队列)
# 2026-12-09 降换手(用户确认"改 2 就行"): 碎片买入门槛保留。
MIN_ORDER_NOTIONAL = 200.0   # 单票目标金额 < $200 不建仓(小本金上的碎片)
STALE_REFRESH_MIN = 60.0    # 信号超过 60 分钟视为陈旧: arrival 刷新为当前
                            # 中间价, 否则锚点钉在几天前的价格上(周末/会话
                            # 中断后判断失真)。每 60 分钟最多刷新一次。

# ---- 2026-12-19 跟单执行规则(用户指定: 一档等待 10 分钟, 超时直接市价) ----
# 策略快照拿不到实际调仓时刻与成交价, 不用 arrival 做定价锚点
# (arrival 只保留作滑点统计基准, 口径一字不改):
#   0-10 分钟  -> 买1 / 卖1 限价
#   10 分钟后  -> 市价单 (延长时段无市价单, 留在买1/卖1 限价)
# 不碰净值/账本/日报口径, 不改目标权重与风险特征, 不动交易军规。
LADDER_STEP_MIN = _fenv("LADDER_STEP_MIN", 10.0)  # 限价等待窗口(分钟)
# 2026-12-20 用户指定: 第 5 分钟起把挂单价对齐到"当时此刻"的买1/卖1。
# 0-5 分钟仍用 REPLACE_EPS(0.1%) 死区保队列; >=5 分钟任意 1 分钱变动都
# 撤旧挂新, 避免单边行情里挂单停在原价、10 分钟后只能市价追。
LADDER_MID_MIN = _fenv("LADDER_MID_MIN", 5.0)     # 半程对齐点(分钟)
# 精确配置: int() 向下取整让每票平均少配半股, 累积成额外现金拖累。
PRECISE_QTY = _fenv("PRECISE_QTY", 1.0)          # 0 = 回退 int()

SESSION = requests.Session()

def _hdr():
    return {"APCA-API-KEY-ID": ALPACA_KEY, "APCA-API-SECRET-KEY": EXEC_SECRET}


def market_open(now_ny) -> bool:
    """可执行窗口 = 美股 23/5(2026-12-06 起): 周日21:00→周五20:00 NY,
    每天 20:00-21:00 休市。隔夜时段(21:00→次日4:00)也尝试镜像下单,
    但是否真能成交交给盘口护栏 —— IEX 免费源隔夜无成交, 报价陈旧会被
    _order_one 的 10 分钟陈旧检查拦下(对 SGOV/TLT/TZA/GDX 这类 ETF 隔夜
    基本无成交, 所以实际不会盲飞; 策略隔夜调仓照样被检测+记录, 等日间
    报价恢复后再跟单)。
    """
    wd = now_ny.weekday()
    t = now_ny.hour * 60 + now_ny.minute
    if wd == 5:                             # 周六全天休市
        return False
    if wd == 6:                             # 周日 21:00 开盘
        return t >= 21 * 60
    if wd == 4:                             # 周五 20:00 收盘
        return t < 20 * 60
    return not (20 * 60 <= t < 21 * 60)     # 周一~周四: 仅 20-21 休市


def regular_hours(now_ny) -> bool:
    """常规时段 9:30-16:00(用于判断盘口是否来自连续竞价)"""
    if now_ny.weekday() >= 5:
        return False
    t = now_ny.hour * 60 + now_ny.minute
    return 9 * 60 + 30 <= t < 16 * 60


def regular_session_open(now_ny) -> bool:
    """此刻是否真的处于常规连续竞价(含节假日/半日市提前收盘判定)。

    本地 regular_hours 只看星期与钟点, 节假日(如感恩节)也会认为 9:30-16:00
    在交易 —— 实盘此时下市价单会被拒/挂到下一交易日。这里在本地窗口内再问
    一次 Alpaca /clock 的 is_open; 查询失败沿用本地判断(fail-open, 不卡死)。
    """
    if not regular_hours(now_ny):
        return False
    try:
        j = api_get("/clock")
        if isinstance(j, dict) and "is_open" in j:
            return bool(j.get("is_open"))
    except Exception as e:
        print(f"[CLOCK] 查询失败 {type(e).__name__}, 沿用本地时段判断")
    return True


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
            print(f"[PUSH -> {host}] {r.status_code} {r.text[:100]}")
        except Exception as e:
            print(f"[PUSH-ERROR -> {host}] {type(e).__name__}: {e}")


# ---------------- Alpaca API ----------------
def api_get(path, params=None):
    r = SESSION.get(f"{BASE}{path}", headers=_hdr(), params=params, timeout=15)
    r.raise_for_status()
    return r.json()


def account():
    return api_get("/account")


def positions_map():
    out = {}
    for p in api_get("/positions"):
        try:
            out[p["symbol"]] = int(float(p["qty"]))
        except Exception:
            pass
    return out


def open_orders():
    """查询未完成挂单。返回 list; **查询失败返回 None**(与空列表 [] 严格区分)。
    2026-10-15 事故: 旧版 except 静默返回 [], execute() 把'查询失败'当成'没有挂单',
    每 90 秒重复挂单, INTC/ITB/MSTR 买单各成交 5-6 次, CRL 超持 124 股。
    """
    last = None
    for attempt in range(3):
        try:
            r = SESSION.get(f"{BASE}/orders?status=open&limit=50&nested=false",
                            headers=_hdr(), timeout=15)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            last = e
            print(f"[OO-ERR] attempt {attempt + 1}/3: {type(e).__name__}: {e}")
            time.sleep(1.0)
    print(f"[OO-FAIL] open_orders 查询失败({last}), 返回 None -> 调用方必须熔断")
    return None


def order_status(oid: str):
    """查单个订单状态; 失败返回 None"""
    try:
        return api_get(f"/orders/{oid}")
    except Exception as e:
        print(f"[OO-ERR] order_status {oid[:8]}: {type(e).__name__}: {e}")
        return None


def cancel_by_id(oid: str) -> str:
    """按 ID 撤单。返回 'ok'(已撤或本来就没有) / 'gone'(404 已不存在) / 'fail'"""
    try:
        r = SESSION.delete(f"{BASE}/orders/{oid}", headers=_hdr(), timeout=15)
        if r.status_code in (200, 204, 404, 422):
            return "ok"
        print(f"[WARN] cancel_by_id {oid[:8]}: {r.status_code} {r.text[:80]}")
        return "fail"
    except Exception as e:
        print(f"[WARN] cancel_by_id {oid[:8]}: {e}")
        return "fail"


def place_limit(sym, side, qty, px):
    r = SESSION.post(f"{BASE}/orders", headers=_hdr(), timeout=15, json={
        "symbol": sym, "qty": str(int(qty)), "side": side,
        "type": "limit", "limit_price": f"{px:.2f}",
        "time_in_force": "day", "extended_hours": True,
        "client_order_id": f"m{sym[:10]}{int(time.time()*1000)}",
    })
    if r.status_code in (200, 201):
        o = r.json()
        print(f"[ORDER] {side} {qty} {sym} @ {px:.2f} id={o.get('id','')[:8]}")
        return o
    print(f"[ORDER-REJECT] {side} {qty} {sym} @ {px:.2f}: "
          f"{r.status_code} {r.text[:120]}")
    return None


def place_market(sym, side, qty):
    """市价单(仅常规时段可用; 延长时段由调用方退回限价单)。"""
    r = SESSION.post(f"{BASE}/orders", headers=_hdr(), timeout=15, json={
        "symbol": sym, "qty": str(int(qty)), "side": side,
        "type": "market", "time_in_force": "day",
        "client_order_id": f"m{sym[:10]}{int(time.time()*1000)}",
    })
    if r.status_code in (200, 201):
        o = r.json()
        print(f"[ORDER] {side} {qty} {sym} @ market id={o.get('id','')[:8]}")
        return o
    print(f"[ORDER-REJECT] {side} {qty} {sym} @ market: "
          f"{r.status_code} {r.text[:120]}")
    return None


def _parse_snapshot(s: dict) -> dict:
    """把单票 snapshot JSON 解析成统一盘口字典。"""
    q = s.get("latestQuote") or {}
    bid = float(q.get("bp") or 0)
    ask = float(q.get("ap") or 0)
    lt = float((s.get("latestTrade") or {}).get("p") or 0)
    dc = float((s.get("dailyBar") or {}).get("c") or 0)
    # 无真实盘口时用最新价同时充当买卖价。
    # 旧版 bid=min(lt,dc) ask=max(lt,dc) 会**伪造**一个 |最新价-收盘价|
    # 的价差: 行情波动大时直接超过 MAX_SPREAD, 把整只票锁死
    # (2026-10-16 MSTR/TEM 清理卖盘被伪价差挡了半小时)。
    ref = lt or dc
    if bid <= 0:
        bid = min(ask, ref) if ask > 0 else ref
    if ask <= 0:
        ask = max(bid, ref) if bid > 0 else ref
    if bid <= 0 or ask <= 0 or ask < bid:
        return {"ok": False}
    return {"ok": True, "bid": bid, "ask": ask, "mid": (bid + ask) / 2,
            "bid_sz": max(0, int(q.get("bs") or 0)),
            "ask_sz": max(0, int(q.get("as") or 0)),
            "t": str((s.get("latestTrade") or {}).get("t") or "")}


SNAPSHOT_BATCH = 100            # 单次 symbols 上限(留足余量)


def quotes_of(syms: list) -> dict:
    """批量取盘口快照: 一次请求拿全部标的, 同一时点报价。

    2026-12-11: 旧版 _order_one 逐票调 quote_of, 十几只票首末相差几十秒,
    同一轮里"比信号价更便宜/更贵"的判断其实来自不同时点的行情, 而且每票
    一次 HTTP。改为一轮一次批量请求(symbols=...&feed=iex), 消除时点漂移、
    减少 API 调用; 返回 {sym: quote_dict}, 只含 ok=True 的票, 缺价票由
    _order_one 回落到单票兜底(与旧行为一致)。
    """
    out = {}
    todo = [s for s in dict.fromkeys(syms or []) if s]
    for i in range(0, len(todo), SNAPSHOT_BATCH):
        chunk = todo[i:i + SNAPSHOT_BATCH]
        try:
            r = SESSION.get(f"{DATA}/stocks/snapshots", headers=_hdr(),
                            params={"symbols": ",".join(chunk), "feed": DATA_FEED},
                            timeout=15)
            if r.status_code != 200:
                continue
            j = r.json() or {}
            # 两种响应形态都兼容: {"snapshots": {...}} 包装版, 以及
            # 直接 {sym: snapshot} 的扁平版(race3.px_of 按后者写)。
            snap = j.get("snapshots") if isinstance(j.get("snapshots"), dict) else j
            for sym in chunk:
                s = snap.get(sym)
                if not s:
                    continue
                p = _parse_snapshot(s)
                if p["ok"]:
                    out[sym] = p
        except Exception as e:
            print(f"[QUOTES-ERR] {e}")
    return out


def quote_of(sym) -> dict:
    """单票盘口(兜底/兼容入口)。返回 {bid, ask, mid, bid_sz, ask_sz, ok}。
    bid_sz/ask_sz = 盘口可见股数(IEX latestQuote 的 bs/as), 0 表示未知。

    保留原单票端点: 新目标到来时 arrival(滑点统计基准)仍从这里取值,
    用户明确禁止改统计口径, 所以这条路径一字不动, 只共用解析函数。
    """
    try:
        r = SESSION.get(f"{DATA}/stocks/{sym}/snapshot",
                        headers=_hdr(), params={"feed": DATA_FEED}, timeout=15)
        if r.status_code != 200:
            return {"ok": False}
        return _parse_snapshot(r.json() or {})
    except Exception as e:
        print(f"[QUOTE-ERR] {sym}: {e}")
        return {"ok": False}


def adv_dollars(sym) -> float:
    """30 日均日成交额 (美元)"""
    try:
        r = SESSION.get(f"{DATA}/stocks/{sym}/bars", headers=_hdr(),
                        params={"timeframe": "1Day", "limit": 30, "feed": DATA_FEED},
                        timeout=15)
        if r.status_code != 200:
            return 0.0
        bars = r.json().get("bars") or []
        if not bars:
            return 0.0
        return sum(float(b.get("c", 0)) * float(b.get("v", 0)) for b in bars) / len(bars)
    except Exception:
        return 0.0


# ---------------- 状态 ----------------
def load_state() -> dict:
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, encoding="utf-8") as f:
                st = json.load(f)
            st.setdefault("pending", {})     # 本地挂单登记(防重复挂单)
            st.setdefault("seen_fills", [])  # 已统计的成交单 id(防重复累计)
            st.setdefault("new_seen", {})    # 新标的首次出现时刻(延迟建仓用)
            return st
        except Exception:
            pass
    return {"targets": {}, "arrival": {}, "arrival_ts": {},
            "wait_since": {}, "desired_qty": {},
            "target_ts": None, "target_src_ts": None, "race": None,
            "pending": {}, "seen_fills": [], "new_seen": {},
            "exec": {"fills": 0, "buy_notional": 0, "buy_slip": 0,
                     "sell_notional": 0, "sell_slip": 0},
            "warned": {}, "last_report": "", "last_fill_check": None}


def save_state(st):
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)


def _reset_trading_state(st: dict):
    """纸面 <-> 实盘 切换时清空镜像交易状态(2026-12-19 实盘就绪)。

    纸面账户留下的 targets/desired_qty(按纸面权益算的股数)、pending 订单号、
    arrival/滑点统计、日报标记 全部属于另一个账户, 绝不能带到实盘:
    不清空就会按纸面权益的目标股数去操作实盘, 或用纸面订单号撤单。
    清空后 src=None, 下一份 latest.json 会触发一次强制重设目标(按实盘权益)。
    """
    st.update({
        "targets": {}, "desired_qty": {}, "arrival": {}, "arrival_ts": {},
        "wait_since": {}, "pending": {}, "new_seen": {}, "skip_reasons": {},
        "warned": {}, "seen_fills": [], "last_fill_check": None,
        "last_report": None, "src": None, "target_src_ts": None,
        "target_ts": None,
        "exec": {"fills": 0, "buy_notional": 0, "buy_slip": 0,
                 "sell_notional": 0, "sell_slip": 0},
    })


def _acct_blocked(acct: dict) -> str:
    """实盘账户被标记禁交易/冻结时返回字段名, 否则返回空串。"""
    for k in ("trading_blocked", "account_blocked", "trade_suspended_by_user"):
        if acct.get(k):
            return k
    return ""


def read_latest() -> dict:
    if os.path.exists(LATEST_FILE):
        try:
            with open(LATEST_FILE, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {}


# ---------------- 执行引擎 ----------------
def _plan_order(side: str, q: dict, wait_el: float) -> tuple:
    """跟单执行规则, 返回 (模式, 限价或 None)。

    wait_el = 该标的从**开始挂单**起已等待的分钟数(wait_since 独立计时),
              不是信号时刻起的全局时间。
    0-10 分钟   buy 挂 bid1 / sell 挂 ask1   (限价排队等成交)
    >=10 分钟   market                        (市价单, 保证跟上)
    """
    bid, ask = q["bid"], q["ask"]
    if wait_el < LADDER_STEP_MIN:
        if side == "buy":
            return "bid1", round(bid, 2)
        return "ask1", round(ask, 2)
    return "market", None


def cancel_and_confirm(sym: str, wait_s: float = 4.0) -> str:
    """撤掉 sym 全部挂单并**确认生效**后再返回。
    返回:
      'cancelled'  挂单已全部撤掉, 可以安全挂新单
      'filled'     有单在撤销前/撤销中成交(部分或全部), 需下轮重新对账
      'failed'     超时仍挂着, 保守起见本轮不挂新单
    竞态背景: 旧单挂在盘口排队, 撤单请求到达时它可能刚好成交,
    此时 Alpaca 撤单返回 404/422, 若忽略结果直接挂新单就会双重成交
    (2026-10-13 PDD 因此被买 3 次: 83.50/83.57/83.67 各 228 股)。
    """
    oo0 = open_orders()
    if oo0 is None:
        # 查询失败不能当成"没有挂单" -> 保守返回 failed(本轮不挂新单)
        print(f"[CANCEL] {sym} open_orders 查询失败, 无法确认撤单")
        return "failed"
    mine = [o for o in oo0 if o.get("symbol") == sym]
    if not mine:
        return "cancelled"
    for o in mine:
        cancel_by_id(o.get("id") or "")
    deadline = time.time() + wait_s
    while time.time() < deadline:
        oo1 = open_orders()
        if oo1 is None:                  # 查询失败: 继续等到超时, 不提前判成功
            time.sleep(0.5)
            continue
        left = [o for o in oo1 if o.get("symbol") == sym]
        if not left:
            return "cancelled"
        if any(float(o.get("filled_qty") or 0) > 0 for o in left):
            return "filled"
        time.sleep(0.5)
    for o in (open_orders() or []):
        if o.get("symbol") == sym and float(o.get("filled_qty") or 0) > 0:
            return "filled"
    return "failed"


def _order_one(st: dict, sym: str, desired: int, held: dict, oo: dict,
               now_ny, equity: float, quotes: dict | None = None,
               reg_open: bool | None = None):
    """把 sym 对齐到 desired 股。含撤单确认 + 挂单前复查, 保证不会重复下单。

    2026-12-19 用户指定规则: 0-10 分钟买1/卖1 限价 -> 10 分钟后市价单
    (延长时段留在买1/卖1 限价)。计时从该标的开始挂单起独立计算。
    """
    # 撤单结果不明的在途单: 宁可这轮不动, 也不冒叠单的风险
    if (st.get("pending") or {}).get(sym, {}).get("stuck"):
        _note_skip(st, sym, "stuck")
        print(f"[PENDING] {sym} 在途单状态不明, 本轮不挂新单")
        return
    cur = held.get(sym, 0)
    remaining = desired - cur
    if remaining == 0:
        st.get("wait_since", {}).pop(sym, None)
        if sym in oo:
            res = cancel_and_confirm(sym)
            print(f"[CANCEL] {sym} 已到位({cur}), 撤残余挂单 -> {res}")
        return

    q = (quotes or {}).get(sym)
    if q is None:
        q = quote_of(sym)          # 批量缺价 -> 单票兜底(旧行为)
    if not q["ok"]:
        _note_skip(st, sym, "no-quote")
        print(f"[SKIP] {sym}: 无有效报价")
        return
    # 盘前/盘后行情来自 IEX 免费源, IEX 自身只有 8:00-9:30 / 16:00-17:00
    # 的延长时段; 之外拿到的是**陈旧盘口**, 拿它挂单等于盲飞(限价挂在
    # 早已不存在的价位上)。常规时段不受影响 —— 那时 latestTrade 也可能
    # 因冷门票超过 10 分钟没成交, 但那是连续竞价的真实状态。
    reg = regular_hours(now_ny) if reg_open is None else bool(reg_open)
    if not reg and q.get("t"):
        try:
            ts = re.sub(r"\.(\d{6})\d+", r".\1",
                        str(q["t"]).replace("Z", "+00:00"))
            lt = datetime.fromisoformat(ts)
            age_min = (now_ny - lt.astimezone(NY_TZ)).total_seconds() / 60
            if age_min > 10:
                _note_skip(st, sym, "stale-quote")
                print(f"[SKIP] {sym}: 盘前/盘后报价陈旧 {age_min:.0f} 分钟"
                      f"(IEX 无成交), 本轮不下单")
                return
        except Exception:
            pass
    mid, spread = q["mid"], (q["ask"] - q["bid"]) / max(q["mid"], 1e-9)
    if spread > MAX_SPREAD:
        _note_skip(st, sym, "spread")
        _warn_once(st, sym, f"{sym} 盘口价差 {spread*100:.1f}% 过大"
                            f"(bid={q['bid']:.2f} ask={q['ask']:.2f}), 本轮跳过")
        return

    side = "buy" if remaining > 0 else "sell"
    qty = abs(remaining)
    if side == "sell":
        qty = min(qty, max(cur, 0))    # 不做空
        if qty == 0:
            return
    notional = qty * q["mid"]

    adv = adv_dollars(sym)
    if adv > 0 and notional > adv * MAX_ADV_PART:
        _note_skip(st, sym, "adv")
        _warn_once(st, sym, f"{sym} 订单金额 ${notional:,.0f} 超过其30日均"
                            f"成交额的10% (${adv:,.0f}), 跳过")
        return

    # ---- 到达价: 统计基准 arrival 保持旧行为一字不改(collect_fills 用),
    #     2026-12-18 起不再作为定价锚点, 定价只看盘口档位与等待时长。
    ats = st.setdefault("arrival_ts", {})
    now_ts = now_ny.timestamp()
    el = elapsed_min(now_ny, st)
    arrival = st["arrival"].get(sym)
    if not arrival or arrival <= 0:
        arrival = q["mid"]
        st["arrival"][sym] = arrival
        ats[sym] = now_ts
    elif (el > STALE_REFRESH_MIN
          and now_ts - float(ats.get(sym) or 0) > STALE_REFRESH_MIN * 60):
        print(f"[REFRESH] {sym} 信号已 {el:.0f} 分钟, 到达价 "
              f"{arrival:.2f} -> {q['mid']:.2f}")
        arrival = q["mid"]
        st["arrival"][sym] = arrival
        ats[sym] = now_ts

    # ---- 时间规则: 买1/卖1 限价等 10 分钟 -> 市价单 ----
    ws = st.setdefault("wait_since", {})
    since = float(ws.get(sym) or 0)
    if since <= 0:
        since = now_ts
        ws[sym] = now_ts
    wait_el = (now_ts - since) / 60
    mode, px = _plan_order(side, q, wait_el)
    if mode == "market" and not reg:
        # 非连续竞价(延长时段/节假日/半日市已收盘): Alpaca 不收市价单,
        # 留在买1/卖1 限价
        mode = "bid1" if side == "buy" else "ask1"
        px = round(q["bid"] if side == "buy" else q["ask"], 2)
        print(f"[LADDER] {sym} 延长时段不支持市价单, 留在 {mode} @ {px}")
    is_market = (mode == "market")
    px_est = px if (px and px > 0) else (q["ask"] if side == "buy" else q["bid"])
    if px_est <= 0:
        return

    # ---- 购买力: 现金不足时按可用资金先建部分, 不再整单跳过 ----
    hard_cap = qty                    # 缩量后的上限要一路带到"挂单前复查"
    if side == "buy":
        cash = st.get("_cash")
        if cash is not None and qty * px_est > cash * 0.98:
            if st.get("_sell_wait"):
                _note_skip(st, sym, "wait-cash")
                print(f"[WAIT-CASH] {sym} 需买 {qty} 股(约 ${qty*px_est:,.0f}), "
                      f"可用现金 ${cash:,.0f} 不足; 本轮有卖出在途, "
                      f"不缩量抢跑, 等回款后下一轮整单买")
                return
            afford = int(cash * 0.98 / px_est) if px_est > 0 else 0
            if afford <= 0:
                _note_skip(st, sym, "cash")
                print(f"[SKIP] {sym}: 可用资金不足, 本轮不建仓(下轮重试)")
                return
            print(f"[CASH-CAP] {sym} 现金不足, 先建 {afford}/{qty} 股, "
                  f"剩余下轮补")
            qty = min(qty, afford)
            hard_cap = qty

    exist = oo.get(sym)
    prev_p = (st.get("pending") or {}).get(sym) or {}
    if exist:
        same_kind = ((not is_market) and exist.get("side") == side
                     and str(exist.get("type") or "limit") == "limit")
        old_px = float(exist.get("limit_price") or 0)
        diff = abs(old_px - px) if px else None
        keep = (same_kind and prev_p.get("mode") == mode and old_px > 0
                and (diff < 1e-9
                     or (wait_el < LADDER_MID_MIN and diff / old_px < REPLACE_EPS)))
        if keep:
            print(f"[KEEP] {sym} 挂单 {old_px} 仍有效 ({mode})")
            return
        if diff is not None and diff >= 1e-9 and wait_el >= LADDER_MID_MIN:
            print(f"[REPRICE] {sym} 第 {wait_el:.1f} 分钟对齐当前 {mode}: "
                  f"{old_px:.2f} -> {px:.2f}")
        res = cancel_and_confirm(sym)
        if res != "cancelled":
            # 旧单成交中/撤不掉: 绝不叠加新单, 交给下一轮重新对账
            _note_skip(st, sym, "cancel")
            print(f"[EXEC] {sym} 旧单撤销结果={res}, 本轮不挂新单")
            return

    # ---- 挂单前最终复查: 撤单窗口内行情/持仓可能已变 ----
    held_now = positions_map()
    oo_now = open_orders()
    if oo_now is None:
        _note_skip(st, sym, "abort")
        print(f"[EXEC-ABORT] {sym} 复查时 open_orders 查询失败, 本轮不挂新单")
        return
    oo_syms = {o["symbol"] for o in oo_now}
    if sym in oo_syms:
        _note_skip(st, sym, "open-order")
        print(f"[EXEC] {sym} 撤单后仍有挂单存在, 本轮跳过")
        return
    cur_now = held_now.get(sym, 0)
    remaining_now = desired - cur_now
    if remaining_now == 0:
        print(f"[EXEC] {sym} 撤单期间已对齐({cur_now}), 无需再挂")
        return
    if (remaining_now > 0) != (remaining > 0):
        print(f"[EXEC] {sym} 撤单期间方向反转({remaining:+d}->{remaining_now:+d}), "
              f"本轮跳过")
        return
    qty = min(abs(remaining_now), hard_cap,
              max(cur_now, 0) if side == "sell" else abs(remaining_now))
    if qty <= 0:
        return
    if is_market:
        o = place_market(sym, side, qty)
    else:
        o = place_limit(sym, side, qty, px)
    print(f"[EXEC] {sym} 目标{desired} 现持{cur_now} 余{remaining_now:+d}"
          f" {side} {qty} {'@ market' if is_market else f'@ {px}'}"
          f" ({mode}, waited={wait_el:.1f}min, arrival={arrival:.2f})")

    # ---- 本地登记 + 挂单后成交确认(防重复挂单的最后防线) ----
    if not o:
        return
    oid = o.get("id")
    st["pending"][sym] = {"id": oid, "side": side, "qty": qty,
                          "px": px if not is_market else 0.0,
                          "mode": mode, "ts": f"{now_ny:%F %H:%M:%S}"}
    time.sleep(1.0 if is_market else 2.5)
    stt = order_status(oid)
    if stt and stt.get("status") == "filled":
        fq = float(stt.get("filled_qty") or 0)
        print(f"[ORDER-FILLED] {sym} {side} {fq:g} @ {stt.get('filled_avg_price')} "
              f"(挂单后立即成交)")
        st["pending"].pop(sym, None)
        if fq >= qty:
            ws.pop(sym, None)


def elapsed_min(now_ny, st: dict) -> float:
    try:
        target_dt = datetime.fromisoformat(st["target_ts"])
        return (now_ny - target_dt).total_seconds() / 60
    except Exception:
        return 0.0


def _reconcile_pending(st: dict):
    """对账本地登记的挂单(pending)。

    每轮调用。逻辑:
    1. Alpaca open 挂单 ∪ 本地 pending = 已知挂单宇宙
    2. 本地 pending 里 Alpaca 查不到的: 按 ID 显式撤单(撤成功/404/已成交都算清除)
    3. 本地 pending 里 Alpaca 还挂着的: 保留, 由 _order_one 的阶梯重挂处理
       (价格移动超 0.1% 撤旧挂新, 否则 KEEP —— 在途单不再是"冻结"理由)
    4. 撤单结果不明(网络失败等)的登记 stuck 标记: 该票本轮不挂新单,
       下一轮重试, 避免旧单可能还活着时叠单
    """
    oo = open_orders()
    if oo is None:
        return None                      # 查询失败: 调用方熔断
    # status=open 查询返回的即未完结集合(new/accepted/held/partially_filled 等),
    # 不再按 status 二次过滤, 否则 partially_filled 的单会被漏掉
    remote_ids = {o.get("id") for o in oo}
    for sym in list(st["pending"]):
        p = st["pending"][sym]
        oid = p.get("id")
        if oid in remote_ids:
            p.pop("stuck", None)         # 远端可见, 解除暂停标记
            continue                     # 远端还挂着, 正常
        # 远端查不到: 可能已成交/已撤/查询曾抽风。按 ID 显式撤一次兜底
        res = cancel_by_id(oid)
        stt = order_status(oid) if res == "ok" else None
        stt_status = (stt or {}).get("status")
        if stt_status == "filled":
            print(f"[RECONCILE] {sym} 挂单 {oid[:8]} 已成交, 清除登记")
            st["pending"].pop(sym, None)
        elif res == "ok":
            print(f"[RECONCILE] {sym} 挂单 {oid[:8]} 已撤销, 清除登记")
            st["pending"].pop(sym, None)
        else:
            print(f"[RECONCILE] {sym} 挂单 {oid[:8]} 状态不明({stt_status}), "
                  f"标记 stuck, 本轮不挂新单")
            p["stuck"] = True
    return oo


def execute(st: dict, now_ny, equity: float):
    targets = st["targets"]
    if not targets:
        return

    # ---- fail-closed: 挂单状态查不到就整体熔断, 绝不盲飞 ----
    oo_raw = _reconcile_pending(st)
    if oo_raw is None:
        print("[EXEC-ABORT] open_orders 查询失败, 本轮不执行任何订单(fail-closed)")
        return
    oo = {o["symbol"]: o for o in oo_raw}
    st["skip_reasons"] = {}      # 每轮重置: 只反映本轮未下单的原因

    held = positions_map()
    acct = account() or {}
    cash = float(acct.get("cash") or 0)
    bp = float(acct.get("buying_power") or 0)
    mult = str(acct.get("multiplier") or "").strip()
    # 可用买入资金: 纸面账户/现金账户用 cash(不用未交收资金, 避免 GFV);
    # 实盘保证金账户 cash 可能为负或未反映保证金购买力, 用 buying_power
    # (仓位仍按 equity×权重 定股数, 不会因此加杠杆)。
    st["_cash"] = max(
        bp if (IS_LIVE and mult not in ("", "1", "1.0")) else cash, 0.0)
    print(f"[EXEC] elapsed={elapsed_min(now_ny, st):.0f}min "
          f"targets={len(targets)} held={len(held)} open_orders={len(oo)} "
          f"pending={len(st['pending'])} cash={cash:,.2f} "
          f"bp={bp:,.2f} cap={st['_cash']:,.2f}")

    # 待处理清单 = 目标内股票 + 已持仓但不在目标里的股票(同步清仓了的, 必须同步清仓)
    work = {sym: st["desired_qty"].get(sym, 0) for sym in targets}
    for sym in held:
        if sym not in targets:
            work[sym] = 0
            print(f"[CLEANUP] {sym} 不在同步目标中, 计划清仓 {held[sym]} 股")

    # 2026-12-29: 本轮有"要卖的票"(减仓/清仓)或已有卖单挂在外面时, 现金不足
    # 的买单不缩量抢跑 —— 以前 cash 只够 1 股就先买 1 股, 用户在 Alpaca 看到
    # "通知 16.9->18.5 却只成交 1 股"; 其实余下资金要靠卖单回款, 等卖单成交
    # 下一轮就能整单买。见 _order_one 的 WAIT-CASH。
    st["_sell_wait"] = (
        any(work[sym] < held.get(sym, 0) for sym in work)
        or any(o.get("side") == "sell" for o in oo_raw))

    # ---- 一轮一次批量取全部待处理标的的盘口, 同一点报价 ----
    quotes = quotes_of(list(work))
    print(f"[EXEC] 批量盘口 {len(quotes)}/{len(work)} 票, 同一时点")
    # 常规时段是否真开市(含节假日/提前收盘); 每轮只问一次 /clock
    reg_open = regular_session_open(now_ny)

    # ---- 2026-12-12 修复①: 目标股数被"瞬时缺价"永久钉死为 0 ----
    # 新信号到来时 main() 逐票取 arrival, 某票若当时盘口取不到价, 就会
    # 把 desired_qty 写成 0; 之后 rebalance=False 的轮次不再重算目标股数,
    # 于是该票**永远不建仓**: 调仓推送照发, 但一笔订单都不会提交, 价格越走越远。
    # 这里用本轮批量报价补齐(碎片门槛不变); 不动 arrival / 净值 / 日报口径。
    dq = st.setdefault("desired_qty", {})
    for sym, w in targets.items():
        if dq.get(sym, 0) > 0:
            continue
        q = quotes.get(sym) or quote_of(sym)
        if not q.get("ok"):
            continue
        notional = equity * float(w) / 100.0
        px = q["mid"]
        if px <= 0 or notional < MIN_ORDER_NOTIONAL:
            continue
        n = _qty_of(notional, px)
        if n > 0:
            dq[sym] = n
            work[sym] = n
            print(f"[RECALC] {sym} 建仓时缺价漏配, 本轮按当前盘口补齐目标股数")

    # ---- 2026-12-12 修复②: 先卖后买 ----
    # 旧版 sorted(work) 按字母序, C 开头的建仓票排在清仓票前面, 买单先撞上
    # 现金不足被整单跳过; 卖出单排在后面才释放现金。先处理卖出/减仓/清仓,
    # 让同一轮(以及快扫复查轮)里现金尽快回笼, 买单才有机会成交。
    def _prio(sym):
        return (0 if work[sym] < held.get(sym, 0) else 1, sym)

    for sym in sorted(work, key=_prio):
        # 只有"撤单结果不明"的在途单才暂停挂新单; 正常在途单交给 _order_one
        # 走阶梯重挂。旧版一律跳过 -> 挂单永远停在初始价 (2026-10-16 NEM 买单
        # 115.21 挂了一下午没重定价, 收盘零成交, 5.6 万美金现金干看着)。
        p = st["pending"].get(sym) or {}
        if p.get("stuck"):
            _note_skip(st, sym, "stuck")
            print(f"[PENDING] {sym} 在途单状态不明({p.get('side')} "
                  f"{p.get('qty')}@{p.get('px')}), 本轮跳过")
            continue
        _order_one(st, sym, work[sym], held, oo, now_ny, equity,
                   quotes=quotes, reg_open=reg_open)

    sk = st.get("skip_reasons") or {}
    if sk:
        print(f"[EXEC-SKIP] 本轮未提交订单 {len(sk)} 票: " + ", ".join(
            f"{s}={r}" for s, r in sorted(sk.items())))


def _warn_once(st: dict, sym: str, msg: str):
    key = f"{sym}:{datetime.now(NY_TZ):%F}"
    if st["warned"].get(key):
        return
    st["warned"][key] = True
    st["warned"] = {k: v for k, v in st["warned"].items()
                    if k.split(":")[-1] >= f"{datetime.now(NY_TZ):%F}"}
    # 只记日志不推送: 用户约定只有"调仓"和"日报"两类消息(2026-10-17)
    print(f"[LIQ-WARN] {msg}")


def _note_skip(st: dict, sym: str, reason: str):
    """2026-12-12: 把"本轮没下单"的原因记进状态, 每轮汇总打一行日志。

    旧版这些跳过只走 _warn_once(每票每天一次、且不推送), 用户从手机端
    完全看不到"为什么调仓推送了却没订单"。这里只做可观测, 不新增推送类型,
    不改收益/净值/日报口径; 标的名在 CI 下仍由 logutil 打码。
    """
    st.setdefault("skip_reasons", {})[sym] = reason


def collect_fills(st: dict, now_ny):
    """统计成交滑点: 与到达价比较。按订单 id 去重(旧版每轮全量重复累计,
    2026-10-15 一天虚增 1194 笔)。

    2026-10-22 审计修正: 历史 exec 计数 5798 笔 vs 真实成交 141 笔,
    污染全部来自 10-15 去重修复之前; 修复后每日新增与 API 完全一致。
    此处再做两道加固:
      - after 走 params 传参(旧版拼进 URL 未编码冒号, 有被忽略的风险)
      - seen_fills 保持**有序列表**从头部淘汰(旧版 set->list 随机顺序
        截断, 会把未超期的 id 挤出去导致重复计数)
    """
    after = st.get("last_fill_check")
    try:
        params = {"status": "closed", "limit": 100, "nested": "false"}
        if after:
            params["after"] = after
        seen_list = list(st.get("seen_fills") or [])
        seen = set(seen_list)
        for o in api_get("/orders", params):
            if o.get("status") != "filled" or not str(o.get("client_order_id", "")).startswith("m"):
                continue
            oid = o.get("id")
            if oid in seen:
                continue
            fq, fpx = float(o.get("filled_qty") or 0), float(o.get("filled_avg_price") or 0)
            if fq <= 0 or fpx <= 0:
                continue
            sym, side = o["symbol"], o["side"]
            arrival = st["arrival"].get(sym)
            notional = fq * fpx
            ex = st["exec"]
            ex["fills"] += 1
            seen.add(oid)
            seen_list.append(oid)
            if arrival:
                slip = ((arrival - fpx) if side == "buy" else (fpx - arrival)) / arrival
                if side == "buy":
                    ex["buy_notional"] += notional
                    ex["buy_slip"] += slip * notional
                else:
                    ex["sell_notional"] += notional
                    ex["sell_slip"] += slip * notional
            print(f"[FILL] {side} {fq:g} {sym} @ {fpx} (arrival={arrival})")
        # 有序保留最近 2000 个 id(从头部淘汰最老的), 防 state 无限膨胀
        st["seen_fills"] = seen_list[-2000:]
    except Exception as e:
        print(f"[FILLS-ERR] {e}")
    st["last_fill_check"] = f"{now_ny.astimezone(ZoneInfo('UTC')):%F}T00:00:00Z"


# ---------------- 报告 ----------------
REPORT_FLAG = os.path.join(DATA_DIR, "report.flag")


def write_report_flag(day: str):
    """把"今日日报已发"落成一个只含日期的明文标记。

    状态主体是加密的, 但守卫(gate job)和另一个 runner 都要能在不解密的前提下
    判断"今天发过没有"; 一个只有 YYYY-MM-DD 的文件足够, 不含任何持仓信息。
    """
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(REPORT_FLAG, "w", encoding="utf-8") as f:
            f.write(day)
    except Exception as e:
        print(f"[WARN] 日报标记写入失败: {type(e).__name__}")


def remote_last_report() -> str:
    """读**远端仓库**的日报标记, 推送日报前做幂等校验。

    背景(双日报事故): 会话发完日报后 commit 尚未落地, 下一分钟新会话按旧
    检出启动, 本地标记仍是昨天 -> 再发一次。本地状态追不上多 runner 并发,
    只有远端仓库是唯一事实源。查询失败返回 "" (fail-open: 宁可重发)。
    """
    tok = os.environ.get("GH_TOKEN", "").strip()
    repo = os.environ.get("GITHUB_REPOSITORY", "").strip()
    if not (tok and repo):
        return ""
    try:
        r = SESSION.get(
            f"https://api.github.com/repos/{repo}/contents/data/report.flag",
            headers={"Authorization": f"Bearer {tok}",
                     "Accept": "application/vnd.github.raw",
                     "User-Agent": "market-client"},
            params={"ref": "main"}, timeout=15)
        if r.status_code != 200:
            print(f"[GH] 远端日报标记查询 {r.status_code}, 按未发送处理")
            return ""
        return (r.text or "").strip()
    except Exception as e:
        print(f"[GH] 远端 last_report 查询失败({type(e).__name__}: {e}), "
              f"按未发送处理")
        return ""



def data_get(path: str, params: dict):
    r = SESSION.get(f"{DATA}{path}", headers=_hdr(), params=params, timeout=15)
    r.raise_for_status()
    return r.json()


def day_close(sym: str, day: str):
    """某交易日的日线收盘价(对战起点基线用)。IEX 源; 当日无 bar 返回 None。"""
    try:
        bars = (data_get(f"/stocks/{sym}/bars",
                         params={"timeframe": "1Day", "start": day,
                                 "end": day, "limit": 10,
                                 "adjustment": "split", "feed": DATA_FEED}
                         ).get("bars") or [])
        for b in bars:
            if str(b.get("t", "")).startswith(day):
                return float(b["c"])
    except Exception as e:
        print(f"[BAR] {sym} {day} 日线获取失败: {type(e).__name__}: {e}")
    return None


def positions_px() -> dict:
    """当前持仓市值价 {sym: current_price}(Alpaca positions 接口自带)。"""
    out = {}
    try:
        for p in api_get("/positions"):
            try:
                out[p["symbol"]] = float(p["current_price"])
            except Exception:
                pass
    except Exception as e:
        print(f"[PX] 持仓现价获取失败: {type(e).__name__}: {e}")
    return out


def positions_detail() -> list:
    """真实持仓明细, 盈亏字段全部来自 Alpaca /positions(真实成交成本)。

    2026-12-09 用户指出日报盈亏错了: 旧版把"标的自 10-21 涨幅"当盈亏,
    三方同票同值, 既不是 Alpaca 账户的真实成交盈亏, 也不是策略组合的
    净值贡献。Alpaca 是真实账户, 接口直接给了:
      - unrealized_plpc         相对平均成本价的总盈亏比例(小数)
      - unrealized_intraday_plpc 当日盈亏比例(小数)
    拿不到时退回 avg_entry_price/current_price 手算总盈亏; 当日盈亏没有
    可靠来源就显示 "--"(绝不拿标的涨幅冒充账户当日盈亏)。
    """
    out = []
    try:
        for p in api_get("/positions"):
            try:
                sym = str(p["symbol"]).upper()
                cur = float(p.get("current_price") or 0)
                avg = float(p.get("avg_entry_price") or 0)
                d = {
                    "symbol": sym,
                    "qty": float(p.get("qty") or 0),
                    "market_value": float(p.get("market_value") or 0),
                    "current_price": cur,
                    "avg_entry_price": avg,
                    "unrealized_pl": float(p.get("unrealized_pl") or 0),
                    "unrealized_intraday_pl": float(p.get("unrealized_intraday_pl") or 0),
                }
                # 总盈亏: 接口字段优先; 缺字段用成本价与现价手算
                try:
                    d["total_plpc"] = float(p.get("unrealized_plpc"))
                except (TypeError, ValueError):
                    d["total_plpc"] = (cur / avg - 1) if avg > 0 and cur > 0 else None
                # 当日盈亏: 只认接口字段, 不用标的日涨幅冒充(那不是账户盈亏)
                try:
                    d["day_plpc"] = float(p.get("unrealized_intraday_plpc"))
                except (TypeError, ValueError):
                    d["day_plpc"] = None
                out.append(d)
            except Exception:
                continue
    except Exception as e:
        print(f"[POS] 持仓明细获取失败: {type(e).__name__}: {e}")
    return out


def _strategy_weights(alias: str) -> dict:
    """读 data/strategy_<别名>.json 里的当前权重(percent 单位)。缺失返回 {}。

    该文件由 strategy_action.py 每轮写入, 且随仓库 commit 同步到远端,
    日报进程与会话进程共享同一 DATA_DIR, 读到的就是最新组合快照。
    """
    j = logutil.read_state("strategy", alias, {})
    try:
        return {str(k).upper(): float(v) for k, v in (j.get("weights") or {}).items()}
    except Exception:
        return {}


def day_series(sym: str, start: str = "2026-10-21"):
    """起点至今的日线收盘 {YYYY-MM-DD: close}（IEX）。失败返回 {}。"""
    try:
        bars = (data_get(f"/stocks/{sym}/bars",
                         params={"timeframe": "1Day", "start": start,
                                 "limit": 100, "adjustment": "split",
                                 "feed": DATA_FEED}).get("bars") or [])
        return {str(b.get("t", ""))[:10]: float(b["c"]) for b in bars}
    except Exception as e:
        print(f"[SERIES] {sym} 日线失败: {type(e).__name__}: {e}")
        return {}


def _alpaca_hold_lines(details: list, equity: float, label: str = "Alpaca") -> list:
    """Alpaca 真实账户持仓表: 代码 / 实际比例 / 总盈亏 / 当日盈亏。

    2026-12-09 修正: 旧版显示"标的自 10-21 涨幅"和"标的单日涨跌",
    那是行情涨跌, 不是账户盈亏 —— 同一个票三方数字完全一样, 且完全
    不反映 Alpaca 的真实买入成本。现在两个盈亏字段都来自 /positions:
      总盈亏   = unrealized_plpc        (现价相对平均成本价)
      当日盈亏 = unrealized_intraday_plpc(当日相对昨收的持仓盈亏)
    比例用实际持仓市值/账户权益, 而不是尚未成交的目标权重。
    """
    # 2026-12-11: 表头明确"账户成本口径", 避免被当成标的自身涨跌。
    out = [f"{label} 持仓（代码 比例 总盈亏 当日盈亏·账户成本口径）"]
    if not details:
        out.append("(无实际持仓)")
        return out
    for d in sorted(details, key=lambda x: -x["market_value"]):
        pct = (d["market_value"] / equity * 100) if equity > 0 else 0.0
        total = f"{d['total_plpc']*100:+.1f}%" if d["total_plpc"] is not None else "--"
        day = f"{d['day_plpc']*100:+.1f}%" if d["day_plpc"] is not None else "--"
        out.append(f"{d['symbol']}  {pct:.0f}%  {total}  {day}")
    cash = 100.0 - sum((d["market_value"] / equity * 100) for d in details) if equity > 0 else 0.0
    if cash > 0.5:
        out.append(f"CASH  {cash:.0f}%  --  --")
    return out


def _strategy_hold_lines(title: str, weights: dict, a: dict) -> list:
    """策略理论持仓表: 代码 / 权重 / 累计贡献 / 当日贡献（单位 pt）。

    策略没有真实成交成本, 它的盈亏 = 该票对策略净值的点数贡献。数据来自
    race3 账本逐轮按当时权重累计的 Σ w_t × Δp_t（见 race3.contrib_of）,
    与净值推进同源、Σ 收敛到该策略自记账起的收益。绝不用"当前权重回推
    历史"——那是被否定的后视偏差(当前防御组合回推 10-21 只有 +0.87%,
    真实 -15.41%, 差 16pt)。账本还没累计到该票时显示 "--"。
    """
    import race3                              # 局部导入, 与 _race_rows 一致
    # 标注起点: contrib 字段 12-09 才启用, 历史权重不可回溯(后视偏差),
    # 所以累计贡献只能从记账起算, 不能当全程收益看。
    out = [f"{title}（代码 权重 累计贡献 当日贡献 pt·12-09起）"]
    cum, day = race3.contrib_of(a)
    for sym, w in sorted(weights.items(), key=lambda kv: -float(kv[1])):
        sym = str(sym).upper()
        c = f"{cum[sym]*100:+.2f}pt" if sym in cum else "--"
        d = f"{day[sym]*100:+.2f}pt" if sym in day else "--"
        out.append(f"{sym}  {float(w):.0f}%  {c}  {d}")
    cash = 100.0 - sum(float(v) for v in weights.values())
    if cash > 0.5:
        out.append(f"CASH  {cash:.0f}%  --  --")
    return out


def _race_rows(equity: float):
    """对战行: 起点固定, 不再重新起跑。
    账本见 race3.py: 基准(冻结) / Alpaca(纸面) / a、b 两个组合理论。
    """
    try:
        import race3
        r3 = race3.load()
        race3.set_alpaca(r3, equity)
        race3.save(r3)
        # 必须返回账本 dict, 不能返回 race3 模块: report_lines 要按
        # r3["athletes"]["sa"/"sb"/"sc"] 取逐票贡献。2026-12-11 前这里
        # 返回的是模块, isinstance(r3, dict)=False, getattr(模块,"athletes")
        # 又是空 {} —— 于是三张策略持仓表的贡献列永远显示 "--", 用户反馈
        # "策略还没有收益率"就是这条路径。测试里 FakeR3 是 dict 才一直没暴露。
        return r3, race3.rows(r3)
    except Exception as e:
        print(f"[RACE3] 账本异常 {type(e).__name__}: {e}")
        return None, []


def refresh_strategy(alias: str = "b", max_age_min: float = 30.0) -> bool:
    """日报前补一次组合快照。

    非轮询源(a/c, 2026-12-18 起 b 是轮询主源但刚取过会跳过)由这里在真正
    发日报前补取一次(只观察、不推送); 快照足够新就跳过, 失败只打日志。
    """
    try:
        mt = logutil.state_mtime("strategy", alias)
        age = (time.time() - mt) / 60 if mt > 0 else 1e9
    except Exception:
        age = 1e9
    if age < max_age_min:
        print(f"[REFRESH] {alias} 快照 {age:.0f} 分钟前, 不重复取")
        return True
    here = os.path.dirname(os.path.abspath(__file__))
    try:
        r = subprocess.run(
            [sys.executable, os.path.join(here, "strategy_action.py"),
             "--sid", alias, "--observe", "--no-push"],
            cwd=here, timeout=240, env=dict(os.environ))
        print(f"[REFRESH] {alias} 退出码 {r.returncode}")
        return r.returncode == 0
    except Exception as e:
        print(f"[REFRESH] {alias} 失败 {type(e).__name__}: {e} (沿用旧快照)")
        return False


def health_line() -> list:
    """日报末行: 数据源健康(最近成功时间 / 连续失败轮数)。

    由 strategy_action.py 写 data/strategy_health.json。缺文件或读失败就
    返回空 —— 健康信息永远不能拖垮日报本身。
    """
    try:
        with open(os.path.join(DATA_DIR, "strategy_health.json"),
                  encoding="utf-8") as f:
            h = json.load(f) or {}
    except Exception:
        return []
    now = time.time()
    parts = []
    for alias in logutil.ALIASES:
        d = h.get(alias) or {}
        if not d:
            continue
        label = logutil.sids()[alias]
        fail = int(d.get("fail") or 0)
        if fail > 0:
            parts.append(f"{label} 失败{fail}轮")
            continue
        try:
            mins = int((now - float(d.get("last_ok") or 0)) / 60)
        except Exception:
            mins = -1
        if mins < 0:
            parts.append(f"{label} 无记录")
        elif mins < 60:
            parts.append(f"{label} 正常({max(mins, 0)}分钟前)")
        else:
            parts.append(f"{label} 正常({mins // 60}小时前)")
    return ["数据源 " + " / ".join(parts)] if parts else []


def report_lines(st: dict, latest: dict, equity: float,
                 snapshots: list | None = None) -> list:
    """对战日报正文(2026-12-09 盈亏口径修正):

    ① 每个选手一行总收益 —— 起点固定 2026-10-21, 不重置;
    ② "领先"只在同起点选手之间比(拿 1 天比 48 天是纯误导);
    ③ 持仓表(纸面账户 + 各组合), 每票四列, 盈亏按各方真实口径:
       - Alpaca: 真实账户成本基准 (unrealized_plpc / intraday_plpc);
       - 策略方: 该票对策略净值的点数贡献 (权重 × 标的涨跌), 单位 pt。
    2026-12-09 用户指出旧版显示的是"标的自身涨跌"(三方同票同值), 不是
    各方真实盈亏, 已按上面口径改。其他内容(总资产/滑点/挂单/进度)不写。
    """
    import race3
    out = []
    r3, rs = _race_rows(equity)
    if not rs:
        return ["(对战账本不可用, 本轮不比)"]
    # 2026-12-11 用户要求: 每人给出"跟单账户自身的总收益率 + 当日收益率",
    # 都不是标的涨跌。总收益 = nav/base-1(账户/净值口径); 当日 = 最近两条
    # history 快照之比-1(账户净值当日变化, 含已了结成本)。没有昨日快照时
    # 当日显示 "--", 绝不拿标的日涨幅冒充。
    h = (r3 or {}).get("history") or []
    for x in rs:
        day = None
        if len(h) >= 2:
            try:
                p = float((h[-2] or {}).get(x["key"]) or 0)
                c = float((h[-1] or {}).get(x["key"]) or 0)
                if p > 0 and c > 0:
                    day = c / p - 1
            except Exception:
                day = None
        ds = f"当日 {day*100:+.2f}%" if day is not None else "当日 --"
        out.append(f"{x['name']}{x['tag']} 共 {x['ret']*100:+.2f}%  {ds}")
    try:
        ld = race3.lead(rs)          # 模块级函数, 不依赖 r3 是 dict 还是模块
        if ld:
            out.append(f"{ld[0]} 领先 {ld[1]} {ld[2]*100:.2f} pt")
    except Exception:
        pass

    # 持仓表(2026-12-23 多账户): 每个跟单账户一份 true-equity 明细,
    # 由调用方按 实盘优先 的顺序传入; 单账户旧调用(测试)保持原行为。
    if snapshots is None:
        snapshots = [{"label": "Alpaca", "equity": equity,
                      "details": positions_detail()}]
    all_details = [d for snap in snapshots for d in (snap.get("details") or [])]
    pxs = {d["symbol"]: d["current_price"] for d in all_details
           if d.get("current_price", 0) > 0}
    # 现价补源: 组合票不一定在 Alpaca 持仓里, 用 latest trade
    w = {alias: _strategy_weights(alias) for alias in logutil.ALIASES}
    try:
        import race3 as _r3
        pool = set()
        for alias in logutil.ALIASES:
            pool |= set(w[alias])
        for s, p in (_r3.px_of(list(pool)) or {}).items():
            pxs.setdefault(s, p)
    except Exception:
        pass
    # 策略贡献取账本逐轮累计值(与净值同源), 不是日线重算。
    # r3 现在由 _race_rows 返回账本 dict; 保留模块兜底只为兼容旧测试 mock,
    # 关键: 模块没有 athletes 属性, getattr 默认值 {} 会让贡献全变 "--"。
    if isinstance(r3, dict):
        athletes = r3.get("athletes") or {}
    elif r3 is not None:
        athletes = getattr(r3, "_blank", lambda: {})().get("athletes", {})
    else:
        athletes = {}

    for snap in snapshots:
        out += _alpaca_hold_lines(snap.get("details") or [],
                                  float(snap.get("equity") or 0),
                                  snap.get("label") or "Alpaca")
    # 各组合持仓: 每张表都是"当前组合 + 该票对净值的点数贡献"。c 号组合只在
    # 日报取一次、不轮询、不参与收益比分(没有可回溯的历史净值)。
    for alias in logutil.ALIASES:
        out += _strategy_hold_lines(f"{logutil.sids()[alias]} 持仓", w[alias],
                                    athletes.get("s" + alias) or {})
    out += health_line()          # 末行显示取数是否还活着
    return out


def race_lines(st: dict, latest: dict, equity: float) -> list:
    """对战对比(日志/手动版): 同 report_lines 的口径, 额外带起点与金额。"""
    import race3
    r3, rs = _race_rows(equity)
    if not rs:
        return ["(对战账本不可用)"]
    out = []
    for x in rs:
        out.append(f"{x['name']}{x['tag']} {x['base']:,.0f} → {x['nav']:,.0f} "
                   f"{x['ret']*100:+.2f}%")
    try:
        ld = race3.lead(rs)          # 模块级, 不依赖 r3 类型
        if ld:
            out.append(f"{ld[0]} 领先 {ld[1]} {ld[2]*100:.2f} pt")
    except Exception:
        pass
    out.append(f"起点 {race3.T0}")
    return out


def pending_lines(st: dict) -> list:
    """日报附注: 还没跟完的挂单。跟单没做完要能一眼看到"""
    p = st.get("pending") or {}
    if not p:
        return []
    out = ["未完成挂单:"]
    for sym, o in sorted(p.items()):
        out.append(f"  {sym} {o.get('side')} {o.get('qty')}@{o.get('px')}")
    return out


def gap_lines(st: dict, held: dict) -> list:
    """日报附注: 目标股数还没买齐的(跟单进度)。
    2026-10-16 的教训: NEM 目标 241 股实际 0 股, 收盘日报里完全看不出来,
    用户只能自己发现"没跟上"。短提 >=2 股且 >=2% 才显示, 避免噪音。"""
    out = []
    for sym, want in sorted((st.get("desired_qty") or {}).items()):
        have = int(held.get(sym, 0))
        short = want - have
        if short >= 2 and short >= want * 0.02:
            out.append(f"  {sym} {have}/{want} 股未完成")
    for sym, have in sorted(held.items()):
        if sym not in (st.get("targets") or {}):
            out.append(f"  {sym} 持仓 {have} 股待清(不在基准目标中)")
    return (["跟单进度:"] + out) if out else []


def exec_lines(st: dict) -> list:
    ex = st["exec"]
    if not ex["fills"]:
        return ["执行: 暂无成交"]
    def avg(n, s):
        return (s / n * 100) if n else 0.0
    return [f"执行(本次对战): {ex['fills']} 笔成交",
            f"买入滑点 {avg(ex['buy_notional'], ex['buy_slip']):+.3f}% "
            f"(正=比信号到达价便宜)  卖出滑点 "
            f"{avg(ex['sell_notional'], ex['sell_slip']):+.3f}% (正=卖得更贵)"]


def alpaca_pos_lines(held: dict) -> list:
    if not held:
        return ["Alpaca 持仓: (空)"]
    return ["Alpaca 持仓:"] + [f"{s} {q}" for s, q in sorted(held.items())]


# ---------------- 主流程 ----------------
def _run_account(acct, primary, now_ny, now_bj, latest, open_now):
    use_account(acct)
    aid = acct["id"]
    st = load_state()
    acct_j = account() or {}
    equity = float(acct_j.get("portfolio_value") or 0)
    held = positions_map()
    print(f"[ACCT] id={aid} mode={MODE} equity={equity:,.2f} "
          f"cash={float(acct_j.get('cash') or 0):,.2f} "
          f"bp={float(acct_j.get('buying_power') or 0):,.2f} "
          f"mult={acct_j.get('multiplier')} positions={len(held)}")
    if IS_LIVE:
        print(f"[ACCT] id={aid} pdt={acct_j.get('pattern_day_trader')} "
              f"daytrade_count={acct_j.get('daytrade_count')} "
              f"shorting_enabled={acct_j.get('shorting_enabled')}")
    blocked = _acct_blocked(acct_j)
    if blocked:
        print(f"[ACCT-BLOCKED] id={aid} {blocked}=true, 本轮不下单")

    mode_switched = False
    prev_mode = st.get("acct_mode")
    if prev_mode != MODE:
        if prev_mode is None and MODE == "paper":
            st["acct_mode"] = MODE
        else:
            print(f"[MODE] id={aid} 执行账户 {prev_mode or '未知'} -> {MODE}: "
                  f"清空该账户交易状态, 账本按当前权益重新起算")
            _reset_trading_state(st)
            st["acct_mode"] = MODE
            mode_switched = True

    sig_text = None
    src_changed = (bool(latest.get("src")) and st.get("src") != latest.get("src"))
    if (latest.get("ts") != st.get("target_src_ts")
            and latest.get("weights")
            and (latest.get("rebalance") or src_changed)):
        weights = {k: float(v) for k, v in latest["weights"].items()}
        old_targets = st.get("targets") or {}
        old_seen = st.get("new_seen") or {}
        st["src"] = latest.get("src")
        st["targets"] = weights
        st["target_ts"] = f"{now_ny.isoformat()}"
        st["target_src_ts"] = latest.get("ts")
        st["desired_qty"] = {}
        st["arrival"] = {}
        st["arrival_ts"] = {}
        st["wait_since"] = {}
        st["new_seen"] = {}
        for sym, p in list(st["pending"].items()):
            res = cancel_by_id(p.get("id", ""))
            print(f"[RETARGET] id={aid} 撤旧挂单 {sym} {p.get('side')} "
                  f"{p.get('qty')} -> {res}")
            st["pending"].pop(sym, None)
        for sym, w in sorted(weights.items()):
            q = quote_of(sym)
            px = q.get("mid") if q.get("ok") else 0
            st["arrival"][sym] = px
            if sym in old_targets and sym in old_seen:
                st["new_seen"][sym] = old_seen[sym]
            else:
                st["new_seen"][sym] = now_ny.timestamp()
            notional = equity * w / 100
            if px > 0 and notional >= MIN_ORDER_NOTIONAL:
                st["desired_qty"][sym] = _qty_of(notional, px)
            else:
                st["desired_qty"][sym] = 0
                if px > 0:
                    print(f"[DUST] id={aid} {sym} {notional:.0f} < "
                          f"{MIN_ORDER_NOTIONAL:.0f}, 不建仓")
        sig_text = ("\n".join([f"{s} {w}%" for s, w in sorted(weights.items())]
                              or ["(空仓)"])
                    + f"\nid={aid} equity={equity:,.0f}")
        print(f"[TARGET] id={aid} {st['desired_qty']}")

    # 2) 执行
    if st["targets"] and open_now and not MANUAL and not blocked:
        execute(st, now_ny, equity)
    # 3) 对战账本: 刷新该账户净值(主账户占 "alpaca", 副账户 "alpaca_<id>")
    try:
        import race3
        r3 = race3.load()
        if mode_switched:
            key = race3.alpaca_key(aid, primary)
            race3.save(r3)
            r3 = race3.reset_alpaca(
                equity, ("实盘镜像 b" if IS_LIVE else "纸面镜像 b"), key=key)
            r3 = race3.load()
        t0 = f"{now_ny:%Y-%m-%d %H:%M} NY"
        key = race3.ensure_alpaca_account(
            r3, aid, IS_LIVE, equity, t0, primary, acct.get("label") or "")
        race3.set_alpaca(r3, equity, key)
        race3.save(r3)
        print(f"[RACE3] id={aid} key={key} " + " ".join(
            f"{k}={race3.ret_of(v)*100:+.2f}%"
            for k, v in r3["athletes"].items() if race3.ret_of(v) is not None))
    except Exception as e:
        print(f"[RACE3] id={aid} 账本异常 {type(e).__name__}: {e}")

    if sig_text:
        print(f"[MIRROR] id={aid}\n" + sig_text)

    # 4) 成交统计
    collect_fills(st, now_ny)
    return {"acct": acct, "state": st, "equity": equity, "held": held,
            "blocked": blocked, "sig_text": sig_text}


def main():
    now_ny = datetime.now(NY_TZ)
    now_bj = now_ny.astimezone(BJ_TZ)
    print(f"[TIME] NY: {now_ny:%Y-%m-%d %H:%M}  BJ: {now_bj:%H:%M}  manual={MANUAL}")

    accts = load_accounts()
    if not accts:
        print("[SKIP] no account configured (EXEC_KEY / EXEC_ACCOUNTS)")
        return

    open_now = market_open(now_ny)
    latest = read_latest()
    primary_id = accts[0]["id"]
    results = []
    for acct in accts:
        try:
            r = _run_account(acct, acct["id"] == primary_id, now_ny,
                             now_bj, latest, open_now)
            results.append(r)
        except Exception as e:
            print(f"[ACCT-ERR] {acct['id']} failed: {type(e).__name__}: {e}")
    if not results:
        print("[ABORT] no account usable this round")
        return
    primary = results[0]
    today = f"{now_ny:%F}"

    if MANUAL:
        parts = []
        for r in results:
            use_account(r["acct"])
            parts.append(f"[{acct_label(r['acct'], r['acct']['id'] == primary_id)}]")
            parts += (alpaca_pos_lines(r["held"]) + gap_lines(r["state"], r["held"])
                      + pending_lines(r["state"]) + exec_lines(r["state"]))
        use_account(primary["acct"])
        parts += race_lines(primary["state"], latest, primary["equity"])
        push("Alpaca 状态", "\n".join(parts))
        for r in results:
            use_account(r["acct"])
            save_state(r["state"])
        print("[DONE]")
        return

    if (now_ny.hour >= 20 and now_bj.hour >= 9
            and any(r["state"].get("last_report") != today for r in results)):
        _report_branch(results, primary, primary_id, now_ny, now_bj,
                       latest, today)

    for r in results:
        use_account(r["acct"])
        save_state(r["state"])
    print("[DONE]")


def _report_branch(results, primary, primary_id, now_ny, now_bj, latest, today):
    for r in results:
        use_account(r["acct"])
        _reconcile_pending(r["state"])
    if remote_last_report() == today:
        print("[REPORT] already sent today (remote flag), skip")
        for r in results:
            r["state"]["last_report"] = today
        return
    refresh_strategy("b")
    refresh_strategy("a")
    refresh_strategy("c")
    write_report_flag(today)
    try:
        import race3
        r3 = race3.load()
        for r in results:
            use_account(r["acct"])
            try:
                eq2 = float((account() or {}).get("portfolio_value") or 0)
                if eq2 > 0:
                    r["equity"] = eq2
            except Exception as e:
                print(f"[REPORT] {r['acct']['id']} equity refresh "
                      f"failed: {type(e).__name__}")
            r["details"] = positions_detail()
            key = race3.ensure_alpaca_account(
                r3, r["acct"]["id"], r["acct"]["live"], r["equity"],
                f"{now_ny:%Y-%m-%d %H:%M} NY",
                r["acct"]["id"] == primary_id, r["acct"].get("label") or "")
            race3.set_alpaca(r3, r["equity"], key)
        race3.mark(r3, day=today)
        race3.save(r3)
    except Exception as e:
        print(f"[RACE3] mark failed: {type(e).__name__}: {e}")
        for r in results:
            r.setdefault("details", [])
    for r in results:
        r["state"]["last_report"] = today
    snaps = [{"label": acct_label(r["acct"], r["acct"]["id"] == primary_id),
              "equity": r["equity"], "details": r.get("details") or []}
             for r in results]
    use_account(primary["acct"])
    push(f"对战日报 美东{now_ny:%m-%d} / 北京{now_bj:%m-%d}",
         "\n".join(report_lines(primary["state"], latest, primary["equity"],
                                snapshots=snaps)))
    try:
        import race3
        r3 = race3.load()
        race3.reset_day_contrib(r3)
        race3.save(r3)
    except Exception as e:
        print(f"[RACE3] reset_day_contrib failed: {type(e).__name__}: {e}")


if __name__ == "__main__":
    main()

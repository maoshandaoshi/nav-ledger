# -*- coding: utf-8 -*-
"""对战净值账本（起点固定，不重新起跑）。

口径（重要，日报直接引用）：
  anchor    已了结的真实净值，冻结在当前值（策略理论的代理路径来源）
  alpaca    纸面账户真实净值，逐轮更新
  sa/sb     策略理论：起点沿用基准路径，之后按各自组合权重 × 行情推算
  sc        无历史净值来源，从接入日起算，只进持仓表、不进比分

净值推算：nav *= 1 + Σ w_i * (px_i_now / px_i_prev - 1)
  - 权重取组合快照的 percent（现金行跳过）
  - 新进标的按当前价建仓，当轮贡献 0
  - 价格取 IEX 最新成交（陈旧则该票当轮贡献 0）

只用只读数据，不下单。状态文件 data/race3.json。
"""
import json
import os
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import logutil

NY = ZoneInfo("America/New_York")
HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR") or os.path.join(HERE, "data")
STATE = os.path.join(DATA_DIR, "race3.json")

CASH_SYMS = {"CASH", "USD", "USDT", "HKD", "CNH", "人民币", "美元"}

T0 = "2026-10-21 16:00 NY"          # 起点，永不改
BASE_ANCHOR = 148776.86
BASE_ALPACA = 90545.05
NAV_B_START = 100000.0               # 旧账本里 b 的起算值(已被 backfill 取代)
# 基准了结时点的同步账户总值。策略 a/b 在这之前都用它做代理路径: 两个组合
# 持仓高度同质(权重差<3pt), 同期基准是全额镜像, 可以共用同一条路径; 了结
# 之后才按各自权重分化。比"从 0 起跑"或用今日权重回推历史诚实得多。
ANCHOR_FROZEN = 125854.45
# b 的起算日统一到 T0(一次性 backfill 标记, 幂等)。
ADJ1021_NOTE = ("一次性: b 起算日从首次可测算日改到 2026-10-21, "
                "起点 100,000 → 148,776.86, T0→了结日沿基准镜像路径代理, "
                "了结后按本组合权重推进")

# 一次性校正（用户要求"抹平纸面账户晚了结的收益"）：
# 基准了结时，Alpaca 还满仓持有旧目标(之后没有新信号，也没赶上可成交
# 窗口)，从那一刻到当日收盘，组合自己漂了 75,765.82 -> 75,909.70
# (+0.19%，折算收益率 +0.16pt)。这段是"晚了结"白捡的敞口，与镜像能力
# 无关，却会永久挂在 Alpaca 的比分上。
# 把起点等比放大同样的倍数(90,545.05 -> 90,716.99)，校正后 Alpaca 在
# 了结时刻的收益率回到当时的真值 -16.32%，此后照常按真实净值推进。
# 只做一次（靠 adj 字段标记），幂等；不要重复乘。
ALPACA_ADJ = 1.001899
ALPACA_ADJ_NOTE = ("一次性校正: 剔除了结当日晚了 5 小时 4 分钟造成的漂移 "
                   "0.16pt (起点 90,545.05 -> 90,716.99)")


def _adj_alpaca(a: dict):
    """把"晚了结"那段漂移从比分里永久剔除（一次性、幂等）。"""
    if not a or a.get("adj"):
        return
    orig = float(a.get("base") or BASE_ALPACA)
    a["base_orig"] = orig
    a["base"] = round(orig * ALPACA_ADJ, 2)
    a["adj"] = ALPACA_ADJ_NOTE


def _adj_sb(a: dict):
    """把 b 的起算日一次性挪到 T0（幂等）。

    老账本: base=100000 / nav=100000 / t0=首次可测算日 / src=computed。
    改成: base=148776.86 / nav=了结值 / t0=T0 / src=proxy, 沿基准镜像
    路径代理 T0→了结日。last_px/last_w 保留(了结日的快照), 之后照常按
    本组合权重推进 —— 这样它和 sa 从了结日起按各自权重分化。
    只做一次(adj1021 标记), _blank() 与 load() 两条入口都覆盖。
    """
    if not a or a.get("adj1021"):
        return
    old_base = float(a.get("base") or NAV_B_START)
    a["base_orig"] = old_base
    a["base"] = BASE_ANCHOR
    a["nav"] = ANCHOR_FROZEN
    a["t0"] = T0
    a["src"] = "proxy"
    a["proxy_from"] = "了结日"
    a["note"] = "理论·沿基准路径代理到了结日"
    a["adj1021"] = ADJ1021_NOTE


def _blank() -> dict:
    s = logutil.sids()
    st = {
        "t0": T0,
        "athletes": {
            "anchor": {"name": "基准", "note": "已了结", "base": BASE_ANCHOR,
                       "nav": ANCHOR_FROZEN, "frozen": True, "src": "real",
                       "t0": T0},
            "alpaca": {"name": "Alpaca", "note": "纸面镜像 b",
                       "base": BASE_ALPACA, "nav": BASE_ALPACA,
                       "frozen": False, "src": "real", "t0": T0},
            "sa": {"name": f"{s['a']} 组合", "note": "理论",
                   "base": BASE_ANCHOR, "nav": ANCHOR_FROZEN,
                   "frozen": False, "src": "proxy", "t0": T0,
                   "proxy_from": "了结日",
                   "last_px": {}, "last_w": {}},
            "sb": {"name": f"{s['b']} 组合", "note": "理论·沿基准路径代理到了结日",
                   "base": BASE_ANCHOR, "nav": ANCHOR_FROZEN,
                   "frozen": False, "src": "proxy", "t0": T0,
                   "proxy_from": "了结日",
                   "last_px": {}, "last_w": {}},
            # c 号组合只在日报取一次持仓。它没有可回溯的历史净值(净值曲线
            # 接口不认日期参数), 账本只能从接入日起算; 只用于日报持仓表的
            # 逐票贡献, **不进 ORDER** —— 不与同起点的三方比分, 避免误导。
            "sc": {"name": f"{s['c']} 组合", "note": "理论·接入日起算",
                   "base": 100000.0, "nav": 100000.0,
                   "frozen": False, "src": "computed",
                   "t0": "接入日",
                   "last_px": {}, "last_w": {}},
        },
        "history": [],
    }
    _adj_alpaca(st["athletes"]["alpaca"])
    _adj_sb(st["athletes"]["sb"])
    return st


def _migrate(st: dict):
    """旧账本键名 -> 中性键名（就地，幂等）。

    旧键名里带着真实编号（"s<id>"）和基准的旧名，直接按映射改掉:
      - "s<真实编号>" -> "s<别名>"，映射从运行时配置反查，源码不留编号；
      - 基准的旧键名按"已冻结的基准"特征识别，不写死品牌词。
    """
    real_to_alias = {v: a for a, v in logutil.sids().items()}
    ath = st.get("athletes") or {}
    old_anchor = None

    def _rename_bynum(container):
        for k in list(container):
            if isinstance(k, str) and k.startswith("s") and k[1:] in real_to_alias:
                container.setdefault("s" + real_to_alias[k[1:]], container.pop(k))

    _rename_bynum(ath)
    # 基准选手: 结构特征 = 已冻结 + 真实净值来源(不看展示名, 旧课件里名字可能是品牌词)
    frozen = [k for k, v in ath.items()
              if isinstance(v, dict) and v.get("frozen") and v.get("src") == "real"]
    if frozen:
        old_anchor = frozen[0]
        if "anchor" not in ath:
            ath["anchor"] = ath.pop(old_anchor)
        else:
            for k in frozen:                      # 重复的基准条目直接丢弃
                if k != "anchor":
                    ath.pop(k, None)
    for row in (st.get("history") or []):
        if isinstance(row, dict):
            _rename_bynum(row)
            if old_anchor and old_anchor in row and "anchor" not in row:
                row["anchor"] = row.pop(old_anchor)


def load() -> dict:
    if os.path.exists(STATE):
        try:
            with open(STATE, encoding="utf-8") as f:
                st = json.load(f)
            if not isinstance(st.get("athletes"), dict):
                st["athletes"] = {}
            _migrate(st)
            blank = _blank()["athletes"]
            for k, v in blank.items():
                cur = st["athletes"].setdefault(k, v)
                # 多账户条目自带的展示名(如 "Alpaca 实盘"/自定义 label)保留
                if k.startswith("alpaca") and cur.get("acct"):
                    continue
                cur["name"] = v["name"]      # 展示名统一，旧账本里的旧名不再沿用
            st.setdefault("history", [])
            st.setdefault("t0", T0)
            # 老账本在这里补做两次一次性校正（都靠标记字段幂等）
            _adj_alpaca(st["athletes"].get("alpaca") or {})
            _adj_sb(st["athletes"].get("sb") or {})
            return st
        except Exception:
            pass
    return _blank()


def save(st: dict):
    os.makedirs(DATA_DIR, exist_ok=True)
    tmp = STATE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)
    os.replace(tmp, STATE)


# ---------------- 行情（只读） ----------------
def _alpaca_hdr():
    kid = os.environ.get("EXEC_KEY") or os.environ.get("APCA_API_KEY_ID") or ""
    sec = os.environ.get("EXEC_SECRET") or os.environ.get("APCA_API_SECRET_KEY") or ""
    return {"APCA-API-KEY-ID": kid.strip(), "APCA-API-SECRET-KEY": sec.strip()}


def px_of(syms: list) -> dict:
    """批量取最新成交价（data.alpaca IEX）。失败返回 {}，不抛。

    只取 latest trade 有个坑: IEX 在盘后/冷门票上常常没有成交, 该票直接缺失,
    于是 b/c 这类"每天只取一次快照"的组合永远算不出贡献(日报里一排 "--")。
    这里对缺价的票补一次 snapshot 的日线收盘价: 拿不到实时成交, 至少有个
    当日收盘价, 比缺价强。两级都失败才放弃。
    """
    import requests
    out = {}
    syms = [s for s in syms if s and s.upper() not in CASH_SYMS]
    if not syms:
        return out
    syms = [s.upper() for s in syms][:100]
    try:
        r = requests.get("https://data.alpaca.markets/v2/stocks/trades/latest",
                         params={"symbols": ",".join(syms), "feed": "iex"},
                         headers=_alpaca_hdr(), timeout=10)
        tr = (r.json() or {}).get("trades") or {}
        for s, t in tr.items():
            if t and t.get("p"):
                out[s.upper()] = float(t["p"])
    except Exception:
        pass
    miss = [s for s in syms if s not in out]
    if miss:
        try:
            r = requests.get("https://data.alpaca.markets/v2/stocks/snapshots",
                             params={"symbols": ",".join(miss), "feed": "iex"},
                             headers=_alpaca_hdr(), timeout=10)
            snaps = r.json() or {}
            for s, sn in snaps.items():
                if not isinstance(sn, dict):
                    continue
                # 不再退回 prevDailyBar：那是**昨天**的收盘价，当成今天用会
                # 让当天涨跌记 0、隔天一次性补上（每日收益错位）。缺价就跳过，
                # 由 update_strategy 保留上次基准价、下次取到再补。
                px = ((sn.get("dailyBar") or {}).get("c")
                      or (sn.get("latestTrade") or {}).get("p"))
                if px:
                    out[str(s).upper()] = float(px)
        except Exception:
            pass
    return out


# ---------------- 更新 ----------------
def clean_weights(weights: dict) -> dict:
    """percent 单位（33.63 表示 33.63%）；剔除现金/空值，归一到 0-1"""
    w = {}
    for s, p in (weights or {}).items():
        if not s or str(s).upper() in CASH_SYMS:
            continue
        try:
            v = float(p)
        except Exception:
            continue
        if v > 0:
            w[str(s).upper()] = v / 100.0
    return w


def update_strategy(st: dict, key: str, weights: dict, prices: dict,
                    now=None, force_base_now: bool = False) -> float:
    """按权重变化 + 价格变化推进某个理论选手的净值，返回新净值。"""
    a = st["athletes"][key]
    w = clean_weights(weights)
    px = {k.upper(): float(v) for k, v in (prices or {}).items() if v}
    last_px = a.get("last_px") or {}
    last_w = a.get("last_w") or {}

    if force_base_now and not a.get("t0"):
        now_bj = (now or datetime.now(NY)).astimezone(ZoneInfo("Asia/Shanghai"))
        a["t0"] = now_bj.strftime("%Y-%m-%d %H:%M 北京")
        a["base"] = a.get("nav") or NAV_B_START
        a["src"] = "computed"

    # 2026-12-09: 逐票贡献累计。日报要显示"该票对策略的真实盈亏贡献",
    # 只能用账本逐轮按当时权重累计(Σ w_t × Δp_t), 不能用当前权重回推历史
    # (那正是被否决的后视偏差: 当前防御组合回推 10-21 只有 +0.87% vs 真实 -15.41%)。
    # 逐轮累计与净值推进用的是同一份 w/p, 所以 Σ contrib 会收敛到 nav 收益。
    # 当日贡献不再按"纽约日历日 0 点"翻页（与 20:00 的日终快照窗口错位：
    # 20:00-24:00 的涨跌会落进前一天桶，导致持仓表合计 ≠ 标题"当日收益"）。
    # 改为与日终快照同节拍：每次日报发完由 reset_day_contrib 清零，之后累计
    # 到下一条快照。这里只做零值建账/累加。
    day = (now or datetime.now(NY)).strftime("%Y-%m-%d")
    contrib = a.setdefault("contrib", {})           # {sym: 累计贡献(小数)}
    dc = a.setdefault("day_contrib", {"d": day, "v": {}})
    if not dc.get("d"):
        dc["d"] = day
    # 先把当前持仓的票种零值建账: 否则 b/c 这种"每天只取一次快照"的组合,
    # 第一次调用时 last_px 为空、跳过累计, 连键都不存在, 日报持仓表只能显示
    # "--"(2026-12-10 用户反馈"除了 Alpaca 其他没有收益率"就是这个)。
    # 建零值后显示 +0.00pt, 后续每轮正常累加。
    for s in w:
        contrib.setdefault(s, 0.0)
        dc["v"].setdefault(s, 0.0)
    if last_w and last_px:
        # 区间收益归**期间实际持有的权重 last_w**：权重只在快照时刻切换，
        # 这次快照之前持有的是上一份组合。旧实现用新权重 w 乘整段涨跌，
        # a/c 每天只取一次快照，碰到调仓日就会把全天涨跌记到新仓位上（失真）。
        ret = 0.0
        covered = 0.0
        for s, wt in last_w.items():
            p0, p1 = last_px.get(s), px.get(s)
            if p0 and p1 and p0 > 0:
                c = wt * (p1 / p0 - 1)
                ret += c
                covered += wt
                contrib[s] = float(contrib.get(s) or 0) + c
                dc["v"][s] = float(dc["v"].get(s) or 0) + c
        # 只把"能取到前后价格"的部分计入，避免缺价当成 0 波动拉低净值
        a["nav"] = float(a.get("nav") or 0) * (1 + ret)
        a["last_cover"] = round(covered, 4)
    # 本轮没取到价的**仍持有**标的保留上次基准价：否则旧版直接换成 px，
    # 这段涨跌就永久丢了（下轮 p0 为空 → 跳过 → 之后再也不会补）。
    # 新进标的没有旧基准，本期贡献 0，下一轮起才计入（口径不变）。
    nlpx = {}
    for s in w:
        p = px.get(s)
        if p:
            nlpx[s] = p
        elif s in last_w and last_px.get(s):
            nlpx[s] = last_px[s]
    a["last_w"] = w
    a["last_px"] = nlpx
    a["ts"] = (now or datetime.now(NY)).strftime("%Y-%m-%d %H:%M:%S")
    return a["nav"]


def set_alpaca(st: dict, equity: float, key: str = "alpaca"):
    """刷新某 Alpaca 账户选手的净值。key 默认主账户 "alpaca"。"""
    a = st["athletes"].get(key)
    if not isinstance(a, dict):
        a = st["athletes"].setdefault(key, {})
    a["nav"] = float(equity)
    a["ts"] = datetime.now(NY).strftime("%Y-%m-%d %H:%M:%S")


def reset_alpaca(nav: float, note: str = "账户切换: 从当前权益重新起算",
                 key: str = "alpaca"):
    """执行账户切换(纸面 <-> 实盘)时重置 Alpaca 选手。

    两个账户的收益率不能拼成一条曲线: 清空该选手的历史净值/逐票贡献/
    当日贡献, 以切换时的真实权益为起点重新起算; history 里旧的
    alpaca 数值一并删除(否则"当日收益"会拿实盘权益去比纸面昨天的净值)。
    设 adj 标记阻止 _adj_alpaca 再乘一次历史校正系数(幂等)。
    """
    r3 = load()
    ts = datetime.now(NY)
    a = r3["athletes"].setdefault(key, {})
    keep = {k: a.get(k) for k in ("acct", "mode", "name", "label") if a.get(k)}
    a.clear()
    a.update({
        "name": keep.get("name") or "Alpaca", "note": note,
        "base": float(nav), "nav": float(nav), "base_orig": float(nav),
        "frozen": False, "src": "real",
        "t0": ts.strftime("%Y-%m-%d %H:%M"),
        "adj": note,
    })
    a.update(keep)
    for row in (r3.get("history") or []):
        if isinstance(row, dict):
            row.pop(key, None)
    save(r3)
    return r3


def alpaca_key(acct_id: str, primary: bool) -> str:
    """主账户占 "alpaca", 副账户各占 "alpaca_<id>"。"""
    return "alpaca" if primary else ("alpaca_%s" % acct_id)


def ensure_alpaca_account(st: dict, acct_id: str, live: bool, equity: float,
                          t0: str, primary: bool, label: str = "") -> str:
    """保证账本里有该 Alpaca 账户的 athlete 条目, 返回其键。

    多账户约定: 主账户(实盘优先, 没有实盘就是配置首个)占 "alpaca" 键,
    其他账户各占 "alpaca_<id>"。主账户换了归属时, 旧主账户连同 history
    行里的净值列迁到 "alpaca_<旧id>" 保留(曲线不丢), 新主账户从当前
    权益起算 —— 两个账户的真实资金不能拼成一条收益曲线。幂等。
    """
    ath = st.setdefault("athletes", {})
    mode = "live" if live else "paper"
    if not label:
        label = "Alpaca" if primary else ("Alpaca " + acct_id)
        if live:
            label += " 实盘"

    def _fresh():
        return {"name": label, "note": "实盘镜像 b" if live else "纸面镜像 b",
                "acct": acct_id, "mode": mode, "base": float(equity),
                "nav": float(equity), "frozen": False, "src": "real",
                "t0": t0}

    if primary:
        cur = ath.get("alpaca")
        # 旧账本的 alpaca 条目没有 acct 字段, 归属最早的 "main" 账户
        owner = (cur or {}).get("acct") or "main"
        if not isinstance(cur, dict) or owner != acct_id:
            if isinstance(cur, dict):
                old_key = "alpaca_%s" % owner
                if old_key not in ath:
                    ath[old_key] = cur
                    for row in (st.get("history") or []):
                        if isinstance(row, dict) and "alpaca" in row:
                            row[old_key] = row.pop("alpaca")
            ath["alpaca"] = _fresh()
        else:
            cur["acct"] = acct_id
            cur["mode"] = mode
            cur["name"] = label
        return "alpaca"

    key = "alpaca_%s" % acct_id
    a = ath.get(key)
    if not isinstance(a, dict):
        ath[key] = _fresh()
    else:
        a["acct"] = acct_id
        a["mode"] = mode
        a["name"] = label
    return key


def freeze_anchor(st: dict, nav: float):
    a = st["athletes"]["anchor"]
    if nav and nav > 0:
        a["nav"] = float(nav)
    a["frozen"] = True


def mark(st: dict, day: str | None = None):
    """记一条日终快照（同一交易日只留最后一条）。

    2026-12-20 起只允许在**日报发出前**（20:00/21:00 NY，a/b/c 都刚刷新、
    Alpaca 权益刚重取）调用一次。旧版每轮轮询都 mark：
      - 以纽约日历日 0 点切行，周日 21:00 开盘会写出"周日"幽灵行；
      - 同日行被后续轮次不断覆盖（含 20:00 日报之后的 21:00-24:00 盘后），
        下一天的"当日收益"拿到的分母与昨天日报展示的不是同一个值，
        逐日收益之和与累计收益对不上。
    现在一天一行、一次定稿，行内所有选手同一时刻取值。
    """
    day = day or datetime.now(NY).strftime("%Y-%m-%d")
    row = {"d": day, "ts": datetime.now(NY).strftime("%H:%M")}
    for k, a in st["athletes"].items():
        row[k] = round(float(a.get("nav") or 0), 2)
    h = st["history"]
    if h and h[-1].get("d") == day:
        h[-1] = row
    else:
        h.append(row)
    st["history"] = h[-400:]


def reset_day_contrib(st: dict):
    """日报发完后清零"当日贡献"（与日终快照同一节拍）。

    下一个交易日的"当日贡献" = 从上一条快照到新快照之间累计的 Σw·Δp，
    与标题"当日收益"（两条 history 之比）同区间、可加总对齐。
    """
    for a in (st.get("athletes") or {}).values():
        if isinstance(a, dict):
            a["day_contrib"] = {"d": "", "v": {}}


# ---------------- 输出 ----------------
def contrib_of(a: dict) -> tuple:
    """返回 (累计贡献, 当日贡献), 均为 {sym: 小数收益贡献}。

    由 update_strategy 逐轮按当时权重累计(Σ w_t × Δp_t), 与净值推进同源,
    Σ 各票贡献会收敛到 12-09 起该策略的净值变化。没有账本记录时返回空 dict,
    调用方显示 "--" —— 绝不用当前权重回推历史(后视偏差)。
    """
    cum = dict(a.get("contrib") or {}) if a else {}
    dc = (a.get("day_contrib") or {}) if a else {}
    return cum, dict(dc.get("v") or {})


def ret_of(a: dict) -> float | None:
    """总收益率 = 当前净值 / 起点 - 1（账户/净值口径，非标的涨跌）。"""
    try:
        b, n = float(a.get("base") or 0), float(a.get("nav") or 0)
    except Exception:
        return None
    if b <= 0 or n <= 0:
        return None
    return n / b - 1


def day_ret_of(st: dict, key: str) -> float | None:
    """某选手的当日收益率 = 今日净值 / 上一交易日净值 - 1。

    来源必须是账本 history 的相邻两条（mark() 同日覆盖, 所以 history
    每项日期唯一）。这是账户/策略净值口径的当日收益 —— 不是任何标的
    自身涨跌幅。用户 2026-12-11 要求日报给出"跟单的单日和总收益率"。
    取不到相邻两日快照返回 None, 调用方显示 "--"。
    """
    h = st.get("history") or [] if isinstance(st, dict) else []
    if len(h) < 2:
        return None
    try:
        prev, cur = h[-2], h[-1]
        a = float((prev or {}).get(key) or 0)
        b = float((cur or {}).get(key) or 0)
        if a <= 0 or b <= 0:
            return None
        return b / a - 1
    except Exception:
        return None


# 2026-12-08 用户要求"基准实盘不需要看了": 展示从四方缩到三方。
# 账本里仍保留 anchor(理论选手的代理路径来源 + 审计), 只是不展示。
ORDER = ("alpaca", "sa", "sb")


def _order_keys(st: dict) -> list:
    """展示顺序: 主账户 alpaca → 其他 Alpaca 账户(alpaca_<id>) → sa → sb。

    多账户(2026-12-23): 每个跟单账户各占一个 alpaca* 选手, 主账户(实盘
    优先)是 "alpaca", 其余是 "alpaca_<id>"。
    """
    ks = ["alpaca"]
    for k in (st.get("athletes") or {}):
        if isinstance(k, str) and k.startswith("alpaca_") and k not in ks:
            ks.append(k)
    for k in ("sa", "sb"):
        if k not in ks:
            ks.append(k)
    return ks


def rows(st: dict) -> list:
    """每位选手一行。same=True 表示与主赛同一个起点(2026-10-21)，
    只有同起点的选手之间才比"领先"，否则就是拿 1 天比 48 天，纯误导。"""
    out = []
    for k in _order_keys(st):
        a = st["athletes"].get(k) or {}
        r = ret_of(a)
        if r is None:
            continue
        t0 = str(a.get("t0") or "")
        same = ("2026-10-21" in t0) or not t0
        tag = ""
        if a.get("frozen"):
            tag = "（已了结冻结）"
        elif not same:
            tag = f"（起算 {t0[:10]}）"
        out.append({"key": k, "name": a.get("name"), "ret": r,
                    "base": float(a.get("base") or 0),
                    "nav": float(a.get("nav") or 0),
                    "same": same, "t0": t0, "tag": tag,
                    "frozen": bool(a.get("frozen"))})
    out.sort(key=lambda x: (not x["same"], -x["ret"]))
    return out


def lead(rs: list):
    """同起点选手里的第一名 / 第二名 / 差距。并列时把并列者名字合起来。"""
    grp = [x for x in rs if x["same"]]
    if len(grp) < 2:
        return None
    grp.sort(key=lambda x: -x["ret"])
    top = grp[0]
    tied = [x["name"] for x in grp if abs(x["ret"] - top["ret"]) < 1e-9]
    second = next((x for x in grp if x["name"] not in tied), None)
    if second is None:
        return None
    return "/".join(tied), second["name"], top["ret"] - second["ret"]


def lines(st: dict, with_amount: bool = False) -> list:
    out = []
    for x in rows(st):
        label = f"{x['name']}{x['tag']}"
        amt = (f"{x['base']:,.0f} → {x['nav']:,.0f}" if with_amount else None)
        out.append((label, amt, x["ret"]))
    return out


if __name__ == "__main__":
    st = load()
    print(f"起点 {st['t0']}")
    for x in rows(st):
        print(f"  {x['name']}{x['tag']:16} {x['base']:>10,.0f} → "
              f"{x['nav']:>10,.0f}  {x['ret']*100:+.2f}%")
    ld = lead(rows(st))
    if ld:
        print(f"  {ld[0]} 领先 {ld[1]} {ld[2]*100:.2f} pt")

# -*- coding: utf-8 -*-
"""组合快照同步

从上游权重快照源读取目标组合（地址、路径、目标编号均由运行时配置注入，
仓库内不含任何端点信息），解析成权重后驱动账本与下游执行器。

每轮做三件事：
  1. 拉取组合快照（只读），解析成 percent 权重（剔除现金行）
  2. 权重有实质变化 -> 写 data/latest.json 的 rebalance=True + 推送
     （下游执行器读到新目标才下单；不变则完全不动）
  3. 推进账本里对应选手的净值

多个标的同时查询时必须错开：session.py 在两次调用之间随机 sleep 5~12s，
这里也会 sleep 一下再发请求（双保险），绝不同一秒打两个 strategyId。

2026-12-08 加固：token 在 RUNNER_TEMP 缓存，整个 5h 会话只登录一次；
只有服务端明确判定凭证失效才强制重登，并在同一轮内自动重试。缓存文件
不在仓库/data 里，绝不进 git。

2026-12-08 稳定性加固：失联不再静默。连续 6 轮取数失败推一次告警
（同 key 24h 内最多一条）；原始响应落 data/raw_<sid>.json 并比对字段
指纹，接口改结构也告警；健康状态写 data/strategy_health.json，日报末行
据此显示"数据源正常(N分钟前)/失败N轮"。

用法：
  python strategy_action.py --sid a                # 主源，写 latest.json
  python strategy_action.py --sid b --observe      # 只记录，不写 latest.json
环境变量：见 follow_action.py 头部（另有 STRATEGY_CONF：别名 -> 编号）
"""
import argparse
import json
import os
import random
import tempfile
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import logutil
import follow_action as fa          # 复用登录/请求头/推送，避免重复实现
import race3

NY = ZoneInfo("America/New_York")
BJ = ZoneInfo("Asia/Shanghai")
DATA_DIR = os.environ.get("DATA_DIR", "data")
LATEST_FILE = os.path.join(DATA_DIR, "latest.json")
CASH_SYMS = race3.CASH_SYMS

# 2026-12-08: token 在同一个 5h 会话内复用, 而不是每轮登录一次。
# 23/5 窗下每轮登录 = 500~570 次/日, 是明显的脚本指纹。缓存放在
# RUNNER_TEMP(每个 job 独立、临时、不会被 git add), 绝不写进 data/ 或仓库。
# token 失效时由 _auth_error 识别并强制重登一次, 同一轮内自动重试。
TOKEN_CACHE = os.path.join(
    os.environ.get("RUNNER_TEMP") or tempfile.gettempdir(),
    "app-token.json")
MAX_TOKEN_AGE = 6 * 3600        # 缓存最长 6h, 超过必登(覆盖 GitHub 单 task 上限)

# 2026-12-08 稳定性加固(用户要求三项):
#  1) 连续 FAIL_ALERT_STREAK 轮取数失败 -> 推一条告警(同一 key 24h 内最多一次);
#  2) 原始响应落 data/raw_<sid>.json, 字段指纹变化也告警(接口改结构当天就能发现);
#  3) 健康状态写 data/strategy_health.json, 日报末尾读它显示"数据源正常/失败N轮"。
# 为什么需要: 这类私有接口没有兼容承诺, 而旧代码失败只 print [WARN] 不推送,
# 接口一旦改名/下线, 用户只会某天发现"怎么一直没调仓", 而不是当天收到告警。
HEALTH_FILE = os.path.join(DATA_DIR, "strategy_health.json")
FAIL_ALERT_STREAK = int(os.environ.get("FAIL_ALERT_STREAK", "6"))
ALERT_COOLDOWN = float(os.environ.get("ALERT_COOLDOWN", str(24 * 3600)))

# 判"真调仓"的阈值(百分点)。2026-12-09 用户确认"改 2 就行"(降换手):
# 诊断显示 440 笔、双边换手 $184 万 ≈ 20.3 倍本金, 而滑点统计本身有利
# (+$2,184), 落后主要来自频繁往返。这里把门槛从 0.75 提到 1.5pt,
# 并过滤掉权重 < 0.5% 的碎片仓位 —— 两者只作用于"推送 + Alpaca 镜像目标",
# race3 账本仍用原始权重推进净值(账本失真比少交易严重得多)。
# 新进/清空标的(集合变化)仍算调仓, 但 0.5% 以下的进出被碎片门槛滤掉。
REBAL_THRESH = float(os.environ.get("REBAL_THRESH", "1.5"))
MIN_TRADE_WEIGHT_PCT = float(os.environ.get("MIN_TRADE_WEIGHT_PCT", "0.5"))

# 2026-12-18 用户指定: Alpaca 镜像 + 调仓推送统一跟 10695(别名 b)。
# a(10756) 只在日报前补一次快照, 不再实时轮询/推送。
FOLLOW_SID = "b"


def load_state(alias: str) -> dict:
    d = logutil.read_state("strategy", alias)
    if isinstance(d, dict):
        return d
    return {"weights": {}, "ts": None, "last_push": None}


def save_state(alias: str, st: dict):
    logutil.write_state("strategy", alias, st)


# ---------------- 健康状态 / 告警 ----------------
def _load_health() -> dict:
    try:
        with open(HEALTH_FILE, encoding="utf-8") as f:
            h = json.load(f) or {}
    except Exception:
        return {}
    # 旧文件的键是真实编号, 统一换成别名(就地, 幂等)
    for alias, real in logutil.sids().items():
        if real in h and alias not in h:
            h[alias] = h.pop(real)
    return h


def _save_health(h: dict):
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(HEALTH_FILE, "w", encoding="utf-8") as f:
            json.dump(h, f, ensure_ascii=False, indent=1)
    except Exception as e:
        print(f"[WARN] 健康状态写入失败: {type(e).__name__}", flush=True)


def _fmt_ago(ts) -> str:
    """把时间戳说成人话(告警正文用)。"""
    try:
        mins = int((time.time() - float(ts)) / 60)
    except Exception:
        return "未知"
    if mins < 1:
        return "刚刚"
    if mins < 60:
        return f"{mins}分钟前"
    return f"{mins // 60}小时{mins % 60}分前"


def _alert(key: str, d: dict, title: str, text: str, no_push: bool):
    """同一 key 24h 内最多推一次 —— 接口坏掉时不该每轮刷一条。

    no_push(测试/手动观察)时只进日志, 绝不发到手机。
    """
    now = time.time()
    last = float(d.get(f"alert_{key}") or 0)
    if no_push:
        print(f"[ALERT-SUPPRESSED] {title} | {text.replace(chr(10), ' / ')}",
              flush=True)
        return
    if now - last < ALERT_COOLDOWN:
        print(f"[ALERT-COOLDOWN] {title} 上次 {_fmt_ago(last)}", flush=True)
        return
    print(f"[ALERT] {title} | {text.replace(chr(10), ' / ')}", flush=True)
    try:
        fa.push(title, text)
        d[f"alert_{key}"] = now
    except Exception as e:
        print(f"[WARN] 告警推送失败: {type(e).__name__}", flush=True)


def _raw_fp(d: dict) -> str:
    """字段指纹: data 顶层键 + positionList 首条键。

    只比"结构"不比数值 —— 数值每轮都在变, 结构变了才是接口改版。
    """
    keys = sorted((d or {}).keys())
    pl = (d or {}).get("positionList") or []
    pkeys = sorted(pl[0].keys()) if pl and isinstance(pl[0], dict) else []
    return "data:" + ",".join(keys) + "|pos:" + ",".join(pkeys)


def _dump_raw(sid: str, j: dict, d: dict) -> str:
    """落一份原始响应(data/raw_<别名>.json), 返回字段指纹。"""
    try:
        logutil.write_state("raw", sid, j)
    except Exception as e:
        print(f"[WARN] raw_{sid}.json 写入失败: {type(e).__name__}", flush=True)
    return _raw_fp(d)


def _health_ok(sid: str, pos: dict, prev: dict, no_push: bool = False):
    """成功取数: 清零连续失败, 顺带比对字段结构有没有变。"""
    h = _load_health()
    d = h.setdefault(sid, {})
    today = datetime.now(NY).strftime("%Y-%m-%d")
    if d.get("day") != today:                    # 跨日重置当日失败计数
        d["day"] = today
        d["fail_today"] = 0
    d["fail"] = 0
    d["last_ok"] = time.time()
    d["last_ts"] = pos.get("ts")
    fp = str(pos.get("fp") or "")
    old = str(prev.get("fp") or "")
    if fp and old and fp != old:
        print(f"[SCHEMA] {sid} 字段结构变化\n  旧 {old}\n  新 {fp}", flush=True)
        _alert("schema", d, f"策略接口结构变化 {sid}",
               f"快照源字段变了(疑似上游改版)\n"
               f"旧: {old[:180]}\n新: {fp[:180]}\n"
               f"取数还在继续, 但请核对字段是否被改名/移除", no_push)
    if fp:
        d["fp"] = fp
    _save_health(h)


def _health_fail(sid: str, err: Exception, no_push: bool = False):
    """取数失败: 累加连续失败, 到阈值推一次告警。"""
    h = _load_health()
    d = h.setdefault(sid, {})
    today = datetime.now(NY).strftime("%Y-%m-%d")
    if d.get("day") != today:
        d["day"] = today
        d["fail_today"] = 0
    d["fail"] = int(d.get("fail") or 0) + 1
    d["fail_today"] = int(d.get("fail_today") or 0) + 1
    d["last_fail"] = time.time()
    d["last_err"] = f"{type(err).__name__}: {err}"[:200]
    # b/c 只在日报轮取一次(不参与轮询), 等 6 次就是 6 天没数据 ——
    # 它们失败一次就该报, 不能沿用主源的 6 轮阈值。
    need = FAIL_ALERT_STREAK if sid == FOLLOW_SID else 1
    if d["fail"] >= need:
        _alert("fail", d, f"策略接口连续失败 {sid}",
               f"快照源已连续 {d['fail']} 轮取数失败\n"
               f"最后错误: {d['last_err']}\n"
               f"最近成功: {_fmt_ago(d.get('last_ok'))}\n"
               f"镜像跟单可能已停摆, 请检查 token / 接口是否变更", no_push)
    _save_health(h)


def _cached_token():
    """读会话内缓存的 token；不存在/过期/损坏则返回 None。"""
    try:
        with open(TOKEN_CACHE, encoding="utf-8") as f:
            d = json.load(f)
        tok, ts = str(d.get("token") or ""), float(d.get("ts") or 0)
        if tok and 0 <= time.time() - ts < MAX_TOKEN_AGE:
            return tok
    except Exception:
        pass
    return None


def get_token(force: bool = False):
    """一次会话只登录一次；仅当无缓存/过期/服务端判定失效时才重登。"""
    if not force:
        tok = _cached_token()
        if tok:
            return tok
    token = None
    for i in range(5):
        try:
            token = fa.login()
            break
        except Exception as e:
            print(f"[WARN] 登录失败 {i+1}: {type(e).__name__}", flush=True)
            time.sleep(2)
    if not token:
        print("[SKIP] 登录失败，本轮不做任何查询", flush=True)
        return None
    try:
        fd = os.open(TOKEN_CACHE, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump({"token": token, "ts": time.time()}, f)
    except Exception as e:
        print(f"[WARN] token 缓存写入失败: {type(e).__name__}", flush=True)
    return token


def _auth_error(status: int, payload: dict | None) -> bool:
    """判断是否为凭证失效。渠道不匹配(303002)不算 —— 重登也救不了。"""
    if status in (401, 403):
        return True
    payload = payload or {}
    if str(payload.get("code") or "") in ("401", "403", "1001", "10001", "100001"):
        return True
    msg = str(payload.get("msg") or "").lower()
    return any(k in msg for k in ("token", "unauthor", "登录", "失效", "过期", "授权"))


def fetch_position(token: str, sid: str) -> dict:
    """返回 {'rows':[{symbol,percent,mv}], 'total': float, 'ts': str}

    sid 是别名(a/b/c)，只有发请求那一刻才换成真实编号。
    """
    fa.TOKEN = token
    target = logutil.sid(sid)
    last = None
    for attempt in range(3):
        try:
            r = fa.SESSION.get(
                fa.API_BASE_2 + fa.PATH_SNAPSHOT,
                params={"strategyId": target},
                headers=fa._follow_headers(), timeout=15)
            if _auth_error(r.status_code, None) and attempt < 2:
                print("[TOKEN] 服务端拒绝凭证，强制重登后重试", flush=True)
                token = get_token(force=True) or token
                fa.TOKEN = token
                continue
            r.raise_for_status()
            j = r.json()
            if j.get("code") != 0:
                if _auth_error(r.status_code, j) and attempt < 2:
                    print("[TOKEN] 凭证失效，强制重登后重试", flush=True)
                    token = get_token(force=True) or token
                    fa.TOKEN = token
                    continue
                raise RuntimeError(f"code={j.get('code')} msg={j.get('msg')}")
            d = j.get("data") or {}
            rows, total = [], 0.0
            for p in (d.get("positionList") or []):
                sym = str(p.get("symbol") or "").upper()
                if not sym:
                    continue
                pct = float(p.get("percent") or 0) * 100          # 统一成百分数
                mv = float(p.get("marketValue") or 0)
                total += mv
                if sym in CASH_SYMS or pct <= 0:
                    continue
                rows.append({"symbol": sym, "percent": pct, "mv": mv,
                             "industry": p.get("industryName")})
            # 原始响应落盘 + 字段指纹(接口改结构时能当天发现, 不用等征兆)
            fp = _dump_raw(sid, j, d)
            return {"rows": rows, "total": total, "fp": fp,
                    "ts": datetime.now(NY).strftime("%Y-%m-%dT%H:%M:%S")}
        except Exception as e:
            last = e
            print(f"[WARN] 快照源第 {attempt+1} 次失败: "
                  f"{type(e).__name__}: {e}", flush=True)
            if attempt == 1 and fa.SESSION.trust_env:
                fa.SESSION.trust_env = False        # 代理抖动 -> 直连兜底
            time.sleep(1.5)
    raise RuntimeError(f"快照源连续失败: {last}")


def _diff(old: dict, new: dict, thresh: float = REBAL_THRESH) -> list:
    """返回实质权重变化，**统一成「原比例 → 新比例」一行一只**。

    2026-12-09 用户要求: "统一调仓的时候就写多少调到多少就行，别的不用"。
    旧版对进/出标的写 "+10.4% (新增)" / "-8.2% (清出)" —— 只有一个数字加
    标注，用户要自己在脑子里换算成 0 -> 10.4% / 8.2% -> 0，而且和存量的
    "a -> b" 两种格式混在一起，看上去像重复/误导。现在三种情况（新增、
    清出、存量调整）同一格式，缺位一律按 0 处理。
    """
    out = []
    for s in sorted(set(old) | set(new)):
        a, b = float(old.get(s, 0)), float(new.get(s, 0))
        # 进/出一律算调仓；存量按 thresh(百分点)判，滤掉净值漂移
        if (s in old) != (s in new) or abs(a - b) >= thresh:
            out.append(f"{s} {a:.1f}% → {b:.1f}%")
    return out


def process(token: str, sid: str, observe: bool, no_push: bool):
    try:
        pos = fetch_position(token, sid)
    except Exception as e:
        print(f"[SKIP] {sid}: {e}")
        _health_fail(sid, e, no_push)
        return

    weights = {r["symbol"]: round(r["percent"], 4) for r in pos["rows"]}
    # 账本用真实权重推进净值; 推送与 Alpaca 镜像目标用过滤后的版本(降换手)。
    # 低于 0.5% 的仓位在 9 万美金本金上不到 $450, 来回买卖纯属碎片往返。
    trade_weights = {s: w for s, w in weights.items()
                     if w >= MIN_TRADE_WEIGHT_PCT}
    prices = race3.px_of(list(weights))
    prev = load_state(sid)
    _health_ok(sid, pos, prev, no_push)
    changes = _diff(prev.get("weights") or {}, trade_weights)

    print(f"[STRATEGY {sid}] {len(weights)} 只(跟单 {len(trade_weights)}) 现金约 "
          f"{100 - sum(weights.values()):.1f}%  ts={pos['ts']}")
    for s, w in sorted(weights.items(), key=lambda kv: -kv[1]):
        px = prices.get(s)
        print(f"   {s:6} {w:6.2f}%  px={px if px else '--'}")

    # ---- 账本 ----
    try:
        r3 = race3.load()
        # c 号组合与 b 一样: 只观察、不推送、只写组合快照; 账本从接入日
        # 起算, 不进三方比分。
        key = "s" + sid
        if key in (r3.get("athletes") or {}):
            # b 的起算日已统一到 T0(race3._adj_sb), 不再 force_base_now
            # —— 否则会用"首次可测算日"覆盖掉 T0 起点。
            race3.update_strategy(r3, key, weights, prices)
            # 不再每轮 mark：history 是"日终快照"，只在日报前统一记一次
            # (race3.mark 由 alpaca_trade.main 的日报分支调用)，避免同日
            # 被盘后轮次覆盖、周日开盘写出幽灵行。
            race3.save(r3)
            a = r3["athletes"][key]
            print(f"[RACE3] {key} nav={a['nav']:,.2f} "
                  f"ret={race3.ret_of(a)*100:+.2f}% t0={a.get('t0')}")
    except Exception as e:
        print(f"[RACE3] 账本更新失败 {type(e).__name__}: {e}")

    # ---- 镜像目标（只有主源 a 且非 observe）----
    if sid == FOLLOW_SID and not observe:
        # rebalance 只在**权重真变了**时置真: 每轮都置真会让 alpaca_trade
        # 每 85~95s 撤单重挂一次, 阶梯限价彻底失效(撤单还会引入成交风险)。
        first_run = not (prev.get("weights") or {})
        payload = {
            "ts": pos["ts"],
            "total_asset": round(pos["total"], 2),
            "currency": "USD",
            "weights": trade_weights,
            "costs": {},
            "prices": {s: p for s, p in prices.items() if s in trade_weights},
            "rebalance": bool(changes) or first_run,
            "src": f"snapshot:{sid}",
        }
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(LATEST_FILE, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False)
        print(f"[LATEST] 已写出 weights={len(trade_weights)} 只 "
              f"rebalance={payload['rebalance']} (变化 {len(changes)} 项)")

    # ---- 推送：只有"真实调仓"才推（用户约定：调仓 + 日报两类）----
    # 2026-12-08 修复: 首轮初始化(prev 没有历史权重)会把当前组合全部判成
    # "新增"并推一条"策略调仓" —— 那不是策略真调仓, 只是数据源刚接上/会话
    # 冷启动读到第一份快照。它常和收盘日报同一秒推送, 把日报盖住, 用户看到
    # 的是"日报变成了调仓信息"(2026-12-07 20:01 NY 事故)。这里抑制首轮推送:
    # rebalance=True 仍保留(alpaca_trade 靠它重设目标), 只是不推消息。
    cold_start = not (prev.get("weights") or {})
    # 2026-12-18 切换跟单源到 b 时, b 此前从未推送过(last_push 为空),
    # 遗留的 pushed_w 是很久以前的旧组合; 直接 diff 会把整张组合当成一次
    # 调仓推给用户。首次为某源建立推送基线: 当前权重视为"已推", 不推消息。
    need_baseline = cold_start or (prev.get("last_push") is None)
    # 上次**真正推送出去**时的权重快照。合并窗口不能吞掉变化:
    # 旧写法在 10 分钟窗口内只打印"本条合并"就丢掉 changes, 但 st["weights"]
    # 已经前进, 下一轮 diff 拿新权重当基准 —— 那条变化永久丢失(2026-12-10
    # GLD 15% 建仓没推送、Alpaca 却照常买入, 就是这条路径)。
    # 现在窗口内只累计, 到点用 diff(pushed_w, 当前) 把所有积压一次补推。
    pushed_w = prev.get("pushed_w") or prev.get("weights") or {}
    if need_baseline:
        pushed_w = trade_weights
    st = {"weights": trade_weights, "ts": pos["ts"],
          "fp": pos.get("fp") or prev.get("fp"),
          "last_push": prev.get("last_push"),
          "pushed_w": pushed_w}
    if need_baseline:
        st["last_push"] = 0.0      # 基线已建立: 下一轮真变化不会卡在 10 分钟窗
    if not need_baseline and not observe and not no_push:
        pending = _diff(pushed_w, trade_weights)   # 相对"上次推送"的全部未推变化
        if pending:
            now = time.time()
            last = prev.get("last_push") or 0
            if now - float(last) >= 600:           # 10 分钟窗口: 到点把积压一起推
                # 正文只有变化行本身: 不再重复"策略 <编号> 调仓"(标题已有)，
                # 也不带"当前 N 只"这类附带信息 —— 用户只要"多少调到多少"。
                txt = "\n".join(pending[:25])
                print("[PUSH] " + txt.replace("\n", " | "))
                # 2026-12-11 用户反馈"提示时间比跟单晚很多": 根因是标题只写
                # 美东时间不标时区, 手机端(北京)与 Alpaca App(美东)对不上。
                # 双时区并列, 一眼看清是同一时刻。
                _ny = datetime.now(NY)
                _bj = _ny.astimezone(BJ)
                fa.push(f"策略 {logutil.sid(sid)} 调仓 美东{_ny:%m-%d %H:%M} / 北京{_bj:%m-%d %H:%M}", txt)
                st["last_push"] = now
                st["pushed_w"] = trade_weights      # 只有真推出去才更新基线
            else:
                print(f"[PUSH] 10 分钟内已推过，{len(pending)} 项积压到下次推送")
    save_state(sid, st)
    print(f"[DONE] {sid}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sid", default="a",
                    help="目标别名 a/b/c（也接受真实编号）")
    ap.add_argument("--also", default="",
                    help="同进程再查(只观察), 逗号分隔, 如 b,c")
    ap.add_argument("--observe", action="store_true",
                    help="只记录组合与账本，不写 latest.json、不下单")
    ap.add_argument("--no-push", action="store_true")
    ap.add_argument("--stagger", default="5,12",
                    help="两次查询之间的随机等待区间, 如 5,12")
    args = ap.parse_args()

    jobs = [(logutil.alias_of(args.sid), bool(args.observe))]
    for extra in [x for x in str(args.also).split(",") if x.strip()]:
        jobs.append((logutil.alias_of(extra.strip()), True))

    # 一次会话只登录一次: token 缓存在 RUNNER_TEMP, 进程重启(下一轮)直接复用。
    # 两策略分开跑会把登录频次翻倍; 每轮登录更是在 23/5 窗下达到 500+/日。
    token = get_token()
    if not token:
        # 登录失败同样是"取数断了", 必须计入健康状态, 否则会静默停摆
        for sid, _ob in jobs:
            _health_fail(sid, RuntimeError("登录失败, 本轮未取数"), args.no_push)
        return

    lo, hi = (float(x) for x in str(args.stagger).split(","))
    for idx, (sid, observe) in enumerate(jobs):
        if idx:      # 绝不同一秒打两个 strategyId
            gap = random.uniform(lo, hi)
            print(f"[STAGGER] {gap:.1f}s 后再查 {sid}", flush=True)
            time.sleep(gap)
        # 若上一策略查询途中 token 失效并已重登, 这里取到的是新 token,
        # 否则就是会话缓存里的同一个 —— 绝不会在同一轮里重复登录。
        process(get_token() or token, sid, observe, args.no_push)


if __name__ == "__main__":
    main()

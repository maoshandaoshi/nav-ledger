# -*- coding: utf-8 -*-
"""运行时配置与日志出口（全仓唯一入口）。

两件事：
  1. 目标编号只从 STRATEGY_CONF 读，源码里只出现别名 a/b/c —— 换编号
     不用改代码，公开代码里也留不下任何编号字面量；
  2. 在 CI 环境（公开仓库的 run 日志任何人可读）下，把对外输出里的标的
     代码、端点主机、目标编号替换成稳定短标签，日志仍可对照（同一标的
     前后一致）但无法回放出真实组合；本机调试保留全明细。

开关：
  GITHUB_ACTIONS=true    自动脱敏（CI）
  LOG_MASK=1             本机强制脱敏（自测用）
  LOG_VERBOSE=1          任何环境都关闭脱敏

STRATEGY_CONF 形如 {"a": "<id>", "b": "<id>", "c": "<id>"}。
"""
import builtins
import hashlib
import json
import os
import re
import sys

DATA_DIR = os.environ.get("DATA_DIR", "data")
ALIASES = ("a", "b", "c")

_CI = os.environ.get("GITHUB_ACTIONS", "").strip().lower() == "true"
_MASK = (_CI or os.environ.get("LOG_MASK", "").strip() == "1") \
    and os.environ.get("LOG_VERBOSE", "").strip() != "1"

_CONF = None


def sids() -> dict:
    """别名 -> 真实编号。缺配置直接退出（不猜、不回落到任何默认值）。"""
    global _CONF
    if _CONF is not None:
        return _CONF
    raw = (os.environ.get("STRATEGY_CONF") or "").strip()
    if not raw:
        print("[CFG] 缺少 STRATEGY_CONF", file=sys.stderr)
        sys.exit(2)
    try:
        d = json.loads(raw)
    except Exception:
        print("[CFG] STRATEGY_CONF 不是合法 JSON", file=sys.stderr)
        sys.exit(2)
    out = {}
    for k in ALIASES:
        v = str((d or {}).get(k) or "").strip()
        if not v:
            print("[CFG] STRATEGY_CONF 缺少键 %s" % k, file=sys.stderr)
            sys.exit(2)
        out[k] = v
    _CONF = out
    return out


def sid(alias: str) -> str:
    """别名 -> 真实编号（只用于上游请求参数）。"""
    return sids()[alias]


def alias_of(x: str) -> str:
    """接受别名或真实编号，统一成别名；都不匹配返回原值。"""
    x = str(x or "").strip()
    if x in ALIASES:
        return x
    for a, real in sids().items():
        if x == real:
            return a
    return x


# ---------------- 状态文件 ----------------
def state_path(kind: str, alias: str) -> str:
    return os.path.join(DATA_DIR, "%s_%s.json" % (kind, alias))


def _legacy_path(kind: str, alias: str):
    try:
        real = sids()[alias]
    except SystemExit:
        return None
    return os.path.join(DATA_DIR, "%s_%s.json" % (kind, real))


def read_state(kind: str, alias: str, default=None):
    """读状态；新命名缺失时回落旧命名（读到即在下一次写入时迁移）。"""
    for p in (state_path(kind, alias), _legacy_path(kind, alias)):
        if p and os.path.exists(p):
            try:
                with open(p, encoding="utf-8") as f:
                    return json.load(f)
            except Exception:
                return default
    return default


def state_mtime(kind: str, alias: str) -> float:
    for p in (state_path(kind, alias), _legacy_path(kind, alias)):
        if p and os.path.exists(p):
            try:
                return os.path.getmtime(p)
            except Exception:
                pass
    return -1.0


def write_state(kind: str, alias: str, obj) -> str:
    """写新命名，并删掉旧命名（旧名字里带真实编号，不能留在仓库）。"""
    os.makedirs(DATA_DIR, exist_ok=True)
    p = state_path(kind, alias)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    old = _legacy_path(kind, alias)
    if old and os.path.exists(old):
        try:
            os.unlink(old)
        except Exception:
            pass
    return p


# ---------------- 日志脱敏 ----------------
_URL = re.compile(r"https?://([^/\s\"'<>]+)")
# 裸域名也要挡住(推送端点常只打 host)。文件名以 .json/.py/.flag 结尾, 不匹配。
_HOST = re.compile(r"\b(?:[a-z0-9-]+\.)+(?:com|cn|net|org|info|top|xyz|io|co|me|tv|markets)\b",
                   re.I)
# 标的: 大写字母(可带 .X / -X 后缀)。分两档, 避免把 Windows 盘符(C:)当标的:
#   2~5 个字母: 允许后面跟冒号(日志里 "PDD: ..." 就是标的);
#   单个字母  : 后面跟 : / \ 的一律不碰(盘符、路径)。
_SYM2 = re.compile(r"(?<![A-Za-z0-9._])[A-Z]{2,5}(?:[.\-][A-Z]{1,2})?(?![A-Za-z0-9_])")
_SYM1 = re.compile(r"(?<![A-Za-z0-9._])[A-Z](?:[.\-][A-Z]{1,2})?(?![A-Za-z0-9:/\\_])")

# 日志标记与常见缩写不属于标的，保留原样
_KEEP = {
    "BUY", "SELL", "ORDER", "REJECT", "PUSH", "DONE", "SKIP", "REFRESH",
    "KEEP", "EXEC", "CONFIRM", "PENDING", "CANCEL", "QUOTE", "ERR", "ERROR",
    "WARN", "REPORT", "GIT", "TEST", "SESSION", "STRATEGY", "RACE", "LATEST",
    "TOKEN", "SCHEMA", "ALERT", "CRYPTO", "STATE", "GUARD", "STAGGER", "TIME",
    "ACCT", "TARGET", "MIRROR", "DUST", "RETARGET", "FILL", "FILLS", "SERIES",
    "BAR", "PX", "POS", "GH", "CFG", "FATAL", "DISABLED", "SUPPRESSED",
    "COOLDOWN", "NY", "BJ", "IEX", "EST", "EDT", "UTC", "AM", "PM", "PT",
    "PCT", "USD", "USDT", "HKD", "CNH", "CASH", "ETF", "ADV", "API", "URL",
    "JSON", "ID", "OK", "NA", "NONE", "TRUE", "FALSE", "ALL", "AND", "NOT",
    "SEC", "ADJ", "MAX", "MIN", "N", "PT",
    "SPLIT", "FAST", "SCAN", "TAKE", "WAIT", "YIELD", "LADDER",
    # 2026-12-12 执行修复新增标签(不打码, 否则日志里变成 sXXXX 看不懂原因)
    "CAP", "RECALC", "REASON", "NOTICE",
}


def tag(sym: str) -> str:
    """稳定短标签：同一标的每次都是同一个值，但不还原成代码。"""
    return "s" + hashlib.sha1(("k|" + str(sym)).encode()).hexdigest()[:4]


def mask(text: str) -> str:
    """把一段对外输出里的编号 / 主机 / 标的换成中性标签。"""
    if not isinstance(text, str) or not text:
        return text
    try:
        for alias, real in sids().items():
            if real:
                text = re.sub(r"(?<!\d)%s(?!\d)" % re.escape(real), alias, text)
    except SystemExit:
        pass
    except Exception:
        pass
    text = _URL.sub(
        lambda m: m.group(0) if "github" in m.group(1).lower() else "https://***",
        text)
    text = _HOST.sub(lambda m: m.group(0) if "github" in m.group(0).lower() else "***",
                     text)
    text = _SYM2.sub(lambda m: m.group(0) if m.group(0) in _KEEP else tag(m.group(0)), text)
    return _SYM1.sub(lambda m: m.group(0) if m.group(0) in _KEEP else tag(m.group(0)), text)


def install() -> None:
    """接管 print：CI 下所有输出统一过一遍 mask()。"""
    if not _MASK:
        return
    if getattr(builtins.print, "_masked", False):
        return
    orig = builtins.print

    def _print(*args, **kw):
        return orig(*[mask(a) if isinstance(a, str) else a for a in args], **kw)

    _print._masked = True
    builtins.print = _print


install()

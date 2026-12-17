#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
全天候长会话 (GitHub Actions 专用)

背景: GitHub 的 schedule cron 不可靠(延迟/漏跑很常见), 靠 cron 准点没戏。
方案: 外部看门狗(腾讯云 SCF 每 5 分钟) / cron 只负责"启动会话",
      启动后本进程在云端连续轮询, 每 INTERVAL 秒跑一轮
      follow_action.py (监控基准持仓) + alpaca_trade.py (镜像交易),
      直到超出监控窗(盘前 4:00 - 盘后 20:00 NY)或达到时长上限,
      期间定期把状态 commit 回仓库。

监控窗覆盖盘前/盘后: 基准的调仓可能发生在夜盘(pre-market)/盘后
(after-hours), 旧版只在 9:30-16:00 轮询 -> 这些调仓既不被检测也不被跟单。
单次会话 5h(留在 GitHub 6h 硬上限内), 由守卫接力, 空窗最长约 10 分钟;
20:00 之后的会话等到北京时间 9:00 补跑一轮发对战日报(固定北京时间
9:00, 不随冬夏令时漂移)后退出。

数据源是组合级快照(端点与编号都由运行时配置注入)。2026-12-18 起
轮询只查主源 b(10695, Alpaca 跟随它、调仓推送也推它); a/c 不参与轮询,
只在发日报前补取一次(alpaca_trade.refresh_strategy), 每轮仍只有一次查询,
没有错峰问题, 每日请求量约 500 次。
唯一硬要求: 间隔不能是固定 90s —— 固定周期是脚本特征。实际间隔 =
基准 + U(-5,5), 即 85~95s(盘前/盘后 175~185s), 每轮重新抽一次。

2026-12-11 事件驱动加频: 检测到权重实质变化(latest.json 的 rebalance=True)
后的若干轮, 只在常规时段把间隔临时压到 BOOST_INTERVAL, 抓全大调仓的
中间态 —— 一次大调仓若只在 90 秒后看到一次快照, 会被压成单一 arrival。
盘前/盘后仍保持 180s, 不让请求量翻倍; 加频轮数有上限, 不会持续高频。

环境变量:
  LOOP_INTERVAL   基准间隔秒数 (默认 90)
  LOOP_JITTER     间隔抖动幅度秒 (默认 5 -> 85~95s)
  LOOP_MAX_HOURS  单次会话最长小时数 (默认 5, GitHub 单任务上限 6h)
  LOOP_MAX_ITER   仅跑 N 轮后退出 (测试用)
  LOOP_BOOST_ROUNDS   调仓后加频轮数 (默认 3, 0=关闭)
  LOOP_BOOST_INTERVAL 加频间隔秒数 (默认 20)
"""
import json
import os
import random
import subprocess
import sys
import time
from datetime import datetime, time as dtime, timedelta
from zoneinfo import ZoneInfo

import logutil

NY = ZoneInfo("America/New_York")
INTERVAL = int(os.environ.get("LOOP_INTERVAL", "90"))
# 盘前/盘后用更慢的节奏: 一是不用每 90 秒登录一次基准(16 小时下来
# 600+ 次登录, 有被风控的风险), 二是延长时段调仓概率本来就低。
INTERVAL_EXT = int(os.environ.get("LOOP_INTERVAL_EXT", "180"))
# 间隔抖动: 固定周期本身就是"机器在跑"的指纹, 每轮在基准上抽一个
# U(-JITTER, +JITTER), 常规时段即 85~95s。
JITTER = float(os.environ.get("LOOP_JITTER", "5"))
MAX_SECONDS = float(os.environ.get("LOOP_MAX_HOURS", "5")) * 3600
MAX_ITER = int(os.environ.get("LOOP_MAX_ITER", "0"))
BOOST_ROUNDS = int(os.environ.get("LOOP_BOOST_ROUNDS", "3"))
BOOST_INTERVAL = float(os.environ.get("LOOP_BOOST_INTERVAL", "20"))
LATEST_FILE = os.path.join(os.environ.get("DATA_DIR", "data"), "latest.json")
FOLLOW_SID = "b"          # 2026-12-18: 跟单与推送统一用 10695(别名 b)
# 监控窗 = 美股 23/5(2026-12-06 起 SEC 批准): 周日 21:00 → 周五 20:00 NY,
# 每天 20:00-21:00 休市 1 小时。旧版 4:00-20:00 只覆盖日间, 新增的隔夜
# (21:00→次日 4:00 = 北京 10:00-17:00)完全漏掉 —— 策略隔夜调仓检测不到。
# 能不能真正下单由 alpaca_trade.py 的盘口护栏决定(IEX 隔夜无报价会跳过)。
def monitor_open(dt: datetime) -> bool:
    wd = dt.weekday()                       # 0=Mon ... 5=Sat 6=Sun
    t = dt.hour * 60 + dt.minute
    if wd == 5:                             # 周六全天休市
        return False
    if wd == 6:                             # 周日 21:00 开盘
        return t >= 21 * 60
    if wd == 4:                             # 周五 20:00 收盘
        return t < 20 * 60
    return not (20 * 60 <= t < 21 * 60)     # 周一~周四: 仅 20-21 休市


def is_regular(dt: datetime) -> bool:
    """常规竞价时段 9:30-16:00(与 alpaca_trade.regular_hours 同口径)"""
    return dtime(9, 30) <= dt.time() < dtime(16, 0)


def interval_now(dt: datetime, boost: int = 0) -> float:
    """常规时段基准 90s, 盘前/盘后基准 180s; 每次调用都重新抽抖动。

    boost > 0 且处于常规时段时, 临时改用 BOOST_INTERVAL 并收窄抖动,
    避免 20s 基准被 ±5s 抖成 15~25s(下限还会被 max(15) 截断)。
    """
    regular = is_regular(dt)
    base = INTERVAL if regular else INTERVAL_EXT
    jit = JITTER
    if boost > 0 and regular:
        base, jit = BOOST_INTERVAL, JITTER * 0.4
    return max(15.0, base + random.uniform(-jit, jit))


def rebalance_seen() -> bool:
    """本轮是否检测到权重实质变化。

    latest.json 每轮由 strategy_action.py 重写, rebalance 只在"权重真变了"
    (或首轮初始化)时为 True, 所以读它等价于拿到本轮调仓事件, 不用另发请求。
    """
    try:
        with open(LATEST_FILE, encoding="utf-8") as f:
            return bool(json.load(f).get("rebalance"))
    except Exception:
        return False


def run_step(script: str, args: list | None = None):
    env = dict(os.environ)
    env.pop("MANUAL", None)          # 会话内一律按自动模式(可下单)
    cmd = [sys.executable, script, *(args or [])]
    print(f"\n===== [{datetime.now(NY):%F %H:%M:%S} NY] {' '.join(cmd[1:])} =====",
          flush=True)
    try:
        subprocess.run(cmd, env=env, timeout=600)
    except subprocess.TimeoutExpired:
        print(f"[WARN] {script} 超时 600s, 跳过本轮")
    except Exception as e:
        print(f"[WARN] {script} 异常: {type(e).__name__}: {e}")


def _git(*args) -> int:
    return subprocess.run(["git", *args], check=False).returncode


def commit_state(round_no: int):
    """把 data/ 下的状态提交回仓库, 保证异常中断也不丢状态"""
    _git("config", "user.name", "state-bot")
    _git("config", "user.email", "actions@users.noreply.github.com")
    _git("add", "-A", "data")
    if _git("diff", "--cached", "--quiet") == 0:
        return
    _git("commit", "-m", f"auto: session snapshot (round {round_no})")
    for attempt in range(3):
        if _git("push") == 0:
            print("[GIT] 状态已提交回仓库")
            return
        # 远端有新提交(例如刚推过代码)会让 push 被拒 —— 先合并再重试,
        # 否则本会话后续所有轮次的状态都会滞留不上去。
        print(f"[GIT] push 被拒(第 {attempt+1} 次), 与远端合并后重试 ...")
        if _git("pull", "--rebase", "--autostash") != 0:
            _git("rebase", "--abort")
            # 冲突时以会话本机状态为准(它是唯一在交易的进程)
            _git("pull", "--no-rebase", "--no-edit", "-X", "ours")
        time.sleep(3)
    print("[GIT] 状态仍未能推送, 将在会话结束时重试")


def run_round(full: bool = True):
    """跑一轮: 只查主源 b(10695) -> 纸面账户镜像执行

    a/c 不参与轮询(只在日报时查一次)。当日快照由 alpaca_trade.py 在发日报
    前补取(refresh_strategy), 这样每轮只有一次请求, 也不必错峰 —— 每日
    查询量从约 1,000 次降到约 500 次。
    """
    run_step("strategy_action.py", ["--sid", FOLLOW_SID])
    run_step("alpaca_trade.py")


def main():
    t0 = time.time()
    rnd = 0
    boost = 0
    print(f"[SESSION] 启动 {datetime.now(NY):%F %H:%M:%S} NY  "
          f"interval={INTERVAL}s max={MAX_SECONDS/3600:.1f}h")

    while True:
        now = datetime.now(NY)

        if not monitor_open(now):
            # 关闭态只有两类: (a)每日 20:00-21:00 休市窗口; (b)周末
            # (周五20:00后 / 周六 / 周日21:00前)。两者都先尝试补发日报。
            bj = now.astimezone(ZoneInfo("Asia/Shanghai"))
            wd, t = now.weekday(), now.hour * 60 + now.minute
            weekend = (wd == 4 and t >= 20 * 60) or wd == 5 or (wd == 6 and t < 21 * 60)
            # 日报固定北京时间每个交易日 9:00, 不随美东冬夏令时漂移:
            # 冬令时 20:00 NY = 9:00 北京(整点即发); 夏令时 21:00 NY = 9:00
            # 北京, 那时已开盘(monitor_open=True), 由正常轮次发出, 不会漏。
            # run_round 内部按 NY 日期去重 last_report, 同一天只发一次。
            if bj.hour >= 9 and t < 21 * 60 + 10:
                print(f"[SESSION] 到达日报时间, 补跑一轮收盘日报后退出 "
                      f"({now:%F %H:%M} NY)")
                rnd += 1
                run_round(full=False)
                commit_state(rnd)
                break
            if weekend:
                # 周末休市且还没到日报时间: 没必要空等, 直接退出;
                # 收盘那轮的日报已在上面发出(或守卫会在日报未发时放行补发)。
                print(f"[SESSION] 周末休市, 退出 ({now:%F %H:%M} NY)")
                break
            # 平日 20:00-21:00 休市窗口, 等北京时间 9:00。21:10 NY 硬上限。
            if t >= 21 * 60 + 10:
                print(f"[SESSION] 超过 21:10 NY 硬上限, 退出交还守卫")
                break
            print(f"[SESSION] 盘后等待日报时间(北京时间 {bj:%H:%M}, "
                  f"目标 9:00), 120s 后再查", flush=True)
            time.sleep(120)
            continue

        rnd += 1
        run_round()
        if rebalance_seen():
            boost = BOOST_ROUNDS
            print(f"[SESSION] 本轮检测到调仓, 后续 {boost} 轮临时加频 "
                  f"(仅常规时段)", flush=True)

        if MAX_ITER and rnd >= MAX_ITER:
            print(f"[SESSION] 达到测试轮数 {MAX_ITER}, 退出")
            break
        if time.time() - t0 > MAX_SECONDS:
            print(f"[SESSION] 达到时长上限 {MAX_SECONDS/3600:.1f}h, 退出")
            break

        now2 = datetime.now(NY)
        slp = interval_now(now2, boost)
        boosted = boost > 0 and is_regular(now2)
        if boosted:
            boost -= 1        # 只有真正加频的轮次才消耗额度
        nxt = now2 + timedelta(seconds=slp)
        print(f"[SESSION] 第 {rnd} 轮完成, {slp:.1f}s 后继续 "
              f"(下次 {nxt:%H:%M:%S} NY){' [加频]' if boosted else ''}"
              f"{' 剩余加频 ' + str(boost) if boost else ''}", flush=True)
        time.sleep(slp)


if __name__ == "__main__":
    main()

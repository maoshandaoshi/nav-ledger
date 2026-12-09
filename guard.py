# -*- coding: utf-8 -*-
"""启动前自检: 决定本次触发是否该启动盘中会话。

在 gate job 中运行(无并发组, ~15s 完成), 结果写入 $GITHUB_OUTPUT:
  start=true|false   -> session job 是否运行
  action=session|skip|keepalive

与旧版(内嵌在 session step 里的 heredoc)的区别:
  旧版没有 GH_TOKEN, gh run list 返回空 -> json 解析失败 -> 永远 fail-open,
  守卫形同虚设。本版本由 workflow 显式注入 GH_TOKEN, 并且 actions: read 权限。

任何异常都 fail-open (start=true): 查询失败时保守放行 —— 会话内部幂等
(挂单对账 + client_order_id), 重复启动最坏只是排队, 好过因误判丢掉监控。
"""
import json
import os
import subprocess
import sys
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo

REPO = (os.environ.get("GITHUB_REPOSITORY") or "").strip()
WORKFLOW = (os.environ.get("WORKFLOW_FILE") or "follow.yml").strip()
KEEPALIVE_CRON = "0 6 * * 0"
COOLDOWN = timedelta(minutes=3)       # 上一轮结束后的静默期(2026-12-08 从 10 降到 3, 压缩接力盲区)
# 僵尸 job 判定: session job 标 in_progress 却一步都没执行(runner 丢失未上报),
# 排队超过这个时长就撤掉它。正常接力时新 job 秒级开跑, 12 分钟足够区分。
STALE_JOB = timedelta(minutes=12)
# 纽约时段窗 = 美股 23/5(2026-12-06 起 SEC 批准的新框架):
#   交易周 周日 21:00 → 周五 20:00, 每天 20:00-21:00 休市 1 小时。
#   旧版 4:00-20:00 只覆盖"日间", 新增的隔夜时段(21:00→次日 4:00 =
#   北京 10:00-17:00)完全漏掉 —— 基准/策略隔夜调仓检测不到。
# 会话接力由看门狗每 5 分钟 dispatch 驱动; 窗口外的 dispatch 由下方
# "市场关闭 + 日报已发"抑制, 避免周末空转。
def in_ny_window(ny) -> bool:
    wd = ny.weekday()                       # 0=Mon ... 5=Sat 6=Sun
    t = ny.hour * 60 + ny.minute
    if wd == 5:                             # 周六全天休市
        return False
    if wd == 6:                             # 周日 21:00 开盘
        return t >= 21 * 60
    if wd == 4:                             # 周五 20:00 收盘
        return t < 20 * 60
    return not (20 * 60 <= t < 21 * 60)     # 周一~周四: 仅 20-21 休市


def out(key, value):
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as f:
        f.write("%s=%s\n" % (key, value))


def _ran_session(run_id) -> bool:
    """该 run 是否真正跑过 session job。

    只看 session job 的 conclusion: gate 秒退的 run (conclusion=skipped)
    不算真会话。查询失败按 True 处理(保守: 维持冷却, 防止 API 抖动时
    重启风暴)。
    """
    res = subprocess.run(
        ["gh", "api", "repos/%s/actions/runs/%s/jobs" % (REPO, run_id),
         "--jq", '[.jobs[] | select(.name=="session")][0].conclusion // "none"'],
        capture_output=True, text=True, timeout=30)
    if res.returncode != 0:
        return True
    return res.stdout.strip().strip('"') not in ("skipped", "none")


def _list_runs(*extra):
    """gh run list 包装, 失败抛异常交给 main() 的 fail-open。"""
    res = subprocess.run(
        ["gh", "run", "list", "--repo", REPO, "--workflow", WORKFLOW]
        + list(extra),
        capture_output=True, text=True, timeout=30)
    if res.returncode != 0 or not res.stdout.strip():
        raise RuntimeError("gh run list rc=%s err=%s"
                           % (res.returncode, (res.stderr or "")[:150]))
    return json.loads(res.stdout)


def _cancel_stale(run_id, now) -> bool:
    """撤掉"占着并发组但 runner 已丢"的僵尸 run。返回 True=已撤。

    2026-12-09 03:05 北京事故(run 48095334834): session job 标 in_progress,
    但一个 step 都没开始(started_at 有、steps 为空) —— runner 掉了没上报。
    它一直占着会话并发组, 于是之后每次看门狗 dispatch
    起来的 session job 都只能在队列里排队, 5 分钟后被下一个 dispatch 顶掉,
    run 显示 completed/cancelled 却从没跑过一秒。守卫又因为"看到 in_progress
    就 skip"而放行不了, 等僵尸滚出 25 条窗口后守卫开始放行 —— 放行的会话
    永远排队, 谁也不跑。监控从 23:36 静默到 03:05 北京, 3.4 小时零轮询。

    判定: session job status=in_progress + started_at 早于 STALE_JOB +
    没有任何 step 真正开始过。真在跑的 job 一定有步骤记录, 不会误杀。
    """
    res = subprocess.run(
        ["gh", "api", "repos/%s/actions/runs/%s/jobs" % (REPO, run_id)],
        capture_output=True, text=True, timeout=30)
    if res.returncode != 0 or not res.stdout.strip():
        return False                      # 查不到就不动, 保守
    jobs = json.loads(res.stdout).get("jobs", [])
    for j in jobs:
        if j.get("name") != "session":
            continue
        if j.get("status") != "in_progress" or not j.get("started_at"):
            return False
        t = datetime.fromisoformat(j["started_at"].replace("Z", "+00:00"))
        if now - t < STALE_JOB:
            return False                  # 刚排上队, 正常, 别动
        started_steps = [s for s in (j.get("steps") or [])
                         if s.get("started_at")]
        if started_steps:
            return False                  # 真的在跑, 绝不能撤
        r = subprocess.run(
            ["gh", "api", "-X", "POST",
             "repos/%s/actions/runs/%s/cancel" % (REPO, run_id)],
            capture_output=True, text=True, timeout=30)
        print("[GUARD] cancel stale run %s (queued %.0f min, no step ran)"
              % (run_id, (now - t).total_seconds() / 60))
        return r.returncode == 0
    return False


def _report_sent_today(ny) -> bool:
    """今日收盘日报是否已发(读仓库里的日期标记, 不解密状态)。
    查询失败返回 False (fail-open: 维持现状照常启动)。"""
    try:
        res = subprocess.run(
            ["gh", "api", "repos/%s/contents/data/report.flag?ref=main" % REPO,
             "-H", "Accept: application/vnd.github.raw"],
            capture_output=True, text=True, timeout=30)
        if res.returncode != 0 or not res.stdout.strip():
            return False
        return res.stdout.strip().strip('"') == ny.strftime("%Y-%m-%d")
    except Exception:
        return False


def decide():
    """返回 (start, action, reason)"""
    schedule = os.environ.get("SCHEDULE", "")
    if schedule == KEEPALIVE_CRON:
        return "false", "keepalive", "keepalive cron -> repo keepalive only"

    me = os.environ.get("GITHUB_RUN_ID", "")
    now = datetime.now(timezone.utc)

    # 1) 在跑的 run 单独查一次(不受下面 25 条窗口限制): 僵尸必须撤掉, 否则
    #    新会话排进并发组队列后永远轮不到它跑(2026-12-09 事故)。
    for r in _list_runs("--status", "in_progress", "--limit", "10",
                        "--json", "databaseId,status,updatedAt"):
        if str(r["databaseId"]) == me:
            continue
        if _cancel_stale(r["databaseId"], now):
            continue                    # 已撤掉僵尸, 本次照常启动
        return "false", "skip", "run %s is in_progress" % r["databaseId"]

    # 2) 冷却期判定: 最近结束的真会话(跑过 session job)在 COOLDOWN 内则不动
    for r in _list_runs("--limit", "25",
                        "--json", "databaseId,status,updatedAt"):
        if str(r["databaseId"]) == me:
            continue
        if r["status"] in ("in_progress", "queued"):
            return "false", "skip", "run %s is %s" % (r["databaseId"], r["status"])
        if r["status"] == "completed":
            t = datetime.fromisoformat(r["updatedAt"].replace("Z", "+00:00"))
            if now - t >= COOLDOWN:
                break          # 列表按时间倒序, 再老的不用看了
            # 冷却期只统计真正跑过 session 的 run。gate 秒退的按铃 run
            # (session job=skipped) 不参与冷却 —— 否则 5 分钟看门狗的每次
            # 按铃都会被"上一次按铃 5 分钟前刚结束"冷却, 形成永远无法
            # 启动会话的死锁 (2026-10-19 全天事故)
            if _ran_session(r["databaseId"]):
                return "false", "skip", "real session run %s finished %ds ago" % (
                    r["databaseId"], int((now - t).total_seconds()))
            # gate-only run: 继续看更早的
    ny = datetime.now(ZoneInfo("America/New_York"))
    # 时间窗只门控 cron: 手动 dispatch / push 部署是用户显式意图, 放行
    # (session.py 自己会判断休市/周末/收盘补轮, 不会误交易)
    if schedule and not in_ny_window(ny):
        return "false", "skip", "outside NY 23/5 window (%s)" % ny.strftime("%a %H:%M %Z")
    # 市场已关闭(每日 20-21 休市窗口 / 周五收盘后 / 周末): 不再空转起会话。
    # - 当天日报已发 -> 秒退(不再重复起收盘会话, 防双日报 2026-10-21);
    # - 周六/周日 -> 一律秒退(本周日报在周五收盘那轮已发; 周末不产生日报),
    #   否则看门狗每 5 分钟 dispatch 会起 500+ 个空会话;
    # - 周五/平日休市窗口且当天日报还没发 -> 放行, 让会话补发日报。
    if not in_ny_window(ny):
        if _report_sent_today(ny):
            return "false", "skip", "market closed, today's report already sent"
        if ny.weekday() >= 5:
            return "false", "skip", "weekend, no session needed"
    return "true", "session", "no active session, NY %s" % ny.strftime("%a %H:%M %Z")


def main():
    try:
        start, action, reason = decide()
    except Exception as e:
        # fail-open: 会话内部幂等, 重复启动最坏排队, 好过因误判丢掉监控
        print("[GUARD] check failed (%s), proceeding anyway" % e)
        start, action, reason = "true", "session", "fail-open"
    if action == "skip":
        print("[GUARD] skip: %s" % reason)
    elif action == "keepalive":
        print("[GUARD] keepalive only")
    else:
        print("[GUARD] ok: %s -> starting" % reason)
    out("start", start)
    out("action", action)


if __name__ == "__main__":
    sys.exit(main())

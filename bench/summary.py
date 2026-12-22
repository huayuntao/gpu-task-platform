"""把每组几次的结果汇总成“中位数（最小～最大）”。python bench/summary.py"""
import json
import re
from collections import defaultdict
from pathlib import Path
from statistics import median

R = Path(__file__).parent / "results"


def show(values):
    v = [x for x in values if x is not None]
    if not v:
        return "—"
    f = (lambda x: f"{x:,.0f}") if max(v) >= 100 else (lambda x: f"{x:.2f}".rstrip("0").rstrip("."))
    return f(v[0]) if len(v) == 1 else f"{f(median(v))}（{f(min(v))}～{f(max(v))}）"


def table(title, groups, columns):
    print(f"\n### {title}\n\n| | 次数 | " + " | ".join(columns) + " |\n|" + "---|" * (len(columns) + 2))
    for name, rows in groups.items():
        print(f"| {name} | {len(rows)} | " + " | ".join(show([get(r) for r in rows]) for get in columns.values()) + " |")


def files(prefix):
    groups = defaultdict(list)
    for f in sorted(R.glob(prefix + "*-r[0-9].json")):
        d = json.loads(f.read_text(encoding="utf-8"))
        if "throttled" in d:                    # 以前没有固定核、没记限流的不算
            groups[re.sub(r"-r\d$", "", f.stem)[len(prefix):]].append(d)
    return groups


table("压测", files("throughput-"), {
    "每秒完成": lambda d: d["process_per_s"], "领取 P50 ms": lambda d: d["latency_ms"]["claim"]["p50"], "领取 P95 ms": lambda d: d["latency_ms"]["claim"]["p95"],
    "提交 P95 ms": lambda d: d["latency_ms"]["submit"]["p95"], "GC 最长 ms": lambda d: d["gc"]["max_ms"], "被限流的周期 %": lambda d: d["throttled"] * 100})
table("回放（等待，小时）", files("replay-"), {
    "全部": lambda d: d["wait_hours"]["all"]["mean"], "提交最多的人": lambda d: d["wait_hours"]["top_user"]["mean"], "其他人": lambda d: d["wait_hours"]["others"]["mean"],
    "8 卡任务": lambda d: d["wait_hours"]["gpu8"]["mean"], "一周内显卡利用率 %": lambda d: d["utilization_in_week"] * 100, "借用卡时": lambda d: d["preempted"]["borrowed_gpu_hours"],
    "收回次数": lambda d: d["preempted"]["times"], "第几天跑完": lambda d: d["finish_day"], "被限流的周期 %": lambda d: d["throttled"] * 100})

groups = defaultdict(list)
if (R / "label.jsonl").exists():
    for line in (R / "label.jsonl").read_text(encoding="utf-8").splitlines():
        d = json.loads(line)
        if not d["note"].startswith("试跑"):
            groups[d["note"]].append(d)
flow = {k: v for k, v in groups.items() if v[0]["mode"] == "flow"}
table("标注：领取、保存、审核不停顿", flow, {
    "用时 秒": lambda d: d["seconds"], "领取 P50 ms": lambda d: d["claim_p50"], "领取 P95 ms": lambda d: d["claim_p95"], "保存 P95 ms": lambda d: d["save_p95"],
    "出错（四项之和）": lambda d: sum(d["check"].values()) - d["check"]["发布次数"] + abs(d["check"]["发布次数"] - 1), "被限流的周期 %": lambda d: d["throttled"] * 100})
table("标注：点模型画框", {k: v for k, v in groups.items() if v[0]["mode"] != "flow"}, {
    "点击": lambda d: d["tried"], "1 秒内有结果 %": lambda d: d["within_1s"] * 100, "直接说忙 %": lambda d: d["refused"].get("429", 0) / d["tried"] * 100,
    "超时 %": lambda d: d["refused"].get("503", 0) / d["tried"] * 100, "P50 ms": lambda d: d["click_p50"], "P95 ms": lambda d: d["click_p95"], "每秒完成": lambda d: d["per_second"],
    "保存 P95 ms": lambda d: d.get("save_p95"), "平均一批": lambda d: d["gpu"]["decoded"] / max(1, d["gpu"]["batches"]), "被限流的周期 %": lambda d: d["throttled"] * 100})

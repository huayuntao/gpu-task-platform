"""推荐下一组参数。从标准输入读搜索设置和已有的结果，把推荐的参数写到标准输出。

搜索算法用 Optuna 的（前 10 组随机，之后参考已有结果），这里只做三件事：
把平台上的结果还原成 Optuna 的记录；跳过试过的组合；跳过资源超出范围的组合。
自己什么都不保存，同样的输入总是得到同样的输出。
"""
import json
import subprocess
import sys

import optuna
from optuna.distributions import CategoricalDistribution, FloatDistribution, IntDistribution
from optuna.trial import TrialState, create_trial

MAX_MISSES = 50         # 连续这么多组都不能用，就当作没有新的组合了
# 失败和取消的不参考。正在跑的也要告诉 Optuna，它会避开附近的参数，几组同时跑时才不会挤在一起
STATES = {"SUCCESS": TrialState.COMPLETE, "PRUNED": TrialState.PRUNED, "SKIPPED": TrialState.PRUNED,
          "WAITING": TrialState.RUNNING, "RUNNING": TrialState.RUNNING}


def distribution(r):
    if "values" in r:
        return CategoricalDistribution(r["values"])
    return (IntDistribution if r["int"] else FloatDistribution)(r["min"], r["max"], log=r["log"])


def tidy(value, r):
    """小数只留 3 位有效数字，好读，也不至于两组参数只差一点点。"""
    if "values" in r or r["int"]:
        return value
    return min(max(float(f"{value:.3g}"), r["min"]), r["max"])


def past(row, space, dists):
    state = STATES.get(row["status"])
    if state is None or (state is TrialState.COMPLETE and row["value"] is None):
        return None
    pruned_at = {row["step"]: row["stepValue"]} if row["status"] == "PRUNED" and row["stepValue"] is not None else {}
    return create_trial(state=state, params={k: tidy(row["params"][k], r) for k, r in space.items()}, distributions=dists,
                        value=row["value"] if state is TrialState.COMPLETE else None, intermediate_values=pruned_at)


def estimate(command, params):
    args = [str(params[a[1:-1]]) if a.startswith("{") and a.endswith("}") else a for a in command]
    return json.loads(subprocess.run(args, stdout=subprocess.PIPE, check=True, timeout=20).stdout)


def over_limit(cost, base, low, high):
    for name in base:
        ratio = cost[name] / base[name]
        if (low is not None and ratio < low) or (high is not None and ratio > high):
            return f"{name} 是基准的 {ratio:.2f} 倍，超出范围"
    return None


def suggest(req):
    space = req["space"]
    dists = {k: distribution(r) for k, r in space.items()}
    study = optuna.create_study(direction="maximize" if req["goal"] == "max" else "minimize",
                                sampler=optuna.samplers.TPESampler(seed=req["seed"] % 2 ** 32))
    for row in req["history"]:
        trial = past(row, space, dists)
        if trial:
            study.add_trial(trial)
    seen = {tuple(tidy(row["params"][k], r) for k, r in space.items()) for row in req["history"]}
    limited = req["minRatio"] is not None or req["maxRatio"] is not None
    base = estimate(req["estimate"], req["baseline"]) if limited else None
    out, found, misses = [], 0, 0
    while found < req["count"] and misses < MAX_MISSES:
        trial = study.ask(dists)
        params = {k: tidy(trial.params[k], r) for k, r in space.items()}
        if tuple(params.values()) in seen:
            study.tell(trial, state=TrialState.FAIL)
            misses += 1
            continue
        seen.add(tuple(params.values()))
        reason = limited and over_limit(estimate(req["estimate"], {**req["baseline"], **params}), base,
                                        req["minRatio"], req["maxRatio"])
        if reason:
            study.tell(trial, state=TrialState.PRUNED)
            misses += 1
        else:
            found, misses = found + 1, 0
        out.append({"params": params, "skipped": reason or None})
    return out


if __name__ == "__main__":
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    print(json.dumps(suggest(json.load(sys.stdin)), ensure_ascii=False))

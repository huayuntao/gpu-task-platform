"""用 Optuna 的 MedianPruner 生成 200 组用例，给后端的 EarlyStopTest 对答案。
python search/tests/median_cases.py > server/src/test/resources/median-cases.json
"""
import json
import random

import optuna
from optuna.distributions import FloatDistribution
from optuna.trial import TrialState, create_trial

optuna.logging.set_verbosity(optuna.logging.ERROR)
r = random.Random(0)
cases = []
for i in range(200):
    maximize, step = i % 2 == 0, r.randint(1, 6)
    curve = lambda: [round(r.uniform(20, 30), 1) for _ in range(step)]
    peers, mine = [curve() for _ in range(r.randint(1, 7))], curve()
    study = optuna.create_study(direction="maximize" if maximize else "minimize",
                                pruner=optuna.pruners.MedianPruner(n_startup_trials=1, n_warmup_steps=0))
    dist = {"x": FloatDistribution(0, 1)}
    for p in peers:
        study.add_trial(create_trial(state=TrialState.COMPLETE, value=p[-1], params={"x": 0.5}, distributions=dist,
                                     intermediate_values=dict(enumerate(p, 1))))
    trial = study.ask(dist)
    for s, v in enumerate(mine, 1):
        trial.report(v, s)
    cases.append({"maximize": maximize, "mine": mine, "peers": [p[-1] for p in peers], "prune": bool(trial.should_prune())})
print(json.dumps(cases))

"""故意改坏关键代码，看测试会不会失败。测试还能通过，说明那段保护没有被测到。

先 scripts/serve.sh test，再 python scripts/mutation_check.py [只跑名字里有这段文字的]
"""
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TASK, WORKER, BATCH = "task/TaskMapper.java", "worker/WorkerService.java", "batch/BatchMapper.java"
FILLER, SEARCH, PIPELINE, RUN = "search/SearchFiller.java", "search/SearchMapper.java", "pipeline/PipelineService.java", "pipeline/PipelineMapper.java"
MUTATIONS = [
    ("领取时不检查状态", TASK, "WHERE id = #{id} AND status = 'WAITING'\n            \"\"\")\n    int claim(", "WHERE id = #{id}\n            \"\"\")\n    int claim(", "TaskFlowTest"),
    ("交结果时不检查第几次执行", TASK, "AND attempt = #{attempt} AND status = 'RUNNING'\n            \"\"\")\n    int finish(", "AND status = 'RUNNING'\n            \"\"\")\n    int finish(", "TaskFlowTest"),
    ("检查限额时不锁用户", "auth/AuthMapper.java", " FOR UPDATE SKIP LOCKED\")", "\")", "TaskFlowTest"),
    ("先查一次占卡数，再锁用户", WORKER, "        Integer maxGpu = wait", "        tasks.usedGpu(c.userId());\n        Integer maxGpu = wait", "TaskFlowTest"),
    ("收回任务时不再检查租约", TASK, "AND status = 'RUNNING' AND lease_until < NOW(3)\n            \"\"\")", "AND status = 'RUNNING'\n            \"\"\")", "RecoveryTest"),
    ("数据库刚恢复就收回任务", "worker/LeaseReaper.java", ".toSeconds() >= settings.leaseSeconds()", ".toSeconds() >= 0", "LeaseReaperTest"),
    ("结果和消息不在一个事务里", WORKER, "tx.executeWithoutResult(status -> saveResult(workerId, req, codeHash))", "saveResult(workerId, req, codeHash)", "RecoveryTest"),
    ("重复的通知消息不去重", "notice/Notifier.java", "Long.parseLong(messageId)) == 0", "Long.parseLong(messageId)) < 0", "RecoveryTest"),
    ("任务删掉后还处理它的消息", "notice/Notifier.java", "        if (t == null) {\n            return;", "        if (t == null && e.attempt() < 0) {\n            return;", "RecoveryTest"),
    ("重复的失败消息不去重", "analysis/FailureAnalyzer.java", "Long.parseLong(messageId)) == 0", "Long.parseLong(messageId)) < 0", "RecoveryTest"),
    ("每次都卡住也反复重跑", "analysis/FailureAnalyzer.java", "d.reason().equals(FailureRules.STUCK) ? 1 : settings.maxAutoRetries()", "settings.maxAutoRetries()", "RecoveryTest"),
    ("重新投递时所有队列都收一遍", "event/DeadLetters.java", "basicPublish(\"\", queue,", "basicPublish(MqConfig.EXCHANGE, m.getEnvelope().getRoutingKey(),", "RecoveryTest"),
    ("同一个提醒反复发给管理员", "notice/NoticeMapper.java", "n.is_read = 0 AND n.text = #{text}", "n.id < 0 AND n.text = #{text}", "RecoveryTest"),
    ("整批结束的通知不防重复", BATCH, " AND notified_round < #{round}", "", "BatchTest"),
    ("会自动重试的也算整批结束", BATCH, " OR (t.status = 'FAILED' AND a.fail_reason IS NULL)", "", "BatchTest"),
    ("重跑失败的不算新一轮", "batch/BatchService.java", "            batches.nextRound(id);\n", "", "BatchTest"),
    ("失败的任务也参加排名", "batch/BatchService.java", "r.status().equals(Task.SUCCESS) && ", "", "BatchTest"),
    ("指标不全的也参加排名", "batch/Ranking.java", ".filter(e -> e.getValue().keySet().containsAll(directions.keySet()))", "", "BatchTest"),
    # 自动搜索
    ("加新任务前不重新数", FILLER, "        int room = room(search, config, c);\n        int number", "        int room = groups.size();\n        int number", "SearchTest"),
    ("取消以后还加新任务", FILLER, "if (!search.status().equals(Task.RUNNING)) {", "if (false) {", "SearchTest"),
    ("还没判断原因的失败不算在跑", SEARCH, " OR (t.status = 'FAILED' AND a.fail_reason IS NULL)), 0) AS active", "), 0) AS active", "SearchTest"),
    ("跳过的也算跑过", SEARCH, "SUM(t.status <> 'SKIPPED')", "COUNT(*)", "SearchTest"),
    ("全部失败也不停", FILLER, "c.success() == 0 && c.failed() >= GIVE_UP_FAILURES", "false", "SearchTest"),
    ("搜索没结束就算整批结束", BATCH, "\n                       + COALESCE(MAX(h.status = 'RUNNING'), 0)", "", "SearchTest"),
    ("跑完了也算提前停止", TASK, "status = IF(#{exitCode} = 0, 'SUCCESS', IF(cancel_requested = 1, 'CANCELLED',\n                                     IF(prune_requested = 1, 'PRUNED', 'FAILED'))),",
     "status = IF(prune_requested = 1, 'PRUNED', IF(#{exitCode} = 0, 'SUCCESS', IF(cancel_requested = 1, 'CANCELLED', 'FAILED'))),", "SearchTest"),
    ("提前停止的被收回后又排队", TASK, "IF(cancel_requested = 1, 'CANCELLED', IF(prune_requested = 1, 'PRUNED',\n                                     IF(auto_retries < #{maxRetries}, 'WAITING', 'FAILED')))",
     "IF(cancel_requested = 1, 'CANCELLED', IF(auto_retries < #{maxRetries}, 'WAITING', 'FAILED'))", "SearchTest"),
    ("指标存不进去就不让续租", WORKER, "            log.warn(\"任务 {} 的中间指标没有存成，等执行机重发\", taskId, e);\n            return null;", "            throw e;", "SearchTest"),
    ("落后的比较方向反了", "search/EarlyStop.java", "maximize ? best < median(peers) : best > median(peers)", "maximize ? best > median(peers) : best < median(peers)", "EarlyStopTest"),
    # 数据处理流水线
    ("重复的消息又往前走一步", RUN, "WHERE id = #{id} AND step = #{step} AND status = #{from}", "WHERE id = #{id} AND #{step} > 0 AND #{from} IS NOT NULL", "PipelineTest"),
    ("取消后还能往前走", RUN, " AND step = #{step} AND status = #{from}", " AND step = #{step} AND #{from} IS NOT NULL", "PipelineTest"),
    ("必须去掉的可以不去掉", PIPELINE, "item.path(\"required\").asBoolean() && ", "false && ", "PipelineTest"),
    ("不看是不是本人的", PIPELINE, "r == null || (!caller.admin() && r.userId() != caller.id())", "r == null", "PipelineTest"),
    ("取消处理时不取消任务", PIPELINE, "        runs.cancelTasks(id);\n", "", "PipelineTest"),
    ("同一步可以确认两次", PIPELINE, "if (runs.move(id, req.step(), CONFIRMING, RUNNING, 1) == 0) {", "if (runs.move(id, req.step(), CONFIRMING, RUNNING, 1) < 0) {", "PipelineTest"),
    ("处理数据也占显卡名额", WORKER, "boolean cpu = freeCpu > 0 && tasks.cpuTaskWaiting();", "boolean cpu = false;", "PipelineTest"),
    # 实验记录
    ("不检查数据版本在不在", "script/ScriptParams.java", "value.isTextual() && datasets.findByLabel(value.asText()) != null ? null", "true ? null", "ExperimentTest"),
    ("命令里不写数据的哈希", "script/ScriptParams.java", "digest ? d.digest() : d.path()", "d.path()", "ExperimentTest"),
    ("代码存不进去就拒收结果", "experiment/CodeStore.java", "            log.warn(\"代码没有存成\", e);\n            return null;", "            throw new IllegalStateException(e);", "CodeStoreTest"),
    ("对比时不看确认时去掉的文件", "experiment/ExperimentService.java", "if (!removed.equals(removedNow)) {", "if (false) {", "ExperimentTest"),
    ("对比时不看代码", "experiment/ExperimentService.java", "        compareCode(diff, \"训练\", hash(a), hash(b));\n", "", "ExperimentTest"),
]
DB = "connectionTimeZone=%2B08:00&forceConnectionTimeZoneToSession=true"


def main():
    secret = dict(x.split("=", 1) for x in (ROOT / "run" / ".env").read_text().split())
    env = {**os.environ, "DB_PASSWORD": secret["DB_PASSWORD"], "DB_URL": f"jdbc:mysql://127.0.0.1:3306/gpu_task_test?{DB}",
           "MQ_URL": "amqp://127.0.0.1:5672/test", "REDIS_URL": "redis://127.0.0.1:6379/1", "TASK_LLM_KEY": "",
           "SUGGEST_COMMAND": f"{os.environ.get('TASK_PYTHON', 'python3')},{ROOT}/search/suggest.py"}
    missed = 0
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp, "server")
        shutil.copytree(ROOT / "server", work)
        for name, file, old, new, test in MUTATIONS:
            if sys.argv[1:] and sys.argv[1] not in name:
                continue
            path = work / "src/main/java/com/jobprep/gputask" / file
            text = path.read_text(encoding="utf-8")
            assert text.count(old) == 1, f"{name}：代码变了，找不到要改的地方（{text.count(old)} 处）"
            path.write_text(text.replace(old, new), encoding="utf-8")
            r = subprocess.run(["mvn", "-q", "-o", "-Dstyle.color=never", "test", f"-Dtest={test}"], cwd=work, env=env, capture_output=True, text=True)
            path.write_text(text, encoding="utf-8")
            compiled = "COMPILATION ERROR" not in r.stdout
            failed = sorted(set(re.findall(r"Test\.([a-z]\w+)", "\n".join(x for x in r.stdout.splitlines() if x.startswith("[ERROR]")))))
            caught = compiled and bool(failed)          # 要有具体的测试失败，环境出错不算
            missed += not caught
            print(f"{'测试发现了' if caught else '没有发现！' if compiled else '编译失败！'}  {name}  {failed}", flush=True)
    raise SystemExit(missed)


if __name__ == "__main__":
    main()

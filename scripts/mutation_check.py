"""故意改坏关键代码，看测试会不会失败。测试还能通过，说明那段保护没有被测到。

先 scripts/serve.sh test，再 python scripts/mutation_check.py [只跑名字里有这段文字的] [--test 只跑用这几个测试检查的，逗号隔开]
要分几份同时跑，每一份设 PART=1/4，并用 TEST_DB、TEST_VHOST、TEST_REDIS 指定各自的库、vhost 和 Redis 编号，免得互相干扰。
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
PREEMPT, LOCK, BOARD = "worker/Preemptor.java", "common/JobLock.java", "worker/WorkerBoard.java"
LABEL, LABELS = "label/LabelService.java", "label/LabelMapper.java"
PREDICTOR, REPLICA, SCALER = "predict/Predictor.java", "predict/Replica.java", "predict/Autoscaler.java"
XML = "../../../../resources/mapper/TaskMapper.xml"
MUTATIONS = [
    ("领取时不检查状态", TASK, "WHERE id = #{id} AND status = 'WAITING'\n            \"\"\")\n    int claim(", "WHERE id = #{id}\n            \"\"\")\n    int claim(", "TaskFlowTest"),
    ("交结果时不检查第几次执行", TASK, "AND attempt = #{attempt} AND status = 'RUNNING'\n            \"\"\")\n    int finish(", "AND status = 'RUNNING'\n            \"\"\")\n    int finish(", "TaskFlowTest"),
    ("检查限额时不锁用户", "auth/AuthMapper.java", " FOR UPDATE SKIP LOCKED\")", "\")", "TaskFlowTest"),
    ("先查一次占卡数，再锁用户", WORKER, "        Integer maxGpu = wait", "        tasks.usedGpu(c.userId());\n        Integer maxGpu = wait", "TaskFlowTest"),
    ("正在替他领也去抢", WORKER, "if (!wait && !claiming.add(c.userId())) {", "if (!wait && !claiming.add(c.userId()) && false) {", "ClaimQueueTest"),
    ("没排上就去借卡", WORKER, "            if (candidates == null) {\n                return null;", "            if (candidates == null) {\n                break;", "ClaimQueueTest"),
    ("领完不放开这个人", WORKER, "                        claiming.remove(c.userId());\n", "", "ClaimQueueTest"),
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
    ("跑完了也算提前停止", TASK, "status = IF(#{exitCode} = 0, 'SUCCESS', IF(cancel_requested = 1, 'CANCELLED',\n                                     IF(prune_requested = 1, 'PRUNED', IF(preempt_at IS NOT NULL, 'WAITING', 'FAILED')))),",
     "status = IF(prune_requested = 1, 'PRUNED', IF(#{exitCode} = 0, 'SUCCESS', IF(cancel_requested = 1, 'CANCELLED', IF(preempt_at IS NOT NULL, 'WAITING', 'FAILED')))),", "SearchTest"),
    ("提前停止的被收回后又排队", TASK, "IF(cancel_requested = 1, 'CANCELLED', IF(prune_requested = 1, 'PRUNED',\n                                     IF(preempt_at IS NOT NULL OR auto_retries < #{maxRetries}, 'WAITING', 'FAILED')))",
     "IF(cancel_requested = 1, 'CANCELLED', IF(preempt_at IS NOT NULL OR auto_retries < #{maxRetries}, 'WAITING', 'FAILED'))", "SearchTest"),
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
    # 借空卡和收回
    ("不能接着训练的也能借卡", XML, "              AND EXISTS (SELECT 1 FROM script s WHERE s.id = t.script_id AND s.resumable)\n", "", "BorrowTest"),
    ("只替排最前的任务收卡", PREEMPT, "for (Candidate task : blocked) {", "for (Candidate task : blocked.subList(0, 1)) {", "BorrowTest"),
    ("上一轮没收完又收一轮", PREEMPT, " || tasks.preempting() > 0", "", "BorrowTest"),
    ("把限额内的卡也收回", PREEMPT, " && left > 0", "", "PreemptorTest"),
    ("收了也不够还照收", PREEMPT, "if (have >= need && !picked.isEmpty()", "if (!picked.isEmpty()", "PreemptorTest"),
    ("刚提交就替它收卡", XML, "              AND (t.queued_at &lt; NOW(3) - INTERVAL #{waitSeconds} SECOND OR t.priority = 9)\n", "", "BorrowTest"),
    ("过了宽限期还给续租", TASK, "\n              AND (preempt_at IS NULL OR preempt_at > NOW(3) - INTERVAL #{overdueSeconds} SECOND)", "", "BorrowTest"),
    ("被收回后不留给原来的机器", TASK, "resume_until = IF(status = 'WAITING', NOW(3) + INTERVAL #{resumeSeconds} SECOND, NULL)", "resume_until = NULL", "BorrowTest"),
    ("被收回也算一次自动重试", TASK, "auto_retries + (preempt_at IS NULL)", "auto_retries + 1", "BorrowTest"),
    # 标注
    ("领一段时不检查有没有被领走", LABELS, "WHERE id = #{id} AND status = #{from}", "WHERE id = #{id} AND #{from} IS NOT NULL", "LabelTest"),
    ("能审核自己标的", LABELS, "\n              AND (#{status} = 'WAITING' OR labeler_id <> #{userId})", "", "LabelTest"),
    ("保存时不看版本号", LABELS, "AND status = 'LABELING' AND version = #{version}\n            \"\"\")\n    int save(", "AND status = 'LABELING' AND #{version} >= 0\n            \"\"\")\n    int save(", "LabelTest"),
    ("保存时不看在谁手里", LABELS, "WHERE id = #{id} AND holder_id = #{userId} AND status = 'LABELING' AND version = #{version}\n            \"\"\")\n    int submit(", "WHERE id = #{id} AND #{userId} > 0 AND status = 'LABELING' AND version = #{version}\n            \"\"\")\n    int submit(", "LabelTest"),
    ("没全部通过就发布", LABELS, " AND accepted = total", "", "LabelTest"),
    ("退回以后谁都能领", LABELS, ", prefer_until = NOW(3) + INTERVAL #{hours} HOUR", ", prefer_until = NOW(3) - INTERVAL #{hours} HOUR", "LabelTest"),
    ("取消时先改整体再改段", LABEL, "        labels.cancelClips(id);\n        if (labels.cancelJob(id) == 0) {", "        int changed = labels.cancelJob(id);\n        labels.cancelClips(id);\n        if (changed == 0) {", "LabelTest"),
    ("同时点两次领取就报错", LABEL, "            return detail(labels.heldBy(caller.id()));      // 同一个人", "            throw e;      // 同一个人", "LabelTest"),
    ("用默认的隔离级别", LABEL, "@Transactional(isolation = Isolation.READ_COMMITTED)\npublic class", "@Transactional(isolation = Isolation.REPEATABLE_READ)\npublic class", "LabelTest"),
    ("导出的消息重复就再发布一次", LABEL, "labels.done(job.id()) == 1", "labels.done(job.id()) >= 0", "LabelTest"),
    ("重发的保存当成冲突", LABEL, "            if (alreadySaved(caller, labels.clip(id), req)) {", "            if (false) {", "LabelTest"),
    # 点一下画框
    ("不在自己手里也能点模型", LABEL, "if (caller.id() != orZero(clip.holderId()) || !clip.status()", "if (!clip.status()", "LabelTest"),
    ("同一张图每次都重新算特征", REPLICA, "            if (known.containsKey(image)) {\n                if (ready", "            if (false) {\n                if (ready", "PredictorTest"),
    ("排队不限数量", REPLICA, "missing.size() >= settings.maxImages()", "false", "PredictorTest"),
    ("等的人走了还照样算", REPLICA, "w.clicks().removeIf(c -> c.box().isDone())", "w.clicks().removeIf(c -> false)", "PredictorTest"),
    ("画框的一直排在前面", REPLICA, "(missing.isEmpty() || !justDrew)", "true", "PredictorTest"),
    ("提前算的排在有人等的前面", REPLICA, "                if (!missing.isEmpty()) {\n                    var first", "                if (!missing.isEmpty() && ahead.isEmpty()) {\n                    var first", "PredictorTest"),
    ("特征丢了不重新算", REPLICA, "                again(c);\n", "                c.box().complete(null);\n", "PredictorTest"),
    ("模型坏了还一直问", REPLICA, "if (failures >= FAILURES) {", "if (false) {", "PredictorTest"),
    ("被拒绝的点击占着名额", PREDICTOR, "            finished(userId);\n            throw e;", "            throw e;", "PredictorTest"),
    ("不限制每人几个点击", PREDICTOR, "> settings.perUser()", "> 1000", "PredictorTest"),
    ("一个人连点也算忙不过来", PREDICTOR, "            throw ApiException.tooMany(\"上一次", "            metrics.refused.increment();\n            throw ApiException.tooMany(\"上一次", "PredictorTest"),
    ("加一份就几乎全部换地方", PREDICTOR, "replicas.stream().max(Comparator.comparingInt(r -> mix(mix(url.apply(r).hashCode()) ^ image.hashCode())))", "java.util.Optional.of(replicas.get(Math.floorMod(image.hashCode(), replicas.size())))", "PredictorTest"),
    # 推理服务加减
    ("最高优先级也要等", XML, " OR t.priority = 9)", ")", "BorrowTest"),
    ("闲下来马上就减", SCALER, "filter(n -> Boolean.TRUE.equals(redis.hasKey(key(n)))).max().orElse(0)", "filter(n -> Boolean.TRUE.equals(redis.delete(key(n)))).max().orElse(0)", "ReplicaTest"),
    ("两份平台一起加就多开", SCALER, '"port-" + port + "-after-" + last', '"port-" + port + "-after-" + UUID.randomUUID()', "ReplicaTest"),
    ("刚失败过也马上再开", SCALER, "last.failed() || ", "", "ReplicaTest"),
    ("还没加载完就用", SCALER, "using.contains(url) || Replica.healthy(http, url)", "true", "ReplicaTest"),
    ("要停的还在用", SCALER, 's.active() && s.status().equals("RUNNING")', 's.status().equals("RUNNING")', "ReplicaTest"),
    ("没人标也开着", SCALER, "labeling ? 1 : 0", "1", "AutoscalerTest"),
    ("没有队列接收也算发出去了", "event/OutboxRelay.java", "if (confirm.getReturned() != null) {", "if (false) {", "RecoveryTest"),
    # Redis 锁和缓存
    ("释放锁时不看是不是自己的", LOCK, "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end", "if true then return redis.call('DEL', KEYS[1]) end", "JobLockTest"),
    ("锁不会过期", LOCK, "setIfAbsent(key(name), token, ttl)", "setIfAbsent(key(name), token)", "JobLockTest"),
    ("缓存过期时所有请求都去查库", BOARD, "if (c != null && !mine) {", "if (false) {", "WorkerBoardTest"),
    ("管理员改了也不删缓存", BOARD, "                redis.delete(KEY);", "                redis.hasKey(KEY);", "WorkerBoardTest"),
    ("Redis 坏了页面就报错", BOARD, "            log.warn(\"执行机列表的缓存不可用，直接查库：{}\", e.getMessage());\n            return workers.list();", "            throw new IllegalStateException(e);", "WorkerBoardTest"),
]
DB = "connectionTimeZone=%2B08:00&forceConnectionTimeZoneToSession=true"


def main():
    secret = dict(x.split("=", 1) for x in (ROOT / "run" / ".env").read_text().split())
    env = {**os.environ, "DB_PASSWORD": secret["DB_PASSWORD"], "DB_URL": f"jdbc:mysql://127.0.0.1:3306/{os.environ.get('TEST_DB', 'gpu_task_test')}?{DB}",
           "MQ_URL": "amqp://127.0.0.1:5672/" + os.environ.get("TEST_VHOST", "test"),
           "REDIS_URL": "redis://127.0.0.1:6379/" + os.environ.get("TEST_REDIS", "1"), "TASK_LLM_KEY": "",
           "SUGGEST_COMMAND": f"{os.environ.get('TASK_PYTHON', 'python3')},{ROOT}/search/suggest.py"}
    missed = 0
    part, parts = map(int, os.environ.get("PART", "1/1").split("/"))
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp, "server")
        shutil.copytree(ROOT / "server", work)
        only = sys.argv[2] if sys.argv[1:2] == ["--test"] else None
        chosen = [m for m in MUTATIONS if (m[4] in only.split(",") if only else all(word in m[0] for word in sys.argv[1:2]))]
        for name, file, old, new, test in chosen[part - 1::parts]:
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

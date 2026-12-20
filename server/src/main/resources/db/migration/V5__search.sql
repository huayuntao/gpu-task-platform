-- 第六步：自动搜索参数、每一轮的中间指标、提前停止

-- 一次搜索就是一批任务，只是任务不是一次提交完，而是根据前面的结果边跑边加。
-- 搜索的设置（范围、看哪个指标、资源上下限）放在 task_batch.params，提交后不变
CREATE TABLE search (
    batch_id   BIGINT       NOT NULL PRIMARY KEY,
    trials     INT          NOT NULL COMMENT '一共跑几组，跳过的不算；提前结束时会调小',
    status     VARCHAR(12)  NOT NULL DEFAULT 'RUNNING' COMMENT 'RUNNING / DONE / CANCELLED',
    note       VARCHAR(200) NULL COMMENT '为什么提前结束，或者为什么暂时没有加新任务',
    busy_until DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '有一份平台正在推荐下一组，别的先不用管',
    KEY idx_search_due (status, busy_until)
) DEFAULT CHARSET = utf8mb4;

-- 脚本每一轮写出的指标。同一轮重复上报就覆盖，所以执行机可以放心重发
CREATE TABLE task_point (
    task_id BIGINT NOT NULL,
    step    INT    NOT NULL,
    metrics JSON   NOT NULL,
    PRIMARY KEY (task_id, step)
) DEFAULT CHARSET = utf8mb4;

-- 任务多了两种结局：SKIPPED 资源超出范围，没有跑；PRUNED 明显落后，提前停了
ALTER TABLE task
    MODIFY COLUMN status VARCHAR(12) NOT NULL COMMENT 'WAITING / RUNNING / SUCCESS / FAILED / CANCELLED / SKIPPED / PRUNED',
    ADD COLUMN prune_requested TINYINT      NOT NULL DEFAULT 0 COMMENT '平台决定提前停止，等执行机停下来',
    ADD COLUMN note            VARCHAR(200) NULL COMMENT '为什么跳过或提前停止';

ALTER TABLE script
    ADD COLUMN estimate JSON NULL COMMENT '估算资源的命令，几十毫秒内输出 {"params_k": 12.3}，不训练、不用显卡';

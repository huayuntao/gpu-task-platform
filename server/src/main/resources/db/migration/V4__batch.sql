-- 第五步：一批任务（同一个脚本试多组参数）、结果指标

CREATE TABLE task_batch (
    id             BIGINT      NOT NULL AUTO_INCREMENT PRIMARY KEY,
    user_id        BIGINT      NOT NULL,
    submit_no      VARCHAR(64) NOT NULL COMMENT '提交编号，防止整批重复提交',
    script_id      BIGINT      NOT NULL,
    params         JSON        NOT NULL COMMENT '用户填的参数，值是数组就表示每个都要试',
    gpu_need       INT         NOT NULL,
    round          INT         NOT NULL DEFAULT 1 COMMENT '第几轮，重跑失败的任务就加 1',
    notified_round INT         NOT NULL DEFAULT 0 COMMENT '哪一轮的结束通知已经发过',
    created_at     DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    UNIQUE KEY uk_batch_submit (user_id, submit_no)
) DEFAULT CHARSET = utf8mb4;

-- 索引里不放 status：放了的话，“取消整批”先锁这个索引再锁任务行，“领取”先锁任务行再改这个索引，顺序相反会死锁
ALTER TABLE task
    ADD COLUMN batch_id BIGINT NULL COMMENT '属于哪一批，单独提交的为空',
    ADD KEY idx_task_batch (batch_id);

ALTER TABLE task_attempt
    ADD COLUMN metrics JSON NULL COMMENT '脚本写在 metrics.json 里的结果，比如 {"psnr": 31.2}';

ALTER TABLE script
    ADD COLUMN metrics JSON NULL COMMENT '哪些指标参与排名，max 越大越好，min 越小越好，比如 {"psnr": "max"}';

ALTER TABLE notification
    ADD COLUMN batch_id BIGINT NULL COMMENT '整批结束的通知';

-- 第二步：租约、限额、取消运行中的任务

ALTER TABLE task
    ADD COLUMN lease_until      DATETIME(3) NULL COMMENT '租约到期时间，执行机要在这之前续租',
    ADD COLUMN cancel_requested TINYINT     NOT NULL DEFAULT 0 COMMENT '已申请取消，等执行机停下来',
    ADD COLUMN next_run_at      DATETIME(3) NULL COMMENT '自动重试要等到这个时间之后',
    ADD COLUMN queued_at        DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '这一轮从什么时候开始排队，重跑会重新计时',
    ADD COLUMN auto_retries     INT         NOT NULL DEFAULT 0 COMMENT '已经自动重试几次',
    DROP KEY idx_task_claim,
    ADD KEY idx_task_claim (status, user_id, priority DESC, id),
    ADD KEY idx_task_lease (status, lease_until);

ALTER TABLE worker
    ADD COLUMN enabled TINYINT NOT NULL DEFAULT 1 COMMENT '停用后不再领新任务';

-- 第三步：消息、失败原因、通知

ALTER TABLE task_attempt
    ADD COLUMN fail_reason VARCHAR(30)  NULL,
    ADD COLUMN advice      VARCHAR(500) NULL,
    ADD COLUMN analyzed_by VARCHAR(10)  NULL COMMENT 'RULE 规则 / LLM 大模型 / SYSTEM 平台',
    ADD KEY idx_attempt_ended (ended_at);

-- 待发消息：和任务结果在同一个事务里写入，保证“结果存了，消息就一定会发”
CREATE TABLE outbox (
    id          BIGINT      NOT NULL AUTO_INCREMENT PRIMARY KEY,
    topic       VARCHAR(50) NOT NULL,
    payload     JSON        NOT NULL,
    tries       INT         NOT NULL DEFAULT 0,
    next_try_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    sent_at     DATETIME(3) NULL,
    created_at  DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    KEY idx_outbox_due (sent_at, next_try_at)
) DEFAULT CHARSET = utf8mb4;

-- 消息可能重复送达，处理过的记下来，第二次直接跳过
CREATE TABLE consumed_message (
    consumer   VARCHAR(30) NOT NULL,
    message_id BIGINT      NOT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (consumer, message_id)
) DEFAULT CHARSET = utf8mb4;

CREATE TABLE notification (
    id         BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
    user_id    BIGINT       NOT NULL,
    task_id    BIGINT       NOT NULL,
    text       VARCHAR(600) NOT NULL,
    is_read    TINYINT      NOT NULL DEFAULT 0,
    created_at DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    KEY idx_notification_user (user_id, is_read, id)
) DEFAULT CHARSET = utf8mb4;

-- 每 10 秒记一次平台的整体状况，排查故障时看趋势
CREATE TABLE metric_sample (
    at             DATETIME NOT NULL PRIMARY KEY,
    waiting        INT      NOT NULL,
    running        INT      NOT NULL,
    oldest_wait_s  INT      NOT NULL COMMENT '等得最久的任务等了多少秒',
    success_1m     INT      NOT NULL,
    failed_1m      INT      NOT NULL,
    workers_online INT      NOT NULL,
    outbox_pending INT      NOT NULL
) DEFAULT CHARSET = utf8mb4;

-- 谁在什么时候改了配置
CREATE TABLE change_log (
    id         BIGINT        NOT NULL AUTO_INCREMENT PRIMARY KEY,
    actor      VARCHAR(50)   NOT NULL,
    target     VARCHAR(120)  NOT NULL,
    old_value  VARCHAR(2000) NULL,
    new_value  VARCHAR(2000) NULL,
    created_at DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
) DEFAULT CHARSET = utf8mb4;

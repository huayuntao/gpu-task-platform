-- 第一步：提交 → 领取 → 执行 → 保存结果

CREATE TABLE app_user (
    id         BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
    name       VARCHAR(50)  NOT NULL,
    role       VARCHAR(10)  NOT NULL COMMENT 'MEMBER 成员 / ADMIN 管理员',
    token_hash CHAR(64)     NOT NULL COMMENT '令牌的 SHA-256，不存明文',
    max_gpu    INT          NOT NULL COMMENT '最多同时用几张卡',
    UNIQUE KEY uk_user_name (name),
    UNIQUE KEY uk_user_token (token_hash)
) DEFAULT CHARSET = utf8mb4;

CREATE TABLE worker (
    id           BIGINT      NOT NULL AUTO_INCREMENT PRIMARY KEY,
    name         VARCHAR(50) NOT NULL,
    token_hash   CHAR(64)    NOT NULL,
    gpu_total    INT         NOT NULL,
    last_seen_at DATETIME(3) NULL COMMENT '最后一次来领任务的时间',
    UNIQUE KEY uk_worker_name (name),
    UNIQUE KEY uk_worker_token (token_hash)
) DEFAULT CHARSET = utf8mb4;

-- 成员只能选管理员登记过的脚本，不能提交任意命令
CREATE TABLE script (
    id          BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
    name        VARCHAR(100) NOT NULL,
    description VARCHAR(200) NOT NULL DEFAULT '',
    command     JSON         NOT NULL COMMENT '命令数组，{参数名} 会被替换',
    params      JSON         NOT NULL COMMENT '每个参数的类型和范围',
    enabled     TINYINT(1)   NOT NULL DEFAULT 1,
    UNIQUE KEY uk_script_name (name)
) DEFAULT CHARSET = utf8mb4;

CREATE TABLE task (
    id          BIGINT      NOT NULL AUTO_INCREMENT PRIMARY KEY,
    user_id     BIGINT      NOT NULL,
    submit_no   VARCHAR(64) NOT NULL COMMENT '提交编号，由页面生成，防止重复提交',
    script_id   BIGINT      NOT NULL,
    params      JSON        NOT NULL,
    gpu_need    INT         NOT NULL,
    priority    INT         NOT NULL DEFAULT 0,
    status      VARCHAR(12) NOT NULL COMMENT 'WAITING / RUNNING / SUCCESS / FAILED / CANCELLED',
    attempt     INT         NOT NULL DEFAULT 0 COMMENT '第几次执行，每次领取加 1',
    worker_id   BIGINT      NULL,
    created_at  DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    started_at  DATETIME(3) NULL,
    finished_at DATETIME(3) NULL,
    UNIQUE KEY uk_task_submit (user_id, submit_no),
    KEY idx_task_claim (status, priority DESC, id),
    KEY idx_task_user_status (user_id, status)
) DEFAULT CHARSET = utf8mb4;

-- 每执行一次记一行，重跑不会覆盖上一次的记录
CREATE TABLE task_attempt (
    id         BIGINT      NOT NULL AUTO_INCREMENT PRIMARY KEY,
    task_id    BIGINT      NOT NULL,
    attempt    INT         NOT NULL,
    worker_id  BIGINT      NOT NULL,
    started_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    ended_at   DATETIME(3) NULL,
    exit_code  INT         NULL,
    log_tail   MEDIUMTEXT  NULL COMMENT '日志最后一段，完整日志留在执行机上',
    UNIQUE KEY uk_attempt (task_id, attempt)
) DEFAULT CHARSET = utf8mb4;

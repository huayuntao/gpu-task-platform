-- 第七步：数据处理流水线、等人确认、数据版本

-- 处理数据不用显卡，让它占着显卡的名额排队不合理
ALTER TABLE script
    ADD COLUMN gpu TINYINT NOT NULL DEFAULT 1 COMMENT '0 表示不用显卡，只在流水线里用';

-- 管理员登记的流水线
CREATE TABLE pipeline (
    id    BIGINT      NOT NULL AUTO_INCREMENT PRIMARY KEY,
    name  VARCHAR(50) NOT NULL,
    steps JSON        NOT NULL COMMENT '[{"script": "裁剪", "confirm": false}]，confirm 表示做完要等人确认',
    UNIQUE KEY uk_pipeline_name (name)
) DEFAULT CHARSET = utf8mb4;

-- 处理一份数据
CREATE TABLE pipeline_run (
    id         BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
    user_id    BIGINT       NOT NULL,
    submit_no  VARCHAR(64)  NOT NULL,
    name       VARCHAR(50)  NOT NULL COMMENT '数据叫什么，发布后是 名字 v1、v2',
    source     VARCHAR(100) NOT NULL COMMENT '原始数据目录，在执行机的 data/raw 下面',
    steps      JSON         NOT NULL COMMENT '开始时把每一步和参数都抄一份，之后改流水线不影响它',
    step       INT          NOT NULL DEFAULT 1 COMMENT '现在是第几步，从 1 开始',
    status     VARCHAR(12)  NOT NULL DEFAULT 'RUNNING' COMMENT 'RUNNING / CONFIRMING 等人确认 / DONE / CANCELLED',
    decisions  JSON         NOT NULL COMMENT '人确认时的选择：{"1": {"by": "谁", "at": "时间", "remove": ["文件"]}}',
    created_at DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    UNIQUE KEY uk_run_submit (user_id, submit_no)
) DEFAULT CHARSET = utf8mb4;

-- 每一步就是一个普通任务。唯一索引保证同一步不会有两个任务
ALTER TABLE task
    ADD COLUMN run_id   BIGINT NULL COMMENT '属于哪次数据处理',
    ADD COLUMN run_step INT    NULL,
    ADD COLUMN input    JSON   NULL COMMENT '执行机写成文件给脚本读，放命令行参数里太长的内容',
    ADD UNIQUE KEY uk_task_run_step (run_id, run_step);

ALTER TABLE task_attempt
    ADD COLUMN report MEDIUMTEXT NULL COMMENT '脚本写的 report.json，给人确认时看';

ALTER TABLE notification
    ADD COLUMN run_id BIGINT NULL COMMENT '数据处理的通知';

-- 发布出来的数据版本，只增加，不修改
CREATE TABLE dataset_version (
    id         BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
    name       VARCHAR(50)  NOT NULL,
    version    INT          NOT NULL,
    run_id     BIGINT       NOT NULL COMMENT '制作方法就是这次处理的每一步和参数',
    path       VARCHAR(200) NOT NULL COMMENT '在执行机的 data 下面',
    counts     JSON         NOT NULL COMMENT '一共多少、每一类多少',
    digest     CHAR(64)     NOT NULL COMMENT '文件清单的 SHA-256，训练前核对，数据被改过就不训练',
    created_at DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    UNIQUE KEY uk_dataset_version (name, version),
    UNIQUE KEY uk_dataset_run (run_id)
) DEFAULT CHARSET = utf8mb4;

-- 第八步：实验记录。参数、数据版本、指标前面都有了，再记下每次执行用的命令和代码，就能还原和对比

-- 同样的代码只存一份
CREATE TABLE code_version (
    hash       CHAR(64)    NOT NULL PRIMARY KEY COMMENT '内容的 SHA-256',
    files      MEDIUMTEXT  NOT NULL COMMENT '{"文件名": "内容"}',
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
) DEFAULT CHARSET = utf8mb4;

ALTER TABLE task_attempt
    ADD COLUMN command   JSON     NULL COMMENT '实际执行的命令，脚本的命令之后可能会改',
    ADD COLUMN code_hash CHAR(64) NULL COMMENT '启动时的代码，见 code_version';

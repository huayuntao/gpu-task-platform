package com.jobprep.gputask.script;

/**
 * 管理员登记的脚本。command 和 params 是 JSON 文本，格式见 {@link ScriptParams}。
 * metrics 是参与排名的指标；estimate 是估算资源的命令，可以为空；gpu 为 false 表示不用显卡，只在流水线里用。
 */
public record Script(Long id, String name, String description, String command, String params, String metrics, String estimate,
        Boolean gpu) {
}

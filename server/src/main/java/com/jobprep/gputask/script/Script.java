package com.jobprep.gputask.script;

/**
 * 管理员登记的脚本。command 和 params 是 JSON 文本，格式见 {@link ScriptParams}。
 * metrics 是参与排名的指标；estimate 是估算资源的命令，可以为空；gpu 为 false 表示不用显卡，只在流水线里用。
 * idleLimitS 是多少秒没有新输出就算卡住，0 表示不管。
 * resumable 表示脚本会定期存检查点、重跑时接着训练；只有这样的脚本能借别人空着的卡。
 */
public record Script(Long id, String name, String description, String command, String params, String metrics, String estimate,
        Boolean gpu, Integer idleLimitS, Boolean resumable) {
}

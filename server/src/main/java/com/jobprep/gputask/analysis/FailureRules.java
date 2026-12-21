package com.jobprep.gputask.analysis;

import java.util.List;
import java.util.regex.Pattern;

/**
 * 用规则判断失败原因。从日志最后一行往前找，第一条匹配上的就是原因：
 * 程序前面可能打印过超时之类的警告又恢复了，真正让它退出的错误通常在最后。
 */
public final class FailureRules {

    private record Rule(String reason, Pattern pattern, String advice, boolean retryable) {
    }

    static final String STUCK = "STUCK";

    private static final String KILLED_ADVICE = "进程被强制结束，多半是内存（不是显存）超限。减少数据加载进程或分批读数据。";

    private static final List<Rule> RULES = List.of(
            // 这一行是执行机停掉任务以后加在日志最后的
            new Rule(STUCK, Pattern.compile("^执行机：.*没有新的输出"), "训练一直没有新输出，被当作卡住停掉了。"
                    + "检查数据加载进程、多卡通信有没有互相等待；如果脚本本来就很久才输出一次，请管理员把时限调大。", true),
            rule("GPU_OOM", "CUDA out of memory|CUDA_OUT_OF_MEMORY|torch\\.(cuda\\.)?OutOfMemoryError",
                    "显存不够。调小批大小或模型，原样重跑还会失败。"),
            rule("GPU_INCOMPATIBLE", "no kernel image is available|is not compatible with the current PyTorch",
                    "这个环境的 PyTorch 不支持这张显卡，请管理员换一个 Python 环境。"),
            rule("COMMAND_NOT_FOUND", "命令启动失败", "启动命令不存在，请管理员检查脚本登记。"),
            rule("KILLED", "line \\d+:\\s+\\d+ Killed", KILLED_ADVICE),
            rule("FILE_NOT_FOUND", "FileNotFoundError|No such file or directory|NotADirectoryError",
                    "文件或目录不存在，检查路径。"),
            rule("MISSING_PACKAGE", "ModuleNotFoundError|ImportError", "缺少依赖包或版本不对，请管理员检查环境。"),
            rule("BAD_ARGS", "error: (unrecognized arguments|argument |the following arguments)",
                    "启动参数不对，检查脚本登记的参数。"),
            rule("DISK_FULL", "No space left on device|Disk quota exceeded", "磁盘满了，清理后再跑。"),
            rule("PERMISSION", "PermissionError|Permission denied", "没有访问权限，检查文件权限。"),
            rule("LOSS_NAN", "(?i)loss[^\\n]{0,20}\\bnan\\b", "损失变成了 nan，调小学习率或检查数据。"),
            new Rule("NETWORK", Pattern.compile("ConnectionError|ConnectionResetError|ConnectionRefusedError|ConnectTimeout"
                    + "|ReadTimeout|Connection (reset|refused|timed out)|Temporary failure in name resolution"
                    + "|Network is unreachable"), "网络暂时不通，平台会自动重试。", true),
            rule("CODE_ERROR", "^(SyntaxError|IndentationError|NameError|TypeError|AttributeError|KeyError|IndexError"
                    + "|ZeroDivisionError|AssertionError|UnboundLocalError)\\b", "代码报错，看日志最后几行修改代码。"));

    private FailureRules() {
    }

    private static Rule rule(String reason, String regex, String advice) {
        return new Rule(reason, Pattern.compile(regex), advice, false);
    }

    /** 认不出来返回 null。 */
    public static Diagnosis match(Integer exitCode, String log) {
        String[] lines = log == null ? new String[0] : log.split("\\R");
        for (int i = lines.length - 1; i >= 0; i--) {
            for (Rule r : RULES) {
                if (r.pattern().matcher(lines[i]).find()) {
                    return new Diagnosis(r.reason(), r.advice(), "RULE", r.retryable());
                }
            }
        }
        // 负数表示被信号结束，-9 通常是内存超限被系统杀掉
        if (exitCode != null && (exitCode == -9 || exitCode == 137)) {
            return new Diagnosis("KILLED", KILLED_ADVICE, "RULE", false);
        }
        return null;
    }
}

package com.jobprep.gputask.search;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.common.TaskSettings;
import org.springframework.stereotype.Component;

/**
 * 调用 search/suggest.py，由 Optuna 推荐下一组参数。
 *
 * 每次起一个子进程：已有的结果从标准输入给它，推荐的参数从标准输出拿回来，它自己什么都不保存。
 * 所以哪一份平台来调用都一样，崩溃了重新调用就行，不用多维护一个常驻服务；启动一次不到一秒，而一组训练要几分钟。
 */
@Component
public class Suggester {

    static final int TIMEOUT_SECONDS = 60;

    /** skipped 不为空表示资源超出范围，内容是原因。 */
    public record Group(JsonNode params, String skipped) {
    }

    private final ObjectMapper om;

    private final List<String> command;

    public Suggester(ObjectMapper om, TaskSettings settings) {
        this.om = om;
        this.command = settings.suggestCommand();
    }

    /** 没有一组能跑，说明找不到新的组合了。 */
    public List<Group> suggest(JsonNode request) {
        Process p = null;
        try {
            p = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT).start();
            Process started = p;
            // 放到另一个线程去读，这边才能在超时后把它结束掉
            CompletableFuture<byte[]> output = CompletableFuture.supplyAsync(() -> readAll(started));
            try (OutputStream in = p.getOutputStream()) {
                om.writeValue(in, request);
            }
            byte[] json = output.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (p.waitFor() != 0) {
                throw new IllegalStateException("推荐参数的脚本退出码是 " + p.exitValue());
            }
            return om.readValue(json, new TypeReference<>() { });
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
        catch (Exception e) {
            throw new IllegalStateException("推荐参数失败：" + e, e);
        }
        finally {
            if (p != null) {
                p.destroyForcibly();
            }
        }
    }

    private static byte[] readAll(Process p) {
        try {
            return p.getInputStream().readAllBytes();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}

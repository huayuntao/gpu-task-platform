package com.jobprep.gputask.analysis;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class FailureAnalysisTest {

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            1   | RuntimeError: CUDA out of memory. Tried to allocate 2 GiB                  | GPU_OOM           | false
            1   | CUDA error: no kernel image is available for execution on the device       | GPU_INCOMPATIBLE  | false
            127 | 命令启动失败：[Errno 2] No such file or directory                              | COMMAND_NOT_FOUND | false
            1   | FileNotFoundError: [Errno 2] No such file or directory: 'a.csv'            | FILE_NOT_FOUND    | false
            2   | train.py: error: unrecognized arguments: --foo                             | BAD_ARGS          | false
            1   | ModuleNotFoundError: No module named 'x'                                   | MISSING_PACKAGE   | false
            1   | OSError: [Errno 28] No space left on device                                | DISK_FULL         | false
            1   | requests.exceptions.ReadTimeout: read timed out                            | NETWORK           | true
            1   | KeyError: 'label'                                                          | CODE_ERROR        | false
            1   | run.sh: line 20:  1779 Killed                  python train.py              | KILLED            | false
            -9  | epoch 3                                                                    | KILLED            | false
            """)
    void knownFailures(int exitCode, String log, String reason, boolean retryable) {
        Diagnosis d = FailureRules.match(exitCode, "epoch 1\n" + log + "\n");
        assertThat(d.reason()).isEqualTo(reason);
        assertThat(d.retryable()).isEqualTo(retryable);
    }

    @Test
    void theLastErrorWins() {
        // 前面的网络超时已经恢复了，真正的原因是最后的显存不足
        Diagnosis d = FailureRules.match(1, "ReadTimeout, retrying\nepoch 1 ok\nRuntimeError: CUDA out of memory\n");
        assertThat(d.reason()).isEqualTo("GPU_OOM");
        assertThat(FailureRules.match(1, "something strange")).isNull();
        assertThat(FailureRules.match(1, null)).isNull();
    }

    private Diagnosis ask(int status, String content, AtomicReference<String> sent) throws Exception {
        ObjectMapper om = new ObjectMapper();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            sent.set(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] body = ("{\"choices\":[{\"message\":{\"content\":" + om.writeValueAsString(content) + "}}]}")
                    .getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(status, body.length);
            ex.getResponseBody().write(body);
            ex.close();
        });
        server.start();
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort();
            return new LlmAdvisor("test-key", url, "m", om).ask(1, "x".repeat(10_000) + "最后一行");
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void llmOnlyGivesAdviceAndFailsSafely() throws Exception {
        AtomicReference<String> sent = new AtomicReference<>();
        Diagnosis good = ask(200, "{\"reason\": \"数据列数不对\", \"advice\": \"检查第 3 列\"}", sent);
        assertThat(good.by()).isEqualTo("LLM");
        assertThat(good.advice()).contains("数据列数不对");
        assertThat(good.retryable()).isFalse();
        assertThat(sent.get()).contains("最后一行").hasSizeLessThan(6000);
        assertThat(ask(200, "我觉得是网络问题", sent).reason()).isEqualTo("UNKNOWN");
        assertThat(ask(500, "{}", sent).reason()).isEqualTo("UNKNOWN");
        assertThat(new LlmAdvisor("", "http://127.0.0.1:1", "m", new ObjectMapper()).ask(1, "x").reason()).isEqualTo("UNKNOWN");
    }
}

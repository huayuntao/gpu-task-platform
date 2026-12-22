package com.jobprep.gputask.common;

import java.nio.file.Path;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.auth.AuthMapper;
import com.jobprep.gputask.auth.Tokens;
import com.jobprep.gputask.pipeline.PipelineMapper;
import com.jobprep.gputask.script.ScriptMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/** 启动时从本机文件导入用户、执行机和脚本。第一步先用它代替管理页面。 */
@Component
public class SeedRunner implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(SeedRunner.class);

    /** 没单独设置的脚本，半小时没有新输出就算卡住。 */
    private static final int IDLE_LIMIT_S = 1800;

    private final String seedFile;

    private final ObjectMapper om;

    private final AuthMapper auth;

    private final ScriptMapper scripts;

    private final PipelineMapper pipelines;

    public SeedRunner(@Value("${gputask.seed-file}") String seedFile, ObjectMapper om, AuthMapper auth,
            ScriptMapper scripts, PipelineMapper pipelines) {
        this.seedFile = seedFile;
        this.om = om;
        this.auth = auth;
        this.scripts = scripts;
        this.pipelines = pipelines;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        if (seedFile.isBlank()) {
            return;
        }
        JsonNode seed = om.readTree(Path.of(seedFile).toFile());
        for (JsonNode u : seed.path("users")) {
            auth.saveUser(u.get("name").asText(), u.get("role").asText(), Tokens.sha256(u.get("token").asText()),
                    u.get("maxGpu").asInt());
        }
        for (JsonNode w : seed.path("workers")) {
            auth.saveWorker(w.get("name").asText(), Tokens.sha256(w.get("token").asText()), w.get("gpuTotal").asInt());
        }
        for (JsonNode s : seed.path("scripts")) {
            scripts.register(s.get("name").asText(), s.path("description").asText(), s.get("command").toString(),
                    s.get("params").toString(), s.has("metrics") ? s.get("metrics").toString() : "{}",
                    s.has("estimate") ? s.get("estimate").toString() : null, s.path("gpu").asBoolean(true),
                    s.path("idleLimitS").asInt(IDLE_LIMIT_S), s.path("resumable").asBoolean(false));
            if (s.path("hidden").asBoolean(false)) {
                scripts.hide(s.get("name").asText());
            }
        }
        for (JsonNode p : seed.path("pipelines")) {
            pipelines.register(p.get("name").asText(), p.get("steps").toString());
        }
        log.info("已导入 {} 个用户、{} 台执行机、{} 个脚本", seed.path("users").size(), seed.path("workers").size(),
                seed.path("scripts").size());
    }
}

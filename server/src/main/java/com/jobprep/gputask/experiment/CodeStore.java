package com.jobprep.gputask.experiment;

import java.util.Map;
import java.util.TreeMap;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.auth.Tokens;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** 每次执行用的代码。按内容的哈希存，跑一百次没改过的代码也只有一份。 */
@Component
public class CodeStore {

    @Mapper
    interface CodeMapper {

        @Insert("INSERT IGNORE INTO code_version (hash, files) VALUES (#{hash}, #{files})")
        void save(@Param("hash") String hash, @Param("files") String files);

        @Select("SELECT files FROM code_version WHERE hash = #{hash}")
        String find(String hash);
    }

    private static final Logger log = LoggerFactory.getLogger(CodeStore.class);

    private static final int MAX_CHARS = 1_000_000;

    private final CodeMapper codes;

    private final ObjectMapper om;

    public CodeStore(CodeMapper codes, ObjectMapper om) {
        this.codes = codes;
        this.om = om;
    }

    /** 返回哈希。存不进去只记日志、返回空：少一条记录，好过丢掉跑完的结果。 */
    public String save(Map<String, String> files) {
        if (files == null || files.isEmpty()) {
            return null;
        }
        try {
            String text = om.writeValueAsString(new TreeMap<>(files));      // 排好序，同样的内容哈希才会相同
            if (text.length() > MAX_CHARS) {
                return null;
            }
            String hash = Tokens.sha256(text);
            codes.save(hash, text);
            return hash;
        }
        catch (JsonProcessingException | RuntimeException e) {
            log.warn("代码没有存成", e);
            return null;
        }
    }

    public Map<String, String> read(String hash) {
        String text = hash == null ? null : codes.find(hash);
        try {
            return text == null ? Map.of() : om.readValue(text, new TypeReference<TreeMap<String, String>>() { });
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException("数据库里的 JSON 格式不正确", e);
        }
    }
}

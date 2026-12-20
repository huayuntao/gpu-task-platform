package com.jobprep.gputask.event;

import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;
import org.springframework.stereotype.Component;

/**
 * 待发消息表。
 * 如果保存结果后直接发消息：数据库提交了、程序却在发送前崩溃，消息就丢了；先发再提交，又可能发出不存在的结果。
 * 所以把消息也写进数据库，和结果一起提交，再由 {@link OutboxRelay} 慢慢发出去。
 */
@Component
public class Outbox {

    private final OutboxMapper mapper;

    private final ObjectMapper om;

    public Outbox(OutboxMapper mapper, ObjectMapper om) {
        this.mapper = mapper;
        this.om = om;
    }

    /** 要在业务事务里调用。 */
    public void add(String topic, Map<String, ?> payload) {
        try {
            mapper.insert(topic, om.writeValueAsString(payload));
        }
        catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    public record Message(Long id, String topic, String payload, Integer tries) {
    }

    @Mapper
    public interface OutboxMapper {

        @Insert("INSERT INTO outbox (topic, payload) VALUES (#{topic}, #{payload})")
        void insert(@Param("topic") String topic, @Param("payload") String payload);

        @Select("""
                SELECT id, topic, payload, tries FROM outbox
                WHERE sent_at IS NULL AND next_try_at <= NOW(3) ORDER BY next_try_at, id LIMIT #{limit}
                """)
        List<Message> due(int limit);

        /** 占住这条消息 10 秒：部署多份平台时，另一份不会同时发；没发成功，10 秒后自动再试。 */
        @Update("""
                UPDATE outbox SET tries = tries + 1, next_try_at = NOW(3) + INTERVAL 10 SECOND
                WHERE id = #{id} AND tries = #{tries} AND sent_at IS NULL
                """)
        int occupy(@Param("id") long id, @Param("tries") int tries);

        @Update("UPDATE outbox SET sent_at = NOW(3) WHERE id = #{id}")
        void markSent(long id);

        @Select("SELECT COUNT(*) FROM outbox WHERE sent_at IS NULL")
        int pending();

        @Delete("DELETE FROM outbox WHERE sent_at < NOW(3) - INTERVAL 7 DAY LIMIT 5000")
        int deleteOld();
    }
}

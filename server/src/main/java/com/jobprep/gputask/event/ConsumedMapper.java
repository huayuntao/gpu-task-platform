package com.jobprep.gputask.event;

import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

/** 处理过的消息。和处理结果在同一个事务里写入，重复的消息第二次插不进去，直接跳过。 */
@Mapper
public interface ConsumedMapper {

    /** 第一次处理返回 1，重复的返回 0。 */
    @Insert("INSERT IGNORE INTO consumed_message (consumer, message_id) VALUES (#{consumer}, #{messageId})")
    int firstTime(@Param("consumer") String consumer, @Param("messageId") long messageId);

    @Delete("DELETE FROM consumed_message WHERE created_at < NOW(3) - INTERVAL 30 DAY LIMIT 5000")
    int deleteOld();
}

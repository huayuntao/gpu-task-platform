package com.jobprep.gputask.experiment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobprep.gputask.experiment.CodeStore.CodeMapper;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

class CodeStoreTest {

    /** 抛异常会让整个“交结果”失败，跑完的训练就白跑了。 */
    @Test
    void databaseFailureDoesNotLoseTheResult() {
        CodeMapper broken = mock(CodeMapper.class);
        doThrow(new DataAccessResourceFailureException("数据库断了")).when(broken).save(any(), any());
        assertThat(new CodeStore(broken, new ObjectMapper()).save(Map.of("a.py", "x"))).isNull();
    }
}

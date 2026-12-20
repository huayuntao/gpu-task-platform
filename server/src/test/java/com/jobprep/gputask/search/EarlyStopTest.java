package com.jobprep.gputask.search;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.List;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

/** 和 Optuna 自带的 MedianPruner 对答案。用例由 search/tests/median_cases.py 生成，prune 是 Optuna 的判断。 */
class EarlyStopTest {

    record Case(boolean maximize, List<Double> mine, List<Double> peers, boolean prune) {
    }

    @Test
    void sameDecisionAsOptuna() throws IOException {
        List<Case> cases = new ObjectMapper().readValue(getClass().getResource("/median-cases.json"), new TypeReference<>() { });
        assertThat(cases).hasSize(200).extracting(Case::prune).contains(true, false);
        for (Case c : cases) {
            assertThat(EarlyStop.behind(c.mine().stream().sorted().toList(), c.peers().stream().sorted().toList(), c.maximize()))
                    .as(c.toString()).isEqualTo(c.prune());
        }
    }
}

package com.jobprep.gputask.predict;

import static com.jobprep.gputask.predict.Autoscaler.want;
import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** 现在要几份。加减的整个过程见 ReplicaTest。 */
class AutoscalerTest {

    @Test
    void followsHowLongImagesWait() {
        assertThat(want(false, 0, 0, 0, 3)).isZero();               // 没人标，一份也不要
        assertThat(want(true, 0, 0, 0, 3)).isEqualTo(1);            // 有人开始标
        assertThat(want(true, 10, 0, 2, 3)).isEqualTo(1);           // 很闲，可以退到一份
        assertThat(want(true, 100, 0, 2, 3)).isEqualTo(2);          // 不忙不闲，保持
        assertThat(want(true, 600, 0, 2, 3)).isEqualTo(3);          // 排队太久，加一份
        assertThat(want(true, 0, 1, 1, 3)).isEqualTo(2);            // 有人被拒绝，加一份
        assertThat(want(true, 900, 5, 3, 3)).isEqualTo(3);          // 到顶了
    }
}

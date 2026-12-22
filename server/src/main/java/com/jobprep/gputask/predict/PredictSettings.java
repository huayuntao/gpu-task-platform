package com.jobprep.gputask.predict;

import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * 预标注服务的参数，对应 application.yml 的 gputask.predict.*。数字来自实测（TITAN Xp）：算一张图的特征 77 毫秒，合批不省时间；
 * 画框 7 毫秒，16 个一起画 49 毫秒。
 *
 * @param urls      推理服务的地址，可以有几份；空着就是没开
 * @param timeoutMs 一次点击最多等多久
 * @param maxBatch  一次最多画几个框
 * @param maxImages 最多几张图排队等着算特征。加上中间穿插的画框，一张约 90 毫秒，排满 8 张、再算自己这张，约 0.8 秒；
 *                  排得更长就超过 1 秒了，不如直接说忙。部署几份平台就除以几
 * @param maxClicks 特征已经有了、等着画框的点击最多几个
 * @param perUser   每人同时最多几个点击
 * @param cache     推理服务能留多少张图的特征，和它的 --cache 一致
 * @param ahead     看第 n 张时，提前算后面几张；0 就是不提前算
 * @param maxReplicas 平台自己开的推理服务最多几份，见 {@link Autoscaler}；0 就是不自己开，只用 urls 里的
 * @param firstPort 自己开的从这个端口开始，每份加 1
 */
@ConfigurationProperties("gputask.predict")
public record PredictSettings(@DefaultValue({}) List<String> urls, @DefaultValue("3000") int timeoutMs, @DefaultValue("16") int maxBatch,
        @DefaultValue("8") int maxImages, @DefaultValue("200") int maxClicks, @DefaultValue("2") int perUser,
        @DefaultValue("300") int cache, @DefaultValue("3") int ahead, @DefaultValue("0") int maxReplicas,
        @DefaultValue("8091") int firstPort) {
}

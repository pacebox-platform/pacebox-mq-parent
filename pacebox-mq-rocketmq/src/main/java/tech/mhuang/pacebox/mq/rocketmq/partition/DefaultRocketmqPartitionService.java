package tech.mhuang.pacebox.mq.rocketmq.partition;

import tech.mhuang.pacebox.core.dict.BasicDict;
import tech.mhuang.pacebox.json.BaseJsonService;
import tech.mhuang.pacebox.mq.admin.external.BaseMqPartitionGeneratorService;
import tech.mhuang.pacebox.mq.consumer.bean.MqConsumerBean;

import java.util.List;

public class DefaultRocketmqPartitionService implements BaseMqPartitionGeneratorService {

    @Override
    public List<BasicDict> generator(MqConsumerBean consumerBean, BaseJsonService jsonConverter) {
        return BaseMqPartitionGeneratorService.super.generator(consumerBean, jsonConverter);
    }
}
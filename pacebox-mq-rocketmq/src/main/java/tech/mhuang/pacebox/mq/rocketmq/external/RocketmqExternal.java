package tech.mhuang.pacebox.mq.rocketmq.external;

import tech.mhuang.pacebox.json.BaseJsonService;
import tech.mhuang.pacebox.mq.admin.external.BaseMqConsumer;
import tech.mhuang.pacebox.mq.admin.external.BaseMqExternal;
import tech.mhuang.pacebox.mq.admin.external.BaseMqProducer;
import tech.mhuang.pacebox.mq.rocketmq.consumer.DefaultRocketmqConsumer;
import tech.mhuang.pacebox.mq.rocketmq.producer.DefaultRocketmqProducer;

public class RocketmqExternal implements BaseMqExternal {
    @Override
    public BaseMqProducer createProducer(String key, BaseJsonService jsonService) {
        return new DefaultRocketmqProducer(jsonService);
    }

    @Override
    public BaseMqConsumer createConsumer(String key, BaseJsonService jsonService) {
        return new DefaultRocketmqConsumer();
    }
}

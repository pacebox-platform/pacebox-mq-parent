package tech.mhuang.pacebox.mq.rabbitmq.external;

import tech.mhuang.pacebox.json.BaseJsonService;
import tech.mhuang.pacebox.mq.admin.external.BaseMqConsumer;
import tech.mhuang.pacebox.mq.admin.external.BaseMqExternal;
import tech.mhuang.pacebox.mq.admin.external.BaseMqProducer;
import tech.mhuang.pacebox.mq.rabbitmq.consumer.DefaultRabbitmqConsumer;
import tech.mhuang.pacebox.mq.rabbitmq.producer.DefaultRabbitmqProducer;

public class RabbitmqExternal implements BaseMqExternal {
    @Override
    public BaseMqProducer createProducer(String key, BaseJsonService jsonService) {
        return new DefaultRabbitmqProducer(jsonService);
    }

    @Override
    public BaseMqConsumer createConsumer(String key, BaseJsonService jsonService) {
        return new DefaultRabbitmqConsumer();
    }
}
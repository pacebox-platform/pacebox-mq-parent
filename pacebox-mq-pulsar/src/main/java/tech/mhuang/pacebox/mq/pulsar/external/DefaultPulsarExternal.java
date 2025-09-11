package tech.mhuang.pacebox.mq.pulsar.external;

import tech.mhuang.pacebox.json.BaseJsonService;
import tech.mhuang.pacebox.mq.admin.external.BaseMqConsumer;
import tech.mhuang.pacebox.mq.admin.external.BaseMqExternal;
import tech.mhuang.pacebox.mq.admin.external.BaseMqProducer;
import tech.mhuang.pacebox.mq.pulsar.consumer.DefaultPulsarConsumer;
import tech.mhuang.pacebox.mq.pulsar.producer.DefaultPulsarProducer;

public class DefaultPulsarExternal implements BaseMqExternal {
    @Override
    public BaseMqProducer createProducer(String key, BaseJsonService jsonService) {
        return new DefaultPulsarProducer(jsonService);
    }

    @Override
    public BaseMqConsumer createConsumer(String key, BaseJsonService jsonService) {
        return new DefaultPulsarConsumer();
    }
}

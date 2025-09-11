package tech.mhuang.pacebox.mq.kafka.external;

import tech.mhuang.pacebox.json.BaseJsonService;
import tech.mhuang.pacebox.mq.admin.external.BaseMqConsumer;
import tech.mhuang.pacebox.mq.admin.external.BaseMqExternal;
import tech.mhuang.pacebox.mq.admin.external.BaseMqProducer;
import tech.mhuang.pacebox.mq.kafka.consumer.DefaultKafkaConsumer;
import tech.mhuang.pacebox.mq.kafka.producer.DefaultKafkaProducer;

/**
 * kafka默认创建器
 *
 * @author mhuang
 * @since 1.0.0
 */
public class KafkaExternal implements BaseMqExternal {

    @Override
    public BaseMqConsumer createConsumer(String key, BaseJsonService jsonService) {
        return new DefaultKafkaConsumer();
    }

    @Override
    public BaseMqProducer createProducer(String key, BaseJsonService jsonService) {
        return new DefaultKafkaProducer<>();
    }
}

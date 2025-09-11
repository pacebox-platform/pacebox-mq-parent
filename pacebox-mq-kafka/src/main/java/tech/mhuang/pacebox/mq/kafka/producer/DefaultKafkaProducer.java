package tech.mhuang.pacebox.mq.kafka.producer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import tech.mhuang.pacebox.core.check.CheckAssert;
import tech.mhuang.pacebox.core.exception.BusinessException;
import tech.mhuang.pacebox.core.observer.AbstractObServer;
import tech.mhuang.pacebox.mq.admin.event.MqEvent;
import tech.mhuang.pacebox.mq.admin.external.BaseMqProducer;
import tech.mhuang.pacebox.mq.global.constans.MqGlobal;
import tech.mhuang.pacebox.mq.kafka.global.KafkaGlobal;
import tech.mhuang.pacebox.mq.producer.bean.BaseMqSendResponseCallback;
import tech.mhuang.pacebox.mq.producer.bean.MqSendRequestMessage;
import tech.mhuang.pacebox.mq.producer.bean.MqSendResponseMessage;
import tech.mhuang.pacebox.mq.producer.bean.MqSendResponseSyncMessage;

import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

/**
 * kafka生产者
 *
 * @author mhuang
 * @since 1.0.0
 */
public class DefaultKafkaProducer<K, V> extends AbstractObServer<Map> implements BaseMqProducer<K, V, Map> {

    private Properties prop;
    private Producer<K, V> producer;

    @Override
    protected void execute() {
        if (MqEvent.CREATE.equals(super.data.getOrDefault(MqGlobal.ACTION, MqEvent.CREATE))) {
            Object serverAddr = super.data.getOrDefault(MqGlobal.SERVERS, KafkaGlobal.DEFAULT_SERVERS);
            Object partitionClass = super.data.getOrDefault(ProducerConfig.PARTITIONER_CLASS_CONFIG, KafkaGlobal.FIELD_PRODUCER_PARTITIONER_CLASS_FEFAULT);
            Object acks = super.data.getOrDefault(ProducerConfig.ACKS_CONFIG, KafkaGlobal.FIELD_PRODUCER_ACKS_DEFAULT);
            Object retries = super.data.getOrDefault(ProducerConfig.RETRIES_CONFIG, KafkaGlobal.FIELD_PRODUCER_RETRIES_DEFAULT);
            Object bufferMemory = super.data.getOrDefault(ProducerConfig.BUFFER_MEMORY_CONFIG, KafkaGlobal.FIELD_PRODUCER_BUFFER_MEMORY_DEFAULT);
            Object lingerMs = super.data.getOrDefault(ProducerConfig.LINGER_MS_CONFIG, KafkaGlobal.FIELD_PRODUCER_LINGERMS_DEFAULT);
            Object batchSize = super.data.getOrDefault(ProducerConfig.BATCH_SIZE_CONFIG, KafkaGlobal.FIELD_PRODUCER_BATCH_SIZE_DEFAULT);
            Object keySerializerClassConfig = super.data.getOrDefault(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, KafkaGlobal.FIELD_KEY_SERIALIZER_DEFAULT);
            Object valueSerializerClassConfig = super.data.getOrDefault(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaGlobal.FIELD_VALUE_SERIALIZERDEFAULT);
            prop = new Properties();
            prop.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddr);
            prop.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, partitionClass);
            prop.put(ProducerConfig.ACKS_CONFIG, acks);
            prop.put(ProducerConfig.RETRIES_CONFIG, retries);
            prop.put(ProducerConfig.LINGER_MS_CONFIG, lingerMs);
            prop.put(ProducerConfig.BUFFER_MEMORY_CONFIG, bufferMemory);
            prop.put(ProducerConfig.BATCH_SIZE_CONFIG, batchSize);
            prop.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, keySerializerClassConfig);
            prop.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, valueSerializerClassConfig);
            this.refresh();
        }
    }

    private void refresh() {
        this.producer = new KafkaProducer<>(prop);
    }

    @Override
    public void setProperty(String key, Object value) {
        prop.put(key, value);
        this.refresh();
    }

    @Override
    public void setProperty(Map<String, Object> map) {
        prop.putAll(map);
        this.refresh();
    }

    @Override
    public void stop() {
        if (this.producer != null) {
            this.producer.close();
        }
        this.producer = null;
        this.prop = null;
    }

    private MqSendResponseSyncMessage doSend(String topic, K key, V value) {
        MqSendResponseSyncMessage message = new MqSendResponseSyncMessage();
        Future<RecordMetadata> metadataFuture = producer.send(new ProducerRecord<>(topic, key, value));
        try {
            RecordMetadata metadata = metadataFuture.get();
            message.setTopic(metadata.topic());
            message.setOffset(metadata.offset());
            message.setPartition(metadata.partition());
            message.setTimestamp(metadata.timestamp());
        } catch (InterruptedException | ExecutionException e) {
            message.setError(new BusinessException(e));
        }
        return message;
    }

    private void doSend(String topic, K key, V value, BaseMqSendResponseCallback callback) {
        producer.send(new ProducerRecord<>(topic, key, value), (metadata, ex) -> {
            MqSendResponseMessage message = new MqSendResponseMessage();
            message.setTopic(metadata.topic());
            message.setOffset(metadata.offset());
            message.setPartition(metadata.partition());
            message.setTimestamp(metadata.timestamp());
            callback.onCompletion(message, new BusinessException(ex));
        });
    }

    @Override
    public MqSendResponseSyncMessage send(String topic, K key, V value) {
        CheckAssert.check(producer, "producer is null");
        CheckAssert.check(topic, "topic is null");
        CheckAssert.check(key, "key is null");
        CheckAssert.check(value, "value is null");
        return this.doSend(topic, key, value);
    }

    @Override
    public MqSendResponseSyncMessage send(MqSendRequestMessage message) {
        return this.send(message.getTopic(), (K) message.getTag(), (V) message.getBody());
    }

    @Override
    public void send(MqSendRequestMessage message, BaseMqSendResponseCallback callback) {
        this.send(message.getTopic(), (K) message.getTag(), (V) message.getBody(), callback);
    }

    @Override
    public void send(String topic, K key, V value, BaseMqSendResponseCallback callback) {
        CheckAssert.check(producer, "producer is null");
        CheckAssert.check(topic, "topic is null");
        CheckAssert.check(key, "key is null");
        CheckAssert.check(value, "value is null");
        this.doSend(topic, key, value, callback);
    }
}

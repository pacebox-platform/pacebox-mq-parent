package tech.mhuang.pacebox.mq.pulsar.producer;

import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import tech.mhuang.pacebox.core.exception.BusinessException;
import tech.mhuang.pacebox.json.BaseJsonService;
import tech.mhuang.pacebox.mq.admin.event.MqEvent;
import tech.mhuang.pacebox.mq.admin.external.BaseMqProducer;
import tech.mhuang.pacebox.mq.global.constans.MqGlobal;
import tech.mhuang.pacebox.mq.producer.bean.BaseMqSendResponseCallback;
import tech.mhuang.pacebox.mq.producer.bean.MqSendRequestMessage;
import tech.mhuang.pacebox.mq.producer.bean.MqSendResponseMessage;
import tech.mhuang.pacebox.mq.producer.bean.MqSendResponseSyncMessage;
import tech.mhuang.pacebox.mq.pulsar.global.EndPoint;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

public class DefaultPulsarProducer<K, V> extends EndPoint<Map> implements BaseMqProducer<K, V, Map> {

    private final BaseJsonService jsonService;

    public DefaultPulsarProducer(BaseJsonService jsonService) {
        this.jsonService = jsonService;
    }

    @Override
    public void setProperty(String key, Object value) {

    }

    @Override
    public void setProperty(Map<String, Object> map) {

    }

    @Override
    public void stop() {
        close();
    }

    @Override
    public MqSendResponseSyncMessage send(String topic, K key, V value) {
        MqSendResponseSyncMessage message = new MqSendResponseSyncMessage();
        message.setTopic(topic);
        try (Producer<String> producer = client.newProducer(Schema.STRING)
                .topic(topic)
                .create()) {
            MessageId messageId = producer.send(jsonService.toString(value));
            message.setMsgId(messageId.toString());
        } catch (PulsarClientException e) {
            message.setError(new BusinessException(e));
        }
        return message;
    }

    @Override
    public MqSendResponseSyncMessage send(MqSendRequestMessage sendMsg) {
        return send(sendMsg.getTopic(), (K) sendMsg.getKey(), (V) sendMsg.getBody());
    }

    @Override
    public void send(MqSendRequestMessage message, BaseMqSendResponseCallback callback) {
        send(message.getTopic(), (K) message.getKey(), (V) message.getBody(), callback);
    }

    @Override
    public void send(String topic, K key, V value, BaseMqSendResponseCallback callback) {
        CompletableFuture.runAsync(() -> {
            MqSendResponseMessage message = new MqSendResponseMessage();
            message.setTopic(topic);
            Throwable error = null;
            try (Producer<String> producer = client.newProducer(Schema.STRING)
                    .topic(topic)
                    .create()) {
                MessageId messageId = producer.send(jsonService.toString(value));
                message.setMsgId(messageId.toString());
            } catch (Exception e) {
                error = new BusinessException(e);
            }
            callback.onCompletion(message, error);
        });
    }

    @Override
    protected void execute() {
        if (MqEvent.CREATE.equals(super.data.getOrDefault(MqGlobal.ACTION, MqEvent.CREATE))) {
            load(data);
        }
    }
}

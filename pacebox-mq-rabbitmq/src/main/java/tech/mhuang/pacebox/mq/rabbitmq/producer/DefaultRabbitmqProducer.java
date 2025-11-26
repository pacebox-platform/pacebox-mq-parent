package tech.mhuang.pacebox.mq.rabbitmq.producer;

import tech.mhuang.pacebox.core.charset.CharsetType;
import tech.mhuang.pacebox.core.exception.BusinessException;
import tech.mhuang.pacebox.core.timer.SystemClock;
import tech.mhuang.pacebox.json.BaseJsonService;
import tech.mhuang.pacebox.mq.admin.event.MqEvent;
import tech.mhuang.pacebox.mq.admin.external.BaseMqProducer;
import tech.mhuang.pacebox.mq.global.constans.MqGlobal;
import tech.mhuang.pacebox.mq.producer.bean.BaseMqSendResponseCallback;
import tech.mhuang.pacebox.mq.producer.bean.MqSendRequestMessage;
import tech.mhuang.pacebox.mq.producer.bean.MqSendResponseMessage;
import tech.mhuang.pacebox.mq.producer.bean.MqSendResponseSyncMessage;
import tech.mhuang.pacebox.mq.rabbitmq.global.EndPoint;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

public class DefaultRabbitmqProducer<K, V> extends EndPoint<Map> implements BaseMqProducer<K, V, Map> {

    private final BaseJsonService jsonService;

    public DefaultRabbitmqProducer(BaseJsonService jsonService) {
        this.jsonService = jsonService;
    }

    @Override
    protected void execute() {
        if (MqEvent.CREATE.equals(super.data.getOrDefault(MqGlobal.ACTION, MqEvent.CREATE))) {
            load(String.valueOf(data.getOrDefault(MqGlobal.GROUP, MqGlobal.DEFAULT_GROUP)), data);
        }
    }

    @Override
    public void setProperty(String key, Object value) {
        this.map.put(key, value);
    }

    @Override
    public void setProperty(Map<String, Object> map) {
        this.map.putAll(map);
    }

    @Override
    public void stop() {
        this.close();
    }

    @Override
    public MqSendResponseSyncMessage send(String topic, K key, V value) {
        MqSendResponseSyncMessage message = new MqSendResponseSyncMessage();
        try {
            channel.confirmSelect();
            channel.basicPublish("", topic, null, jsonService.toString(value).getBytes(CharsetType.UTF_8));
            message.setTopic(topic);
            boolean b = channel.waitForConfirms();
            message.setOffset(b ? 1 : 0);
        } catch (Exception e) {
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
            Exception error = null;
            try {
                channel.confirmSelect();
                channel.basicPublish("", topic, null, jsonService.toString(value).getBytes(CharsetType.UTF_8));
                boolean b = channel.waitForConfirms();
                message.setOffset(b ? 1 : 0);
                message.setTopic(topic);
                message.setTimestamp(SystemClock.now());
            } catch (Exception e) {
                error = new BusinessException(e);
            }
            callback.onCompletion(message, error);
        });


    }
}

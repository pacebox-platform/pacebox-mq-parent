package tech.mhuang.pacebox.mq.rocketmq.producer;

import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.TransactionMQProducer;
import org.apache.rocketmq.common.message.Message;
import tech.mhuang.pacebox.core.charset.CharsetType;
import tech.mhuang.pacebox.core.exception.BusinessException;
import tech.mhuang.pacebox.core.observer.AbstractObServer;
import tech.mhuang.pacebox.json.BaseJsonService;
import tech.mhuang.pacebox.mq.admin.event.MqEvent;
import tech.mhuang.pacebox.mq.admin.external.BaseMqProducer;
import tech.mhuang.pacebox.mq.global.constans.MqGlobal;
import tech.mhuang.pacebox.mq.producer.bean.BaseMqSendResponseCallback;
import tech.mhuang.pacebox.mq.producer.bean.MqSendRequestMessage;
import tech.mhuang.pacebox.mq.producer.bean.MqSendResponseMessage;
import tech.mhuang.pacebox.mq.producer.bean.MqSendResponseSyncMessage;
import tech.mhuang.pacebox.mq.rocketmq.global.RocketmqGlobal;
import tech.mhuang.pacebox.mq.rocketmq.transaction.DefaultRocketmqTransactionListener;

import java.util.Map;

/**
 * rocketmq生产者
 *
 * @author mhuang
 * @since 1.0.0
 */
public class DefaultRocketmqProducer<K, V> extends AbstractObServer<Map> implements BaseMqProducer<K, V, Map> {

    private DefaultMQProducer producer;

    private final BaseJsonService jsonService;

    public DefaultRocketmqProducer(BaseJsonService jsonService) {
        this.jsonService = jsonService;
    }

    @Override
    protected void execute() {
        if (MqEvent.CREATE.equals(super.data.getOrDefault(MqGlobal.ACTION, MqEvent.CREATE))) {
            producer = new DefaultMQProducer(String.valueOf(data.getOrDefault(MqGlobal.GROUP, MqGlobal.DEFAULT_GROUP)));
            producer.setNamesrvAddr(String.valueOf(super.data.getOrDefault(MqGlobal.SERVERS, RocketmqGlobal.DEFAULT_SERVERS)));
            try {
                producer.start();
            } catch (MQClientException e) {
                throw new BusinessException(e);
            }
        }
    }

    @Override
    public void setProperty(String key, Object value) {

    }

    @Override
    public void setProperty(Map<String, Object> map) {

    }

    @Override
    public void stop() {
        if (producer != null) producer.shutdown();
    }

    @Override
    public MqSendResponseSyncMessage send(String topic, K key, V value) {
        MqSendResponseSyncMessage message = new MqSendResponseSyncMessage();
        message.setTopic(topic);
        Message sendMessage = new Message(topic, String.valueOf(key), jsonService.toString(value).getBytes(CharsetType.UTF_8));
        try {
            SendResult sendResult = producer.send(sendMessage);
            message.setMsgId(sendResult.getMsgId());
            message.setOffset(sendResult.getQueueOffset());
        } catch (Exception e) {
            message.setError(new BusinessException(e));
        }
        return message;
    }

    @Override
    public MqSendResponseSyncMessage send(MqSendRequestMessage sendMsg) {
        MqSendResponseSyncMessage message = new MqSendResponseSyncMessage();
        message.setTopic(sendMsg.getTopic());
        switch (sendMsg.getMsgType()) {
            case NORMAL -> {
                Message sendMessage = new Message(sendMsg.getTopic(), sendMsg.getTag(), sendMsg.getKey(), sendMsg.getBody().getBytes(CharsetType.UTF_8));
                try {
                    SendResult sendResult = producer.send(sendMessage);
                    message.setMsgId(sendResult.getMsgId());
                    message.setOffset(sendResult.getQueueOffset());
                } catch (Exception e) {
                    message.setError(new BusinessException(e));
                }
            }
            case FIFO -> {
                Message sendMessage = new Message(sendMsg.getTopic(), sendMsg.getTag(), sendMsg.getKey(), sendMsg.getBody().getBytes(CharsetType.UTF_8));
                try {
                    SendResult sendResult = producer.send(sendMessage, (mqs, msg, arg) -> new DefaultMessageQueueSelector().select(mqs, msg, arg), sendMsg.getArg());
                    message.setMsgId(sendResult.getMsgId());
                    message.setOffset(sendResult.getQueueOffset());
                } catch (Exception e) {
                    message.setError(new BusinessException(e));
                }
            }
            case DELAY -> {
                Message sendMessage = new Message(sendMsg.getTopic(), sendMsg.getTag(), sendMsg.getKey(), sendMsg.getBody().getBytes(CharsetType.UTF_8));
                sendMessage.setDelayTimeMs(sendMsg.getTimestamp());
                try {
                    SendResult sendResult = producer.send(sendMessage);
                    message.setMsgId(sendResult.getMsgId());
                    message.setOffset(sendResult.getQueueOffset());
                } catch (Exception e) {
                    message.setError(new BusinessException(e));
                }
            }
            case TRANS -> {
                TransactionMQProducer producerTrans = new TransactionMQProducer(String.valueOf(data.getOrDefault(MqGlobal.GROUP, MqGlobal.DEFAULT_GROUP)));
                producerTrans.setNamesrvAddr(String.valueOf(super.data.getOrDefault(MqGlobal.SERVERS, RocketmqGlobal.DEFAULT_SERVERS)));
                producerTrans.setTransactionListener(new DefaultRocketmqTransactionListener(sendMsg.getTransactionListener()));
                try {
                    producerTrans.start();
                } catch (MQClientException e) {
                    throw new RuntimeException(e);
                }
                Message sendMessage = new Message(sendMsg.getTopic(), sendMsg.getTag(), sendMsg.getKey(), sendMsg.getBody().getBytes(CharsetType.UTF_8));
                try {
                    SendResult sendResult = producerTrans.send(sendMessage);
                    message.setMsgId(sendResult.getMsgId());
                    message.setOffset(sendResult.getQueueOffset());
                } catch (Exception e) {
                    message.setError(new BusinessException(e));
                } finally {
                    producerTrans.shutdown();
                }
            }
        }
        return message;
    }

    @Override
    public void send(MqSendRequestMessage message, BaseMqSendResponseCallback callback) {
        doSend(message, callback);
    }

    @Override
    public void send(String topic, K key, V value, BaseMqSendResponseCallback callback) {
        MqSendResponseMessage message = new MqSendResponseMessage();
        message.setTopic(topic);
        Message sendMessage = new Message(topic, String.valueOf(key), jsonService.toString(value).getBytes(CharsetType.UTF_8));
        try {
            producer.send(sendMessage, new RocketmqSendCallback(message, callback));
        } catch (Exception e) {
            callback.onCompletion(message, e);
        }
    }

    private void doSend(MqSendRequestMessage sendMsg, BaseMqSendResponseCallback callback) {
        MqSendResponseMessage message = new MqSendResponseMessage();
        message.setTopic(sendMsg.getTopic());
        switch (sendMsg.getMsgType()) {
            case NORMAL -> {
                Message sendMessage = new Message(sendMsg.getTopic(), sendMsg.getTag(), sendMsg.getKey(), sendMsg.getBody().getBytes(CharsetType.UTF_8));
                try {
                    producer.send(sendMessage, new RocketmqSendCallback(message, callback));
                } catch (Exception e) {
                    callback.onCompletion(message, e);
                }
            }
            case FIFO -> {
                Message sendMessage = new Message(sendMsg.getTopic(), sendMsg.getTag(), sendMsg.getKey(), sendMsg.getBody().getBytes(CharsetType.UTF_8));
                try {
                    producer.send(sendMessage, (mqs, msg, arg) -> new DefaultMessageQueueSelector().select(mqs, msg, arg), sendMsg.getArg()
                            , new RocketmqSendCallback(message, callback));
                } catch (Exception e) {
                    callback.onCompletion(message, e);
                }
            }
            case DELAY -> {
                Message sendMessage = new Message(sendMsg.getTopic(), sendMsg.getTag(), sendMsg.getKey(), sendMsg.getBody().getBytes(CharsetType.UTF_8));
                sendMessage.setDelayTimeMs(sendMsg.getTimestamp());
                try {
                    producer.send(sendMessage, new RocketmqSendCallback(message, callback));
                } catch (Exception e) {
                    callback.onCompletion(message, e);
                }
            }
            case TRANS -> {
                TransactionMQProducer producerTrans = new TransactionMQProducer(String.valueOf(data.getOrDefault(MqGlobal.GROUP, MqGlobal.DEFAULT_GROUP)));
                producerTrans.setNamesrvAddr(String.valueOf(super.data.getOrDefault(MqGlobal.SERVERS, RocketmqGlobal.DEFAULT_SERVERS)));
                producerTrans.setTransactionListener(new DefaultRocketmqTransactionListener(sendMsg.getTransactionListener()));
                try {
                    producerTrans.start();
                } catch (MQClientException e) {
                    throw new RuntimeException(e);
                }
                Message sendMessage = new Message(sendMsg.getTopic(), sendMsg.getTag(), sendMsg.getKey(), sendMsg.getBody().getBytes(CharsetType.UTF_8));
                try {
                    producerTrans.send(sendMessage, new RocketmqSendCallback(message, callback));
                } catch (Exception e) {
                    callback.onCompletion(message, e);
                } finally {
                    producerTrans.shutdown();
                }
            }
        }
    }

    private record RocketmqSendCallback(MqSendResponseMessage message,
                                        BaseMqSendResponseCallback callback) implements SendCallback {

        @Override
        public void onSuccess(SendResult sendResult) {
            message.setMsgId(sendResult.getMsgId());
            message.setOffset(sendResult.getQueueOffset());
            callback.onCompletion(message, null);
        }

        @Override
        public void onException(Throwable e) {
            callback.onCompletion(message, e);
        }
    }
}

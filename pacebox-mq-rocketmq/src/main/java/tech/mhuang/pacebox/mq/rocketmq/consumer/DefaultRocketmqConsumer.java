package tech.mhuang.pacebox.mq.rocketmq.consumer;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyContext;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.hook.ConsumeMessageContext;
import org.apache.rocketmq.client.hook.ConsumeMessageHook;
import org.apache.rocketmq.common.message.MessageExt;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tech.mhuang.pacebox.core.charset.CharsetType;
import tech.mhuang.pacebox.core.dict.BasicDict;
import tech.mhuang.pacebox.core.exception.BusinessException;
import tech.mhuang.pacebox.core.observer.AbstractObServer;
import tech.mhuang.pacebox.core.reflect.BaseReflectInvoke;
import tech.mhuang.pacebox.core.reflect.DefaultReflectInvoke;
import tech.mhuang.pacebox.core.util.StringUtil;
import tech.mhuang.pacebox.mq.admin.event.MqEvent;
import tech.mhuang.pacebox.mq.admin.external.BaseMqConsumer;
import tech.mhuang.pacebox.mq.consumer.bean.MqConsumerBean;
import tech.mhuang.pacebox.mq.consumer.bean.MqConsumerCallbackBean;
import tech.mhuang.pacebox.mq.consumer.bean.MqReceiveBean;
import tech.mhuang.pacebox.mq.global.constans.MqGlobal;
import tech.mhuang.pacebox.mq.rocketmq.global.RocketmqGlobal;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

public class DefaultRocketmqConsumer extends AbstractObServer<BasicDict> implements BaseMqConsumer<BasicDict> {

    private static final Logger log = LoggerFactory.getLogger(DefaultRocketmqConsumer.class);
    private String topic;

    private Map<String, Object> consumerMap;

    private MqConsumerBean consumerBean;

    private final AtomicBoolean running = new AtomicBoolean(true);
    /**
     * 反射调用器
     */
    private BaseReflectInvoke invoke;


    private DefaultMQPushConsumer consumer;

    @Override
    public BaseMqConsumer<BasicDict> invoke(BaseReflectInvoke invoke) {
        this.invoke = invoke;
        return this;
    }

    @Override
    protected void execute() {
        switch (data.getOrDefault(MqGlobal.ACTION, MqEvent.CREATE)) {
            case MqEvent.DESTROY -> stop();
            case MqEvent.PAUSE -> {
                running.compareAndSet(true, false);
                consumer.suspend();
            }
            case MqEvent.PROCEED -> {
                running.compareAndSet(false, true);
                consumer.resume();
            }
            default -> {
                this.topic = data.get(MqGlobal.TOPIC, String.class);
                this.consumerBean = data.get("consumerBean");
                this.consumerMap = data.get("consumerMap", Map.class);
            }
        }
    }

    @Override
    public void stop() {
        if (consumer != null) consumer.shutdown();
    }

    @Override
    public void run() {
        start();
    }

    private void start() {
        log.info("start consumer properties:{}", consumerMap);
        invoke = invoke == null ? new DefaultReflectInvoke() : invoke;
        boolean isCallBackMethod = StringUtil.isNotEmpty(consumerBean.getInvokeCallback());
        consumer = new DefaultMQPushConsumer(String.valueOf(data.getOrDefault(MqGlobal.GROUP, MqGlobal.DEFAULT_GROUP)));
        consumer.setNamesrvAddr(String.valueOf(super.data.getOrDefault(MqGlobal.SERVERS, RocketmqGlobal.DEFAULT_SERVERS)));
        try {
            consumer.subscribe(topic, "*");
        } catch (MQClientException e) {
            throw new BusinessException(e);
        }
        consumer.registerConsumeMessageHook(new ConsumeMessageHook() {
            @Override
            public String hookName() {
                return topic + "-hook";
            }

            @Override
            public void consumeMessageBefore(ConsumeMessageContext context) {

            }

            @Override
            public void consumeMessageAfter(ConsumeMessageContext context) {
                if (isCallBackMethod) {
                    for (MessageExt msg : context.getMsgList()) {
                        MqConsumerCallbackBean callBackBean = new MqConsumerCallbackBean(topic, 0, msg.getQueueOffset(), null);
                        try {
                            invoke.getMethodToValue(consumerBean.getInvokeBeanName(), consumerBean.getInvokeCallback(), callBackBean);
                        } catch (Exception e) {
                            log.error("消费确认数据异常", e);
                        }
                    }
                }
            }
        });
        consumer.registerMessageListener((List<MessageExt> msgs, ConsumeConcurrentlyContext context) -> {
            for (MessageExt msg : msgs) {
                String message = new String(msg.getBody(), CharsetType.UTF_8);
                MqReceiveBean mqReceiveBean = new MqReceiveBean.Builder().topic(topic)
                        .msgId(msg.getMsgId())
                        .offset(msg.getQueueOffset())
                        .timestamp(msg.getStoreTimestamp())
                        .msg(message).builder();
                try {
                    invoke.getMethodToValue(consumerBean.getInvokeBeanName(), consumerBean.getInvokeMethodName(), mqReceiveBean);
                } catch (Exception e) {
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
            }
            // 标记该消息已经被成功消费
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });

        // 启动消费者实例
        try {
            consumer.start();
        } catch (MQClientException e) {
            throw new BusinessException(e);
        }
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public Map<String, Object> getConsumerMap() {
        return consumerMap;
    }

    public void setConsumerMap(Map<String, Object> consumerMap) {
        this.consumerMap = consumerMap;
    }

    public MqConsumerBean getConsumerBean() {
        return consumerBean;
    }

    public void setConsumerBean(MqConsumerBean consumerBean) {
        this.consumerBean = consumerBean;
    }

    public AtomicBoolean getRunning() {
        return running;
    }

    public BaseReflectInvoke getInvoke() {
        return invoke;
    }

    public void setInvoke(BaseReflectInvoke invoke) {
        this.invoke = invoke;
    }

    public DefaultMQPushConsumer getConsumer() {
        return consumer;
    }

    public void setConsumer(DefaultMQPushConsumer consumer) {
        this.consumer = consumer;
    }
}

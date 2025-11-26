package tech.mhuang.pacebox.mq.pulsar.consumer;

import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.PulsarClientException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tech.mhuang.pacebox.core.charset.CharsetType;
import tech.mhuang.pacebox.core.dict.BasicDict;
import tech.mhuang.pacebox.core.exception.BusinessException;
import tech.mhuang.pacebox.core.reflect.BaseReflectInvoke;
import tech.mhuang.pacebox.core.reflect.DefaultReflectInvoke;
import tech.mhuang.pacebox.core.util.StringUtil;
import tech.mhuang.pacebox.mq.admin.event.MqEvent;
import tech.mhuang.pacebox.mq.admin.external.BaseMqConsumer;
import tech.mhuang.pacebox.mq.consumer.bean.MqConsumerBean;
import tech.mhuang.pacebox.mq.consumer.bean.MqConsumerCallbackBean;
import tech.mhuang.pacebox.mq.consumer.bean.MqReceiveBean;
import tech.mhuang.pacebox.mq.global.constans.MqGlobal;
import tech.mhuang.pacebox.mq.pulsar.global.EndPoint;

import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

public class DefaultPulsarConsumer extends EndPoint<BasicDict> implements BaseMqConsumer<BasicDict> {

    private static final Logger log = LoggerFactory.getLogger(DefaultPulsarConsumer.class);
    private String topic;

    private String group;

    private Map<String, Object> consumerMap;

    private MqConsumerBean consumerBean;

    private final AtomicBoolean running = new AtomicBoolean(true);
    /**
     * 反射调用器
     */
    private BaseReflectInvoke invoke;

    private Consumer consumer;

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
            }
            case MqEvent.PROCEED -> {
                running.compareAndSet(false, true);
            }
            default -> {
                this.topic = data.get(MqGlobal.TOPIC, String.class);
                this.group = data.get(MqGlobal.GROUP, MqGlobal.DEFAULT_GROUP, String.class);
                this.consumerBean = data.get("consumerBean");
                this.consumerMap = data.get("consumerMap", Map.class);
            }
        }
    }

    @Override
    public void stop() {
        if (consumer != null) {
            try {
                consumer.close();
            } catch (PulsarClientException e) {
                throw new BusinessException(e);
            }
        }
        super.close();
    }

    @Override
    public void run() {
        load(consumerMap);
        start();
    }

    private void start() {
        log.info("start consumer properties:{}", consumerMap);
        invoke = invoke == null ? new DefaultReflectInvoke() : invoke;
        boolean isCallBackMethod = StringUtil.isNotEmpty(consumerBean.getInvokeCallback());
        try {
            consumer = client.newConsumer().topic(topic).subscriptionName(group).subscribe();
        } catch (PulsarClientException e) {
            throw new BusinessException(e);
        }
        while (true) {
            while (running.get()) {
                Message message = null;
                try {
                    message = consumer.receive();
                } catch (PulsarClientException e) {
                    throw new BusinessException(e);
                }
                MqReceiveBean mqReceiveBean = new MqReceiveBean.Builder().topic(topic).msgId(message.getMessageId().toString()).key(message.getKey()).msg(new String(message.getData(), CharsetType.UTF_8)).builder();
                try {
                    invoke.getMethodToValue(consumerBean.getInvokeBeanName(), consumerBean.getInvokeMethodName(), mqReceiveBean);
                } catch (Exception e) {
                    log.error("pulsar消息处理异常，请自行处理", message, e);
                }
                Exception ex = null;
                try {
                    consumer.acknowledge(message);
                } catch (PulsarClientException e) {
                    ex = e;
                    consumer.negativeAcknowledge(message);
                }
                if (isCallBackMethod) {
                    MqConsumerCallbackBean callBackBean = new MqConsumerCallbackBean(topic, 0, 0L, ex);
                    try {
                        invoke.getMethodToValue(consumerBean.getInvokeBeanName(), consumerBean.getInvokeCallback(), callBackBean);
                    } catch (Exception e) {
                        log.error("pulsar消费确认数据异常", e);
                    }
                }
            }
        }
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public String getGroup() {
        return group;
    }

    public void setGroup(String group) {
        this.group = group;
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

    public Consumer getConsumer() {
        return consumer;
    }

    public void setConsumer(Consumer consumer) {
        this.consumer = consumer;
    }
}

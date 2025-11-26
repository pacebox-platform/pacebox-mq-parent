package tech.mhuang.pacebox.mq.rabbitmq.consumer;

import com.rabbitmq.client.DeliverCallback;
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
import tech.mhuang.pacebox.mq.rabbitmq.global.EndPoint;

import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

public class DefaultRabbitmqConsumer extends EndPoint<BasicDict> implements BaseMqConsumer<BasicDict> {

    private static final Logger log = LoggerFactory.getLogger(DefaultRabbitmqConsumer.class);
    private String group;

    private String topic;

    private Map<String, Object> consumerMap;

    private MqConsumerBean consumerBean;

    private final AtomicBoolean running = new AtomicBoolean(true);
    /**
     * 反射调用器
     */
    private BaseReflectInvoke invoke;

    @Override
    protected void execute() {
        switch (data.getOrDefault(MqGlobal.ACTION, MqEvent.CREATE)) {
            case MqEvent.DESTROY -> stop();
            case MqEvent.PAUSE -> {
                running.compareAndSet(true, false);
                stop();
            }
            case MqEvent.PROCEED -> {
                running.compareAndSet(false, true);
                run();
            }
            default -> {
                this.group = data.get(MqGlobal.GROUP, MqGlobal.DEFAULT_GROUP, String.class);
                this.topic = data.get(MqGlobal.TOPIC, String.class);
                this.consumerBean = data.get("consumerBean");
                this.consumerMap = data.get("consumerMap", Map.class);
            }
        }
    }

    @Override
    public BaseMqConsumer<BasicDict> invoke(BaseReflectInvoke invoke) {
        this.invoke = invoke;
        return this;
    }

    @Override
    public void stop() {
        if (log.isDebugEnabled()) {
            log.debug("rabbitmq customer stop current topic:{} satisfied,params:{} ", topic, consumerMap);
        }
        this.close();
        running.compareAndSet(true, false);
        if (log.isDebugEnabled()) {
            log.debug("rabbitmq customer  stop current topic:{},groupId:{}", topic, consumerMap.get("group.id"));
        }
    }

    @Override
    public void run() {
        load(topic, consumerMap);
        start();
    }

    private void start() {
        try {
            log.info("start consumer properties:{}", consumerMap);
            invoke = invoke == null ? new DefaultReflectInvoke() : invoke;
            boolean isCallBackMethod = StringUtil.isNotEmpty(consumerBean.getInvokeCallback());
            DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                String message = new String(delivery.getBody(), CharsetType.UTF_8);
                MqReceiveBean mqReceiveBean = new MqReceiveBean.Builder().topic(topic).msg(message).builder();
                try {
                    invoke.getMethodToValue(consumerBean.getInvokeBeanName(), consumerBean.getInvokeMethodName(), mqReceiveBean);
                } catch (Exception e) {
                    log.error("rabbitmq消息处理异常，请自行处理", message, e);
                }

                Exception ex = null;
                try {
                    this.channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                } catch (Exception e) {
                    ex = e;
                }
                if (isCallBackMethod) {
                    MqConsumerCallbackBean callBackBean = new MqConsumerCallbackBean(topic, 0, 0L, ex);
                    try {
                        invoke.getMethodToValue(consumerBean.getInvokeBeanName(), consumerBean.getInvokeCallback(), callBackBean);
                    } catch (Exception e) {
                        log.error("消费确认数据异常", e);
                    }
                }
            };
            channel.basicConsume(topic, false, deliverCallback, consumerTag -> {
            });
        } catch (Exception e) {
            throw new BusinessException(e);
        }
    }


    public String getGroup() {
        return group;
    }

    public void setGroup(String group) {
        this.group = group;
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
}

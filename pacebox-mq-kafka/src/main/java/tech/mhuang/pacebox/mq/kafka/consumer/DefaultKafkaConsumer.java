package tech.mhuang.pacebox.mq.kafka.consumer;

import com.alibaba.fastjson2.JSONObject;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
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

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
public class DefaultKafkaConsumer extends  AbstractObServer<JSONObject> implements BaseMqConsumer<JSONObject> {

    @Setter
    private String topic;

    @Setter
    private List<TopicPartition> partition;

    @Setter
    private Map<String, Object> consumerMap;

    @Setter
    private MqConsumerBean consumerBean;

    @Setter
    private KafkaConsumer<Object, Object> consumer;

    private final AtomicBoolean running = new AtomicBoolean(true);

    /**
     * 反射调用器
     */
    private BaseReflectInvoke invoke;

    @Override
    public BaseMqConsumer invoke(BaseReflectInvoke invoke) {
        this.invoke = invoke;
        return this;
    }

    @Override
    public void stop() {
        if(log.isDebugEnabled()){
            log.debug("kafka customer stop current topic:{} satisfied,params:{} ", topic, consumerMap);
        }
        running.compareAndSet(true, false);
        if(log.isDebugEnabled()){
            log.debug("kafka customer  stop current topic:{},groupId:{}", topic, consumerMap.get("group.id"));
        }
    }

    @Override
    public void run() {
        start();
    }


    @Override
    protected void execute() {
        if (MqEvent.CREATE == data.getOrDefault(MqGlobal.ACTION, MqEvent.CREATE)) {
            this.topic = data.getString(MqGlobal.TOPIC);
            this.consumerBean = (MqConsumerBean) data.get("consumerBean");
            this.partition = (List<TopicPartition>) data.get(MqGlobal.PARTITION);
            this.consumerMap = data.getJSONObject("consumerMap");
        }
        if (MqEvent.DESTROY == data.get(MqGlobal.ACTION)) {
            stop();
        }
        if (MqEvent.PAUSE == data.get(MqGlobal.ACTION)) {
            running.compareAndSet(true, false);
        }
        if (MqEvent.PROCEED == data.get(MqGlobal.ACTION)) {
            running.compareAndSet(false, true);
            run();
        }
    }



    private void start() {
        try {
            log.info("start consumer properties:{}", consumerMap);
            consumer = new KafkaConsumer<>(consumerMap);
            consumer.assign(partition);

            //若消费者未指定则使用jdk反射方式
            if (invoke == null) {
                invoke = new DefaultReflectInvoke();
            }
            boolean isCallBackMethod = StringUtil.isNotEmpty(consumerBean.getInvokeCallback());

            while (running.get()) {

                ConsumerRecords<Object, Object> records = consumer.poll(Duration.ofSeconds(consumerBean.getPull()));

                records.forEach(record -> {
                    if(log.isDebugEnabled()){
                        log.debug("kafka反馈给系统的数据是:{}", record);
                    }
                    MqReceiveBean mqReceiveBean = new MqReceiveBean.Builder()
                            .topic(record.topic())
                            .key(record.key())
                            .partition(record.partition())
                            .offset(record.offset())
                            .timestamp(record.timestamp())
                            .msg(record.value()).builder();
                    try {
                        invoke.getMethodToValue(consumerBean.getInvokeBeanName(),
                                consumerBean.getInvokeMethodName(), mqReceiveBean);
                    } catch (Exception e) {
                        log.error("消费数据异常", e);
                    }
                });

                if (isCallBackMethod && !records.isEmpty()) {
                    consumer.commitAsync((offsets, ex) -> {
                        List<MqConsumerCallbackBean> listBean = new ArrayList<>(offsets.size());
                        offsets.forEach((partition, metadata) -> {
                            MqConsumerCallbackBean callBackBean = new MqConsumerCallbackBean(
                                    partition.topic(),
                                    partition.partition(),
                                    metadata.offset(),
                                    ex
                            );
                            listBean.add(callBackBean);
                        });
                        try {
                            invoke.getMethodToValue(
                                    consumerBean.getInvokeBeanName(),
                                    consumerBean.getInvokeCallback(),
                                    listBean
                            );
                        } catch (Exception e) {
                            log.error("消费确认数据异常", e);
                        }
                    });
                } else {
                    consumer.commitAsync();
                }
            }
        } catch (Exception e) {
            throw new BusinessException(e.getMessage(), e);
        } finally {
            //避免异常情况、若consumer 为空则是异常
            if (consumer != null) {
                consumer.commitAsync();
                consumer.close();
            }
            if(log.isDebugEnabled()){
                log.debug("kafka consumer {} closed", topic);
            }

        }
    }
}

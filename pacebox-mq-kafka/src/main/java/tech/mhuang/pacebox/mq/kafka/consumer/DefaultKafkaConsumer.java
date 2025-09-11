package tech.mhuang.pacebox.mq.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

public class DefaultKafkaConsumer extends AbstractObServer<BasicDict> implements BaseMqConsumer<BasicDict> {

    private static Logger log = LoggerFactory.getLogger(DefaultKafkaConsumer.class);
    private String topic;

    private List<TopicPartition> partition;

    private Map<String, Object> consumerMap;

    private MqConsumerBean consumerBean;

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
        if (log.isDebugEnabled()) {
            log.debug("kafka customer stop current topic:{} satisfied,params:{} ", topic, consumerMap);
        }
        running.compareAndSet(true, false);
        if (log.isDebugEnabled()) {
            log.debug("kafka customer  stop current topic:{},groupId:{}", topic, consumerMap.get("group.id"));
        }
    }

    @Override
    public void run() {
        start();
    }


    @Override
    protected void execute() {
        switch (data.getOrDefault(MqGlobal.ACTION, MqEvent.CREATE)) {
            case MqEvent.DESTROY -> stop();
            case MqEvent.PAUSE -> running.compareAndSet(true, false);
            case MqEvent.PROCEED -> {
                running.compareAndSet(false, true);
                run();
            }
            default -> {
                this.topic = data.get(MqGlobal.TOPIC, String.class);
                this.consumerBean = data.get("consumerBean");
                this.partition = data.get(MqGlobal.PARTITION);
                this.consumerMap = data.get("consumerMap", Map.class);
            }
        }
    }

    private void start() {
        try {
            log.info("start consumer properties:{}", consumerMap);
            consumer = new KafkaConsumer<>(consumerMap);
            consumer.assign(partition);
            //若消费者未指定则使用jdk反射方式
            if (invoke == null) invoke = new DefaultReflectInvoke();
            boolean isCallBackMethod = StringUtil.isNotEmpty(consumerBean.getInvokeCallback());
            while (true) {
                while (running.get()) {
                    ConsumerRecords<Object, Object> records = consumer.poll(Duration.ofSeconds(consumerBean.getPull()));
                    records.forEach(this::accept);
                    if (isCallBackMethod && !records.isEmpty()) consumer.commitAsync(this::onComplete);
                    else consumer.commitAsync();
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
            if (log.isDebugEnabled()) log.debug("kafka consumer {} closed", topic);
        }
    }

    private void onComplete(Map<TopicPartition, OffsetAndMetadata> offsets, Exception ex) {
        List<MqConsumerCallbackBean> listBean = new ArrayList<>(offsets.size());
        offsets.forEach((partition, metadata) -> {
            MqConsumerCallbackBean callBackBean = new MqConsumerCallbackBean(partition.topic(), partition.partition(), metadata.offset(), ex);
            listBean.add(callBackBean);
        });
        try {
            invoke.getMethodToValue(consumerBean.getInvokeBeanName(), consumerBean.getInvokeCallback(), listBean);
        } catch (Exception e) {
            log.error("消费确认数据异常", e);
        }
    }

    private void accept(ConsumerRecord<Object, Object> record) {
        if (log.isDebugEnabled()) {
            log.debug("kafka反馈给系统的数据是:{}", record);
        }
        MqReceiveBean mqReceiveBean = new MqReceiveBean.Builder().topic(record.topic()).key(record.key()).partition(record.partition()).offset(record.offset()).timestamp(record.timestamp()).msg(record.value()).builder();
        try {
            invoke.getMethodToValue(consumerBean.getInvokeBeanName(), consumerBean.getInvokeMethodName(), mqReceiveBean);
        } catch (Exception e) {
            log.error("消费数据异常", e);
        }
    }

    public static Logger getLog() {
        return log;
    }

    public static void setLog(Logger log) {
        DefaultKafkaConsumer.log = log;
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public List<TopicPartition> getPartition() {
        return partition;
    }

    public void setPartition(List<TopicPartition> partition) {
        this.partition = partition;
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

    public KafkaConsumer<Object, Object> getConsumer() {
        return consumer;
    }

    public void setConsumer(KafkaConsumer<Object, Object> consumer) {
        this.consumer = consumer;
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
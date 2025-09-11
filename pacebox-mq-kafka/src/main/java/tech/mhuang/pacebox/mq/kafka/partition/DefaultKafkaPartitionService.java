package tech.mhuang.pacebox.mq.kafka.partition;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import tech.mhuang.pacebox.core.dict.BasicDict;
import tech.mhuang.pacebox.core.util.CollectionUtil;
import tech.mhuang.pacebox.core.util.StringUtil;
import tech.mhuang.pacebox.json.BaseJsonService;
import tech.mhuang.pacebox.mq.admin.event.MqEvent;
import tech.mhuang.pacebox.mq.admin.external.BaseMqPartitionGeneratorService;
import tech.mhuang.pacebox.mq.consumer.bean.MqConsumerBean;
import tech.mhuang.pacebox.mq.global.constans.MqGlobal;
import tech.mhuang.pacebox.mq.kafka.global.KafkaGlobal;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class DefaultKafkaPartitionService implements BaseMqPartitionGeneratorService {

    @Override
    public List<BasicDict> generator(MqConsumerBean consumerBean, BaseJsonService jsonConverter) {
        List<BasicDict> result = new ArrayList();
        Map map = jsonConverter.toMap(consumerBean);
        String[] topics = StringUtil.split(consumerBean.getTopic(), ",");
        if (CollectionUtil.isNotEmpty(topics)) {
            for (String topic : topics) {
                initTopic(map, topic, consumerBean, result);
            }
        }
        return result;
    }

    private static void checkCopyProp(Map<String, Object> props) {
        props.putIfAbsent(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, KafkaGlobal.FIELD_KEY_DESERIALIZER_DEFAULT);
        props.putIfAbsent(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaGlobal.FIELD_VALUE_DESERIALIZERDEFAULT);
        CollectionUtil.modifyKey(props, MqGlobal.SERVERS, ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaGlobal.DEFAULT_SERVERS);
        CollectionUtil.removeKeys(props, MqGlobal.TOPIC, "invokeBeanName", "invokeMethodName", "enable");
    }

    /**
     * 根据主题初始化
     *
     * @param props        初始化的参数
     * @param topic        初始化的主题
     * @param consumerBean 初始化
     */
    private static void initTopic(Map<String, Object> props, String topic, MqConsumerBean consumerBean, List result) {
        checkCopyProp(props);
        checkCopyBean(consumerBean);
        KafkaConsumer consumer = new KafkaConsumer<>(props);
        List<PartitionInfo> partitionList = consumer.partitionsFor(topic);
        consumer.close();
        Integer threadPartitionNum = consumerBean.getThreadPartitionNum();
        List<TopicPartition> operaParttionList = new ArrayList<>();
        StringBuilder sb = new StringBuilder();
        int crtPartitionCount = partitionList.size();
        //如果设置的分片数大于当前的分片数
        if (threadPartitionNum == null || threadPartitionNum > crtPartitionCount) {
            //放入一个线程处理
            threadPartitionNum = crtPartitionCount;
        }
        for (int i = 0; i < crtPartitionCount; i++) {
            int partition = partitionList.get(i).partition();
            sb.append("|").append(partition);
            operaParttionList.add(new TopicPartition(topic, partition));
            //解决除数为0的情况下
            if (crtPartitionCount - 1 == i || i == 0 || (threadPartitionNum - 1) % i == 0) {
                Map<String, Object> cloneProps = new HashMap<>(props);
                List<TopicPartition> topicPartitionList = new ArrayList<>(operaParttionList);
                cloneProps.put("group.id", sb.insert(0, "-group-").insert(0, topic).toString());
                result.add(initPartition(cloneProps, topicPartitionList, topic, consumerBean));
                operaParttionList.clear();
                sb.setLength(0);
            }
        }
    }

    private static void checkCopyBean(MqConsumerBean consumerBean) {
        Long pull = consumerBean.getPull();
        if (pull == null) consumerBean.setPull(KafkaGlobal.FIELD_CONSUMER_PULL_LONG_DEFAULT);
    }

    private static BasicDict initPartition(Map<String, Object> props, List<TopicPartition> partitions, String topic, MqConsumerBean consumerBean) {
        BasicDict params = new BasicDict(8);
        params.put(MqGlobal.ACTION, MqEvent.CREATE);
        params.put(MqGlobal.PARTITION, partitions);
        params.put(MqGlobal.TOPIC, topic);
        params.put(MqGlobal.PARTITION_ID, props.get("group.id"));
        params.put("consumerMap", props);
        params.put("consumerBean", consumerBean);
        return params;
    }
}

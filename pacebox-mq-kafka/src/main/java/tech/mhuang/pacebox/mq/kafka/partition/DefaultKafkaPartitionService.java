package tech.mhuang.pacebox.mq.kafka.partition;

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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class DefaultKafkaPartitionService implements BaseMqPartitionGeneratorService {

    @Override
    public List<BasicDict> generator(MqConsumerBean consumerBean, BaseJsonService jsonConverter) {
        List result = new ArrayList();
        Map map = jsonConverter.toMap(consumerBean);
        String[] topics = StringUtil.split(consumerBean.getTopic(), ",");
        if (CollectionUtil.isNotEmpty(topics)) {
            for (String topic : topics) {
                initTopic(map, topic, consumerBean, result);
            }
        }
        return result;
    }


    /**
     * 根据主题初始化
     *
     * @param props        初始化的参数
     * @param topic        初始化的主题
     * @param consumerBean 初始化
     */
    private static void initTopic(Map<String, Object> props, String topic, MqConsumerBean consumerBean, List result) {
        KafkaConsumer consumer = new KafkaConsumer(props);
        List<PartitionInfo> partitionList = consumer.partitionsFor(topic);
        consumer.close();
        Integer threadPartionNum = consumerBean.getThreadPartitionNum();
        List<TopicPartition> operaParttionList = new ArrayList<>();
        StringBuilder sb = new StringBuilder();
        int crtParitionCount = partitionList.size();
        //如果设置的分片数大于当前的分片数
        if (threadPartionNum > crtParitionCount) {
            //放入一个线程处理
            threadPartionNum = crtParitionCount;
        }
        for (int i = 0; i < crtParitionCount; i++) {
            int partition = partitionList.get(i).partition();
            sb.append("|").append(partition);
            operaParttionList.add(new TopicPartition(topic, partition));
            //解决除数为0的情况下
            if (crtParitionCount - 1 == i || i == 0 || (threadPartionNum - 1) % i == 0) {
                Map<String, Object> cloneProps = new HashMap<>(props);
                List<TopicPartition> topicPartitionList = new ArrayList<>(operaParttionList);
                cloneProps.put("group.id", sb.insert(0, "-group-").insert(0, topic).toString());
                result.add(initPartition(cloneProps, topicPartitionList, topic, consumerBean));
                operaParttionList.clear();
                sb.setLength(0);
            }
        }
    }

    private static BasicDict initPartition(Map<String, Object> props, List<TopicPartition> partitions,
                                            String topic, MqConsumerBean consumerBean) {
        BasicDict params = new BasicDict(8);
        params.put(MqGlobal.ACTION, MqEvent.CREATE);
        params.put(MqGlobal.PARTITION, partitions);
        params.put(MqGlobal.TOPIC, topic);
        params.put("consumerMap", props);
        params.put("consumerBean", consumerBean);
        return params;
    }
}

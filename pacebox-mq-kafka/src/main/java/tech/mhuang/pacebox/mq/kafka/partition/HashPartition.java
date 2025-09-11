package tech.mhuang.pacebox.mq.kafka.partition;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Random;


/**
 * Hash分片
 *
 * @author mhuang
 * @since 1.0.0
 */
public class HashPartition implements Partitioner {

    private final Logger log = LoggerFactory.getLogger(HashPartition.class);
    private final Random random = new Random();

    @Override
    public void configure(Map<String, ?> configs) {

    }

    @Override
    public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
        //获取当前配置的分片数
        Integer partitions = cluster.partitionCountForTopic(topic);
        //随机获取分片
        return random.nextInt(partitions);
    }

    @Override
    public void close() {
        log.debug("partition closed...");
    }

}

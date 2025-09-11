package tech.mhuang.pacebox.mq.rocketmq.producer;

import org.apache.rocketmq.client.producer.MessageQueueSelector;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageQueue;
import tech.mhuang.pacebox.core.util.ObjectUtil;

import java.util.List;

public class DefaultMessageQueueSelector implements MessageQueueSelector {

    @Override
    public MessageQueue select(List<MessageQueue> mqs, Message msg, Object arg) {
        int index = ObjectUtil.toInteger(arg) % mqs.size();
        return mqs.get(index);
    }
}

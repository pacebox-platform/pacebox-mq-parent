package tech.mhuang.pacebox.mq.rocketmq.transaction;

import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.TransactionListener;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;
import tech.mhuang.pacebox.core.check.CheckAssert;
import tech.mhuang.pacebox.core.dict.BasicDict;
import tech.mhuang.pacebox.mq.admin.transaction.MqTransactionListener;
import tech.mhuang.pacebox.mq.admin.transaction.TransactionMessage;

/**
 * rocket事务监听
 *
 * @author mhuang
 * @since 1.0.0
 */
public class DefaultRocketmqTransactionListener implements TransactionListener {

    private final MqTransactionListener mqTransactionListener;

    public DefaultRocketmqTransactionListener(MqTransactionListener mqTransactionListener) {
        this.mqTransactionListener = mqTransactionListener;
    }

    @Override
    public LocalTransactionState executeLocalTransaction(Message msg, Object arg) {
        TransactionMessage transactionMessage = packBaseInfo(msg);
        boolean execute = mqTransactionListener.execute(transactionMessage);
        return CheckAssert.check(execute, LocalTransactionState.COMMIT_MESSAGE, LocalTransactionState.ROLLBACK_MESSAGE);
    }

    @Override
    public LocalTransactionState checkLocalTransaction(MessageExt msg) {
        TransactionMessage transactionMessage = packBaseInfo(msg);
        transactionMessage.setMsgId(msg.getMsgId());
        boolean check = mqTransactionListener.check(transactionMessage);
        return CheckAssert.check(check, LocalTransactionState.COMMIT_MESSAGE, LocalTransactionState.UNKNOW);
    }

    private TransactionMessage packBaseInfo(Message msg) {
        TransactionMessage transactionMessage = new TransactionMessage();
        transactionMessage.setTopic(msg.getTopic());
        transactionMessage.setTransactionId(msg.getTransactionId());
        BasicDict extParam = new BasicDict();
        extParam.set("keys", msg.getKeys());
        extParam.set("body", msg.getBody());
        extParam.putAll(msg.getProperties());
        transactionMessage.setProperties(extParam);
        return transactionMessage;
    }
}

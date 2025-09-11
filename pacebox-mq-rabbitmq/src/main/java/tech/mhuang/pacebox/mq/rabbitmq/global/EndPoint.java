package tech.mhuang.pacebox.mq.rabbitmq.global;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import lombok.extern.slf4j.Slf4j;
import tech.mhuang.pacebox.core.exception.BusinessException;
import tech.mhuang.pacebox.core.observer.AbstractObServer;
import tech.mhuang.pacebox.core.util.StringUtil;
import tech.mhuang.pacebox.mq.global.constans.MqGlobal;

import java.util.Map;

@Slf4j
public abstract class EndPoint<T> extends AbstractObServer<T> {

    protected Connection connection;
    protected Channel channel;
    protected String endpointName;
    protected Map<String, Object> map;

    public void load(String endpointName, Map<String, Object> map) {
        this.endpointName = endpointName;
        this.map = map;
        ConnectionFactory connectionFactory = new ConnectionFactory();
        String servers = String.valueOf(map.get(MqGlobal.SERVERS));
        String username = String.valueOf(map.getOrDefault(MqGlobal.USERNAME, RabbitmqGlobal.DEFAULT_USERNAME));
        String password = String.valueOf(map.getOrDefault(MqGlobal.PASSWORD, RabbitmqGlobal.DEFAULT_PASSWORD));
        String host;
        int port;
        if (StringUtil.isBlank(servers)) {
            host = connectionFactory.getHost();
            port = connectionFactory.getPort();
        } else {
            String[] serverArr = StringUtil.split(servers, ":");
            host = serverArr[0];
            port = Integer.parseInt(serverArr[1]);
        }
        connectionFactory.setHost(host);
        connectionFactory.setPort(port);
        connectionFactory.setUsername(username);
        connectionFactory.setPassword(password);
        try {
            this.connection = connectionFactory.newConnection();
            this.channel = connection.createChannel();
            this.channel.queueDeclare(endpointName, false, false, false, null);
        } catch (Exception e) {
            throw new BusinessException(e);
        }
    }

    public void close() {
        try {
            this.channel.close();
            this.connection.close();
        } catch (Exception e) {

        }

    }
}

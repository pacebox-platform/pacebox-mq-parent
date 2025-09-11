package tech.mhuang.pacebox.mq.pulsar.global;

import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import tech.mhuang.pacebox.core.exception.BusinessException;
import tech.mhuang.pacebox.core.observer.AbstractObServer;
import tech.mhuang.pacebox.mq.global.constans.MqGlobal;

import java.util.Map;

public abstract class EndPoint<T> extends AbstractObServer<T> {

    public PulsarClient client;

    public void load(Map<String, Object> map) {
        try {
            client = PulsarClient.builder()
                    .serviceUrl(String.valueOf(map.getOrDefault(MqGlobal.SERVERS, PulsarGlobal.DEFAULT_SERVER)))
                    .build();
        } catch (PulsarClientException e) {
            throw new BusinessException(e);
        }
    }

    protected void close() {
        try {
            if (client != null) {
                client.close();
            }
        } catch (PulsarClientException e) {
            throw new BusinessException(e);
        }
    }
}

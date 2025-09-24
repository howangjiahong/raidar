package com.fulan.kafka.service;

import com.fulan.kafka.producer.SendKafkaSubInfo;
import org.apache.kafka.clients.producer.Producer;
import java.io.Serializable;
import java.util.List;

/**
 * @Author: JiangDexiang
 * @Date: 2020/8/21 20:56
 * @Description:
 * @Version: 1.0
 */
public interface ISendKafkaService extends Serializable {
    boolean sendKafka(Producer<String, String> producer,SendKafkaSubInfo subInfo);
    void batchSendKafka(List<SendKafkaSubInfo> info);
    void saveException(String topic, String key, String json, SendKafkaSubInfo subInfo);
}

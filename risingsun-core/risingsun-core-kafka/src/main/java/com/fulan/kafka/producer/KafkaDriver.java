package com.fulan.kafka.producer;

import com.fulan.kafka.constants.KafkaSystemConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.Properties;

/**
 * @CLASSNAME KafkaDriver
 * @DESCRIPTION kafka connection
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/8/19 9:30
 * @VSERSION 1.0
 **/
public class  KafkaDriver {

    private static Logger logger = LoggerFactory.getLogger(KafkaDriver.class);
    public static Producer<String, String> kafkaProducer;

    /***
     * @Author Yunxuan.Fan
     * @Description //get kakfa connection
     * @Date 9:36 2020/8/19
     * @Param []
     * @return org.apache.kafka.clients.com.fulan.kafka.producer.Producer
     **/
    public static Producer<String, String> getKafkaProducer() {
        return  initKafkaProducer();
    }
    /**
     * @Author Yunxuan.Fan
     * @Description //init kafka connection
     * @Date 9:38 2020/8/19
     * @Param []
     * @return org.apache.kafka.clients.com.fulan.kafka.producer.KafkaProducer
     **/
    private static Producer<String, String> initKafkaProducer() {
        try {
            // request.required.acks
            // 0, which means that the com.fulan.kafka.producer never waits for an
            // acknowledgement from the broker (the same behavior as 0.7). This
            // option provides the lowest latency but the weakest durability
            // guarantees (some data will be lost when a server fails).
            // 1, which means that the com.fulan.kafka.producer gets an acknowledgement after
            // the leader replica has received the data. This option provides
            // better durability as the client waits until the server
            // acknowledges the request as successful (only messages that were
            // written to the now-dead leader but not yet replicated will be
            // lost).
            // -1, which means that the com.fulan.kafka.producer gets an acknowledgement after
            // all in-sync replicas have received the data. This option provides
            // the best durability, we guarantee that no messages will be lost
            // as long as at least one in sync replica remains.
            Properties props = new Properties();
            props.put("bootstrap.servers",KafkaSystemConfig.getInstance().getKafkaSendBrokers());
            props.put("acks", "-1");
            props.put("client.id","ZHLP");
            props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
            props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
            kafkaProducer = new KafkaProducer<>(props);
        } catch (Exception e) {
            logger.error(e.getMessage(), e);
        }
        return kafkaProducer;
    }

    /**
     * @Author Yunxuan.Fan
     * @Description //kafka connection close
     * @Date 9:40 2020/8/19
     * @Param []
     * @return void
     **/
    public static void closeKafkaProducer(Producer kafkaProducer) {
        try {
            if (null != kafkaProducer) {
                kafkaProducer.close();
            }
        } catch (Exception e) {
            logger.error(e.getMessage(), e);
        }
    }

}

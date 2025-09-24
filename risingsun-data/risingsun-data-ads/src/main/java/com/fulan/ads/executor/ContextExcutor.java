package com.fulan.ads.executor;

import com.fulan.ads.service.IConsumerStreamingService;
import com.fulan.ads.service.impl.KafkaConsumerStreamingImpl;

/**
 * @CLASSNAME ContextExcutor
 * @DESCRIPTION 消费程序启动类
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/8/26 17:16
 * @VSERSION 1.0
 **/
public class ContextExcutor {

    public static void main(String[] args) {
        IConsumerStreamingService kafkaconsumer = new KafkaConsumerStreamingImpl();
        kafkaconsumer.sparkStreamingProcess(args);
    }

}

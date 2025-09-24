package com.fulan.ads.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.util.List;
import java.util.Map;

/**
 * @CLASSNAME IConsumerStreamingService
 * @DESCRIPTION//
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/8/26 17:14
 * @VSERSION 1.0
 **/
public interface IConsumerStreamingService {

   void sparkStreamingProcess(String[] args);
   String initSystemCode();
   boolean handle(String systemCode,List<ConsumerRecord<String, String>> consumerRecordList, Map<String,String> batchOffsetInfo);
}

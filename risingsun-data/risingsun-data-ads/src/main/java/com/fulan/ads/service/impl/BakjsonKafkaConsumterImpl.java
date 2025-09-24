package com.fulan.ads.service.impl;

import com.fulan.ads.service.AbstractStreamingHandler;
import org.apache.commons.lang.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.List;
import java.util.Map;

/**
 * @CLASSNAME KafkaConsumerStreamingImpl
 * @DESCRIPTION 批数据处理逻辑调用
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/8/26 17:12
 * @VSERSION 1.0
 **/
public class BakjsonKafkaConsumterImpl extends AbstractStreamingHandler {


    @Override
    public String initSystemCode() {
        String topic = this.getTopic();
        int index = topic.indexOf("_");
        String system = topic.substring(0,index);
        system = StringUtils.defaultIfEmpty(system,"");
        return system;
    }

    @Override
    public boolean handle(String system,List<ConsumerRecord<String, String>> consumerRecordList, Map<String,String> batchOffsetInfo) {
    	MessageProcessServiceImpl messageProcessServiceImpl=new MessageProcessServiceImpl();
    	messageProcessServiceImpl.bakjsonProcess(system, consumerRecordList, batchOffsetInfo);
    	return true;
    }
}

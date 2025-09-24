package com.fulan.ads.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

/**
 * @INTERFACE IDataStepProcessService
 * @DESCRIPTION 数据处理步骤
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/8/28 16:01
 * @VSERSION 1.0
 **/
public interface IDataStepProcessService extends Serializable{

    public boolean dataStepProcess(String sysCode, List<ConsumerRecord<String, String>> consumerRecordList, Map<String,String> effectiveOFFset);

}

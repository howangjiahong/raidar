package com.fulan.ods.exception.service;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;

public interface IGrimReaperExceptionService extends Serializable{
	/**
	 * 保存死神异常表
	 * @param sysCode
	 * @param consumerRecordList
	 * @param batchInfo
	 * @param ex
	 * @param errorCode
	 */
	public  void saveGrimReaperException(String sysCode,List<ConsumerRecord<String,String>> consumerRecordList,Map<String,String>batchInfo,Exception ex,String errorCode);
	/**
	 * 删除死神异常
	 * @param sourceRecordList
	 */
	public void deleteException(List<OriginalMessage> recordList);
}

package com.fulan.ods.source.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.io.Serializable;
import java.util.List;
import java.util.Map;

/**
 * 本接口主要应对独立部署
 * @author Administrator
 *
 */
public interface ISourceRecordProcessService extends Serializable{
	/**
	 * ODS层整体处理流程,
	 * 本接口用于ods的独立部署
	 * @param sysCode
	 */
	public void odsMainProcess(String sysCode, List<ConsumerRecord<String, String>> consumerRecordList, Map<String,String> effectiveOFFset);
}

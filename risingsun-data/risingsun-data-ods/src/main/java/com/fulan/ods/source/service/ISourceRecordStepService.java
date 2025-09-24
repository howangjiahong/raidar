package com.fulan.ods.source.service;

import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

/**
 * 对物理层提供服务，提供如下独立的方法
 * @author Administrator
 *
 */
public interface ISourceRecordStepService extends Serializable{
	
	/**
	 * 将JSON对象转换为SourceRecord对象
	 * 1、基于json创建oriMessage对象,处理创建和保存oriMessage导致的异常，返回成功的OriMessage
	 * 2、基于OriMessage创建SourceRecord,处理创建SourceRecord导致的异常，返回成功的SourceRecord
	 * @param sysCode 系统号
	 * @param consumerRecordList 请求的OFFSET
	 * @param effectiveOFFset kafka对应的map
	 * @return
	 */
	public List<SourceRecord> createSourceRecord(List<OriginalMessage> originalMessageList);
     
	/**
	 * 执行保存sourceRecord保存前的特殊处理
	 * @param sourceRecordList
	 */
	//public void executeSourceRecordSaveBeforeHandler(List<SourceRecord> sourceRecordList);
	/**
	 * 执行保存sourceRecord之后的特殊处理
	 * @param sourceRecordList
	 */
	public void exceuteSourceRecordSaveAfterHandler(List<SourceRecord> sourceRecordList);
	/**
	 * 根据请求的数据创建回退对象
	 * @param requestSourceRecord
	 * @return
	 */
	public List<SourceRecord> generateFallbackObject(List<SourceRecord> requestSourceRecord);

	/**
	 * 根据单一请求的数据创建回退对象
	 * @param sourceRecord
	 * @return
	 */
	public List<SourceRecord> generateFallbackObject(SourceRecord sourceRecord);
	/**
	 * 对ODS数据进行回退
	 * @param fallbackRecordList
	 * @return
	 */
	public boolean odsDataFallBackProcess(List<SourceRecord> fallbackRecordList);
	/**
	 * 保存source和source的index
	 */
	public void  saveSourceRecodeList(List<SourceRecord> fallbackRecord);
}

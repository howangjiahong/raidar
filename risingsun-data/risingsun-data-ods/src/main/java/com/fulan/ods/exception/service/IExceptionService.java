package com.fulan.ods.exception.service;

import java.io.Serializable;
import java.util.List;

import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;

public interface IExceptionService extends Serializable{
	/**
	 * 保存异常JSON 
	 * 设置ct_num 
	 * 投递JSON到异常补数TOPIC 
	 * @param sourceRecordList
	 */
	public void saveExceptionInfo(List<OriginalMessage> recordList);
	/**
	 * 删除异常
	 * @param sourceRecordList
	 */
	public void deleteException(List<OriginalMessage> recordList);
}

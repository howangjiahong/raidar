package com.fulan.ods.exception.service;

import java.io.Serializable;
import java.util.List;

import com.fulan.ods.model.OriginalMessage;

public interface IMessageExceptionService extends Serializable{
	public void saveExceptionInfo(List<OriginalMessage> messageList);
	/**
	 * 删除异常信息
	 * @param sourceRecordList
	 */
	public void deleteException(List<OriginalMessage> recordList);
}

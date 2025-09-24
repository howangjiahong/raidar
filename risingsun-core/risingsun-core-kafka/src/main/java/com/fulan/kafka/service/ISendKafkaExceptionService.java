package com.fulan.kafka.service;

import java.io.Serializable;

public interface ISendKafkaExceptionService extends Serializable{
	/**
	 * 发送JSON到KAFAK异常处理
	 * @param dataInfo 原始消息
	 * @param errorCode  异常代码
	 * @param errorInfo  异常信息
	 * @param ex 异常
	 */
	public void saveExceptionInfo(String tableName,String rowkey,String dataInfo,String errorCode,String[] errorInfo,Exception ex);
}

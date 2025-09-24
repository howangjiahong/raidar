package com.fulan.kafka.service;

import java.io.Serializable;

import com.fulan.kafka.model.SendDataVO;

/**
 * 数据下发异常处理
 * @author Administrator
 *
 */
public interface ISendDataExceptionService extends Serializable{
	/**
	 * 发送JSON到KAFAK异常处理
	 * @param sendData  需要发送的消息对象
	 * @param errorCode  异常代码
	 * @param ex 异常
	 */
	public void saveExceptionInfo(SendDataVO sendData,String errorCode,Exception ex);
	/**
	 * 保存投递失败的数据
	 * @param sendData
	 */
	public void saveSendFailInfo(SendDataVO sendData);
	/**
	 * 删除投递失败的数据
	 * @param sendData
	 */
	public void deleteSendFailInfo(SendDataVO sendData);
	
	/**
	 * 删除异常的数据
	 * @param sendData
	 */
	public void deleteSendException(SendDataVO sendData);
}

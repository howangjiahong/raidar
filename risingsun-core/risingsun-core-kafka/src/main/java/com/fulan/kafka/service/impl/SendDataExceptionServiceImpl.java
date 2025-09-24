package com.fulan.kafka.service.impl;

import java.util.HashMap;
import java.util.Map;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.exception.BusinessMessage;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.kafka.model.SendDataVO;
import com.fulan.kafka.service.ISendDataExceptionService;
import com.fulan.kafka.service.ISendKafkaExceptionService;

/**
 * 发送JSON到KAFAK异常处理
 * @author Administrator
 */
public class SendDataExceptionServiceImpl implements ISendDataExceptionService{
	private static final long serialVersionUID = 7779183082863568647L;
	protected IBaseDao baseDao;
	public SendDataExceptionServiceImpl(){
		baseDao=new BaseHBaseDaoImpl();
	}
	private String TABLE_NAME=Constants.SEND_KAFKA_EXCEPTION;
	/**
	 * 发送JSON到KAFAK异常处理
	 * @param sendData  需要发送的消息对象
	 * @param errorCode  异常代码
	 * @param ex 异常
	 */
	public void saveExceptionInfo(SendDataVO sendData,String errorCode,Exception ex){
		String[] arr=sendData.getExceptionArr();
		String errorMessage=new BusinessMessage(errorCode,arr).getMessage();
		if(ex!=null){
			errorMessage=errorMessage+" :Exception:"+BusinessException.getErrorMessage(ex);
		}
		Map<String,String> map=new HashMap<String,String>();
		map.put("tablename", sendData.getShortTableName());
		map.put("table_rowkey", sendData.getSourceRowkey());
		map.put("err_code", errorCode);
		map.put("err_msg", errorMessage);
		map.put("ori_info", sendData.getOriInfo());
		map.put(Constants.ETL_CRT_TM, sendData.getSendTime());
		String rowKey =sendData.getExceptionRowkey();
		baseDao.putOne(TABLE_NAME, rowKey, map);
	}
	/**
	 * 保存投递失败的数据
	 * @param sendData
	 */
	public void saveSendFailInfo(SendDataVO sendData){
		Map<String,String> map=new HashMap<String,String>();
		map.put("tablename", sendData.getShortTableName());
		map.put("table_rowkey", sendData.getSourceRowkey());
		map.put("topic", sendData.getTargetInfo());
		map.put("threadname", sendData.getThreadname());
		map.put("ori_info", sendData.getOriInfo());
		map.put(Constants.ETL_CRT_TM, sendData.getSendTime());
		map.put("json", sendData.getSendDataInfo());
		String rowKey =sendData.getRowkey();
		baseDao.putOne(TABLE_NAME, rowKey, map);
	}
	/**
	 * 删除投递失败的数据
	 * @param sendData
	 */
	public void deleteSendFailInfo(SendDataVO sendData){
		String rowKey =sendData.getRowkey();
		baseDao.deleteRow(TABLE_NAME, rowKey);
	}
	/**
	 * 删除异常的数据
	 * @param sendData
	 */
	public void deleteSendException(SendDataVO sendData){
		String rowkey=sendData.getExceptionRowkey();
		baseDao.deleteRow(TABLE_NAME, rowkey);
	}
}

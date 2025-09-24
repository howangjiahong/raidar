package com.fulan.ods.exception.service.impl;

import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.kafka.service.ISendKafkaService;
import com.fulan.kafka.service.impl.SendKafkaServiceImpl;
import com.fulan.ods.dao.IOdsDao;
import com.fulan.ods.exception.ErrorMessageUtil;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.source.dao.impl.SourceHBaseDaoImpl;

public class MessageExceptionServiceImpl extends AbstractExceptionService {
	
	private static final long serialVersionUID = -6183773433449879845L;
	private String MESSAGE_EXCEPTION_TABLE= Constants.MESSAGE_EXCEPTION_TABLE;
	protected IOdsDao iOdsDao = new SourceHBaseDaoImpl();
	protected ISendKafkaService iSendKafkaService=new SendKafkaServiceImpl();
	
	
	/**
	 * 过滤出包含message异常的数据
	 */
	protected List<OriginalMessage> getExceptionRecords(List<OriginalMessage> messageList){
    	List<OriginalMessage> errorRecords=new ArrayList<OriginalMessage>();
    	if(messageList==null||messageList.isEmpty()){
    		return errorRecords;
    	}
    	for(OriginalMessage originalMessage:messageList){
    		if(originalMessage.getMessageErrMap().isEmpty() == false){
    			errorRecords.add(originalMessage);
                String errInfo = ErrorMessageUtil.getMessageAllErrMessage(originalMessage);
                PrintLogUtil.println("---> message error: tablename:"+
                		originalMessage.getTableName()+";rowKey="+
                		originalMessage.getRowkey()+";errorInfo="+
                         errInfo);
                PrintLogUtil.println("---> source error json: "+ originalMessage.getOriMessageJson());
            }
    	}
    	return errorRecords;
    }
	
	
	
	/**
     * 保存异常信息到异常表
     * 设置ct_num进行累加
     * 对JSON进行重投
     * @param sourceRecordList
     */
    public void saveExceptionInfo(List<OriginalMessage> messageList) {
    	List<OriginalMessage> errorRecords=this.getExceptionRecords(messageList);
        List<Put> errorMessageList = new ArrayList<Put>();
        errorRecords.stream().forEach(oriMessage -> {
            String errorCode = ErrorMessageUtil.getLastErrorCode(oriMessage.getMessageErrMap());
            String errorInfo = ErrorMessageUtil.getLastErrorMessage(oriMessage.getMessageErrMap());
            String errorTable = ErrorMessageUtil.getLastMessageErrTableName(oriMessage);
            String allErrorCode = ErrorMessageUtil.getMessageAllErrCode(oriMessage);
            String allErrorMessage = ErrorMessageUtil.getMessageAllErrMessage(oriMessage);
            String errKey = oriMessage.getExceptionRowkey();

            Put put = this.createExceptionPut(oriMessage, errorCode, errorInfo, errorTable, allErrorCode, allErrorMessage);
            errorMessageList.add(put);
        });
        boolean flag=iOdsDao.batchPut(errorMessageList, MESSAGE_EXCEPTION_TABLE);
        /**
         * 对ct_num进行累加
         */
        if(flag){
        	this.setCtNum(errorRecords, MESSAGE_EXCEPTION_TABLE);
        }
        
    }
	
	/**
	 * 删除异常信息
	 * @param sourceRecordList
	 */
	public void deleteException(List<OriginalMessage> recordList) {
		try {
			List<Delete> deleteList = new ArrayList<Delete>();
			for(OriginalMessage oriMessage:recordList){
				if (oriMessage.getMessageErrMap().isEmpty()==false) {
					continue;
				}
				
				if(oriMessage.isExpire()){
					String errKey = oriMessage.getExceptionRowkey();
					Delete delete = new Delete(Bytes.toBytes(errKey));
					deleteList.add(delete);
					PrintLogUtil.println("delete "+MESSAGE_EXCEPTION_TABLE+" :tableName:"+oriMessage.getTableName()+":rowkey:"+oriMessage.getExceptionRowkey());
				}
				
			}
			iOdsDao.batchDelete(deleteList, MESSAGE_EXCEPTION_TABLE);
		}
		catch (Exception e){
			PrintLogUtil.printErr(BusinessException.getErrorMessage(e));
		}
	}
}

package com.fulan.ods.exception.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.kafka.constants.KafkaEnvConstant;
import com.fulan.ods.dao.IOdsDao;
import com.fulan.ods.exception.ErrorMessageUtil;
import com.fulan.ods.exception.service.ISourceExceptionService;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.source.dao.impl.SourceHBaseDaoImpl;

import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * source异常处理
 * @author Administrator
 *
 */
public class SourceExceptionServiceImpl extends AbstractExceptionService {
    
	private static final long serialVersionUID = -3379332014684594632L;
	private String SOURCE_EXCEPTION_TABLE = Constants.SOURCE_EXCEPTION_TABLE;
    /**
     * 过滤出包含source异常的数据
     * @param sourceRecordList
     * @return
     */
    protected List<OriginalMessage> getExceptionRecords(List<OriginalMessage> recordList){
    	List<OriginalMessage> errorRecords=new ArrayList<OriginalMessage>();
    	if(recordList==null||recordList.isEmpty()){
    		return errorRecords;
    	}
    	for(OriginalMessage originalMessage:recordList){
    		if(originalMessage.getSourceErrMap().isEmpty() == false){
    			errorRecords.add(originalMessage);
                String errInfo = ErrorMessageUtil.getSourceAllErrMessage(originalMessage);
                PrintLogUtil.println("---> source error: tablename:"+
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
    public void saveExceptionInfo(List<OriginalMessage> recordList) {
    	List<OriginalMessage> errorRecords=this.getExceptionRecords(recordList);
        List<Put> errorMessageList = new ArrayList<Put>();
        errorRecords.stream().forEach(oriMessage -> {
            String errorCode = ErrorMessageUtil.getLastErrorCode_source(oriMessage.getSourceErrMap());
            String errorInfo = ErrorMessageUtil.getLastErrorMessage_source(oriMessage.getSourceErrMap());
            String errorTable = ErrorMessageUtil.getLastSourceErrTableName(oriMessage);
            String allErrorCode = ErrorMessageUtil.getSourceAllErrCode(oriMessage);
            String allErrorMessage = ErrorMessageUtil.getSourceAllErrMessage(oriMessage);
            String errKey = oriMessage.getExceptionRowkey();

            Put put = this.createExceptionPut(oriMessage, errorCode, errorInfo, errorTable, allErrorCode, allErrorMessage);
            errorMessageList.add(put);
        });
        boolean flag=iOdsDao.batchPut(errorMessageList, SOURCE_EXCEPTION_TABLE);
        /**
         * 对ct_num进行累加
         */
        if(flag){
        	this.setCtNum(errorRecords, SOURCE_EXCEPTION_TABLE);
        }
        /**
         * 投递JSON
         */
        this.sendExceptionJson(errorRecords);
    }


	/**
	 * 删除异常信息
	 * @param sourceRecordList
	 */
	public void deleteException(List<OriginalMessage> recordList) {
		try {
			List<Delete> deleteList = new ArrayList<Delete>();
			for(OriginalMessage oriMessage:recordList){
				if (oriMessage.getSourceErrMap().isEmpty()==false) {
					continue;
				}
				String errKey = oriMessage.getExceptionRowkey();
				Delete delete = new Delete(Bytes.toBytes(errKey));
				deleteList.add(delete);
				PrintLogUtil.println("delete "+SOURCE_EXCEPTION_TABLE+" :tableName:"+oriMessage.getTableName()+":rowkey:"+oriMessage.getExceptionRowkey());
			}
			iOdsDao.batchDelete(deleteList, SOURCE_EXCEPTION_TABLE);
		}
		catch (Exception e){
			PrintLogUtil.printErr(BusinessException.getErrorMessage(e));
		}
	}
}

package com.fulan.dwd.exception.service.impl;

import com.alibaba.fastjson.JSONObject;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.exception.service.IPhysicalExceptionService;
import com.fulan.kafka.constants.KafkaEnvConstant;
import com.fulan.ods.dao.IOdsDao;
import com.fulan.ods.exception.ErrorMessageUtil;
import com.fulan.ods.exception.service.impl.AbstractExceptionService;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.source.dao.impl.SourceHBaseDaoImpl;
import com.fulan.ods.util.OrigianlMessageParseUtil;

import org.apache.commons.lang.StringUtils;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * @CLASSNAME IPhysicalExceptionServiceImpl
 * @DESCRIPTION 物理异常数据处理
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/8/30 18:33
 * @VSERSION 1.0
 **/
public class PhysicalExceptionServiceImpl extends AbstractExceptionService {
	private static final long serialVersionUID = -3502644164199827003L;
	private String PHYSICAL_EXCEPTION_TABLE = Constants.PHYSICAL_EXCEPTION_TABLE;
    /**
     * 过滤出包含物理异常的数据
     * @param sourceRecordList
     * @return
     */
    protected List<OriginalMessage> getExceptionRecords(List<OriginalMessage> recordList){
    	List<OriginalMessage> errorRecords=new ArrayList<OriginalMessage>();
    	if(recordList==null||recordList.isEmpty()){
    		return errorRecords;
    	}
    	for(OriginalMessage originalMessage:recordList){
    		if(originalMessage.getPhysicalErrMap().isEmpty() == false){
    			errorRecords.add(originalMessage);
    			String errInfo = ErrorMessageUtil.getPhysicalAllErrMessage(originalMessage);
    			PrintLogUtil.println("---> physical error: tablename:"+
    					originalMessage.getTableName()+";rowKey="+
    					originalMessage.getRowkey()+";errorInfo="+
                        errInfo);
                PrintLogUtil.println("---> physical error json: "+ originalMessage.getOriMessageJson());
    		}
    	}
    	return errorRecords;
    }
    @Override
    public void saveExceptionInfo(List<OriginalMessage> recordList) {
    	List<OriginalMessage> errorRecords=this.getExceptionRecords(recordList);
    	List<Put> errorMessageList = new ArrayList<Put>();
    	errorRecords.stream().forEach(oriMessage -> {
            String errorCode = ErrorMessageUtil.getLastPhysicalErroCode(oriMessage);
            String errorInfo = ErrorMessageUtil.getLastPhysicalErrorMessage(oriMessage);
            String errorTable = ErrorMessageUtil.getLastPhysicalErrTableName(oriMessage);
            String allErrorCode = ErrorMessageUtil.getPhysicalAllErrCode(oriMessage);
            String allErrorMessage = ErrorMessageUtil.getPhysicalAllErrMessage(oriMessage);

            Put put = this.createExceptionPut(oriMessage, errorCode, errorInfo, errorTable, allErrorCode, allErrorMessage);
            
            errorMessageList.add(put);
        });
        boolean flag=iOdsDao.batchPut(errorMessageList, PHYSICAL_EXCEPTION_TABLE);
        if(flag){
        	this.setCtNum(errorRecords, PHYSICAL_EXCEPTION_TABLE);
        }
        /**
         * 投递JSON
         */
        this.sendExceptionJson(errorRecords);
    }


    @Override
    public void deleteException(List<OriginalMessage> recordList) {
        try {
            List<Delete> deleteList = new ArrayList<Delete>();
            for(OriginalMessage oriMessage:recordList){
            	 if (oriMessage.getPhysicalErrMap().isEmpty()==false) {
            		 continue;
                 }
            	 String errKey = oriMessage.getExceptionRowkey();
                 Delete delete = new Delete(Bytes.toBytes(errKey));
                 deleteList.add(delete);
     			PrintLogUtil.println("delete "+PHYSICAL_EXCEPTION_TABLE+" :tableName:"+oriMessage.getTableName()+":rowkey:"+oriMessage.getExceptionRowkey());

            }
            iOdsDao.batchDelete(deleteList, PHYSICAL_EXCEPTION_TABLE);
        } catch (Exception e) {
            PrintLogUtil.printErr(BusinessException.getErrorMessage(e));
        }
    }
    
   


}

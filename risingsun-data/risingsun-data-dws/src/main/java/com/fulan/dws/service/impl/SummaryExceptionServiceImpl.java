package com.fulan.dws.service.impl;

import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.ods.exception.ErrorMessageUtil;
import com.fulan.ods.exception.service.impl.AbstractExceptionService;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;
/**
 * 汇总层异常处理
 * @author Administrator
 *
 */
public class SummaryExceptionServiceImpl extends AbstractExceptionService{
	private static final long serialVersionUID = 969864356017362501L;
	private String tableName=Constants.SUMMARY_PROCESS_EXCEPTION;
	/**
	 * 过滤出包含汇总异常的数据
	 * @param sourceRecordList
	 * @return
	 */
	protected List<OriginalMessage> getExceptionRecords(List<OriginalMessage> recordList){
		List<OriginalMessage> errorRecords=new ArrayList<OriginalMessage>();
    	if(recordList==null||recordList.isEmpty()){
    		return errorRecords;
    	}
    	for(OriginalMessage originalMessage:recordList){
    		if(originalMessage.getSummaryErrMap().isEmpty() == false){
    			errorRecords.add(originalMessage);
    			String errInfo = ErrorMessageUtil.getSummaryAllErrMessage(originalMessage);
                PrintLogUtil.println("---> physical error: tablename:"+
                		originalMessage.getTableName()+";rowKey="+
                		originalMessage.getRowkey()+";errorInfo="+
                        errInfo);
                PrintLogUtil.println("---> Summary error json: "+ originalMessage.getOriMessageJson());
    		}
    	}
    	return errorRecords;
	}
	@Override
	public void saveExceptionInfo(List<OriginalMessage> recordList) {
		List<OriginalMessage> errorRecords=this.getExceptionRecords(recordList);
		List<Put> errorMessageList = new ArrayList<Put>();
		errorRecords.stream().forEach(oriMessage -> {
            String errorCode = ErrorMessageUtil.getLastSummaryErroCode(oriMessage);
            String errorInfo = ErrorMessageUtil.getLastSummaryErrorMessage(oriMessage);
            String errorTable = ErrorMessageUtil.getLastSummaryErrTableName(oriMessage);
            String allErrorCode = ErrorMessageUtil.getSummaryAllErrCode(oriMessage);
            String allErrorMessage = ErrorMessageUtil.getSummaryAllErrMessage(oriMessage);
            Put put=this.createExceptionPut(oriMessage, errorCode, errorInfo, errorTable, allErrorCode, allErrorMessage);
            errorMessageList.add(put);
		});
		boolean flag=iOdsDao.batchPut(errorMessageList, tableName);
		if(flag){
        	this.setCtNum(errorRecords, tableName);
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
				if (oriMessage.getSummaryErrMap().isEmpty()==false) {
					continue;
				}
				String errKey = oriMessage.getExceptionRowkey();
				Delete delete = new Delete(Bytes.toBytes(errKey));
				deleteList.add(delete);
			}
			iOdsDao.batchDelete(deleteList, tableName);
		}
		catch (Exception e){
			PrintLogUtil.printErr(BusinessException.getErrorMessage(e));
		}
		
	}

}

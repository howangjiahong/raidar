package com.fulan.dws.exception;

import org.apache.commons.lang3.exception.ExceptionUtils;

import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.exception.BusinessMessage;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.exception.PhysicalErrorUtil;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dws.model.SummaryDealVO;
import com.fulan.dws.model.SummaryRecord;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;

/**
 * 汇总层异常处理
 * @author Administrator
 *
 */
public class SummaryErrorUtil {
	/**
	 * 新增汇总层异常
	 * @param summaryRecord
	 * @param tableInfo
	 * @param errCode
	 * @param arr
	 * @param ex
	 * @param additionInfo
	 */
	public static void setSummaryErrorCode_Stop(SummaryRecord summaryRecord,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
		summaryRecord.setStop(true);
		setErrorCode_(summaryRecord,tableInfo,errCode,arr,ex,additionInfo);
	}
	
	public static void setSummaryErrorCode_Continue(PhysicalRecord physicalRecord,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
		PhysicalErrorUtil.setPhysicalErrorCode_continue(physicalRecord, tableInfo, errCode, arr, ex, additionInfo);
	}
	
	private static void setErrorCode_(SummaryRecord summaryRecord,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
		PhysicalRecord requestsPhysicalRecord=summaryRecord.getRequestPhysicalRecord();
		SourceRecord sourceRecord=requestsPhysicalRecord.getRequestSourceRecord();
		if(arr==null||arr.length<=0){
			arr=new String[]{
					summaryRecord.getTableName(),
					summaryRecord.getRowkey(),
					summaryRecord.getPhysicalRecordIndb().getTableName(),
					summaryRecord.getPhysicalRecordIndb().getRowkey(),
					sourceRecord.getSourceSystem(),
					sourceRecord.getTableName(),
					sourceRecord.getRowkey()
				};
		}
		OriginalMessage message=sourceRecord.getOriMessage();
		String errorMessage=new BusinessMessage(
				errCode,
				arr
				).getMessage();
		if(StringUtil.isEmpty(additionInfo)==false){
    		errorMessage=errorMessage+";additionInfo:"+additionInfo;
    	}
		if(ex!=null){
			PrintLogUtil.println(ExceptionUtils.getStackTrace(ex));
    		errorMessage=errorMessage+BusinessException.getErrorMessage(ex);
    	}
		message.addSummaryErrMap(tableInfo, errCode, errorMessage);
	}
}

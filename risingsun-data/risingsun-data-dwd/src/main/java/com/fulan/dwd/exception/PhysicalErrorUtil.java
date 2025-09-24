package com.fulan.dwd.exception;


import org.apache.commons.lang3.exception.ExceptionUtils;

import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.exception.BusinessMessage;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;

/**
 * 物理异常设置类、
 * 用来设定物理异常明细
 *  @author Administrator
 *
 */
public class PhysicalErrorUtil {
	/**
	 * 设置过期型异常
	 * 此异常值只表述数据版本低，
	 * 设置此异常的数据将终止向后流转
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	public static void setPhysicalErrorCode_Expired(PhysicalRecord physicalRecord, String tableInfo, String errCode, String[] arr, Exception ex, String additionInfo){
		physicalRecord.setExpire(true);
    	setErrorCode_(physicalRecord,tableInfo,errCode,arr,ex,additionInfo);
    }
	/**
	 * 设置终止性异常
	 * 此异常表示出现一个 终止性异常，后续的流程不能在处理这个message对象
	 * 设置此异常的数据将终止向后流转
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	public static void setPhysicalErrorCode_Stop(PhysicalRecord physicalRecord,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
		physicalRecord.setStop(true);
    	setErrorCode_(physicalRecord,tableInfo,errCode,arr,ex,additionInfo);
    }

	/**
	 * 设置此续性异常
	 * 此方法的调用表示出现的异常不影响对消息的处理，可以继续流转，
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	public static void setPhysicalErrorCode_continue(PhysicalRecord physicalRecord,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
		physicalRecord.setContinueError(true);
		setErrorCode_(physicalRecord,tableInfo,errCode,arr,ex,additionInfo);
	}
	
	/**
	 * 设置此续性异常
	 * 此方法的调用表示出现的异常不影响对消息的处理，可以继续流转，
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	public static void setPhysicalErrorCode_continue(SourceRecord sourceRecord,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
		sourceRecord.setContinueError(true);
		setErrorCode_(sourceRecord,tableInfo,errCode,arr,ex,additionInfo);
	}
	/**
	 * 异常代码设置
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	private static void setErrorCode_(SourceRecord sourceRecord, String tableInfo, String errCode, String[] arr, Exception ex, String additionInfo){
		//SourceRecord sourceRecord = physicalRecord.getSourceRecords().get(0);
		if(arr==null||arr.length<=0){
    		arr=new String[]{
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
    		errorMessage=errorMessage+ BusinessException.getErrorMessage(ex);
    	}
    	message.addPhysicalErrMap(tableInfo, errCode,errorMessage);
    }
	/**
	 * 异常代码设置
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	private static void setErrorCode_(PhysicalRecord physicalRecord,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
		SourceRecord sourceRecord = physicalRecord.getRequestSourceRecord();
		if(arr==null||arr.length<=0){
    		arr=new String[]{
    				physicalRecord.getSystemCode(),
    				physicalRecord.getTableName(),
                    physicalRecord.getRowkey(),
                    sourceRecord.getSourceSystem(),
                    sourceRecord.getTableName(),
                    sourceRecord.getRowkey(),
                    sourceRecord.getScn()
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
    		//PrintLogUtil.println(ExceptionUtils.getStackTrace(ex));
    		errorMessage=errorMessage+BusinessException.getErrorMessage(ex);
    	}
    	message.addPhysicalErrMap(tableInfo, errCode,errorMessage);
    }
}

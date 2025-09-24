package com.fulan.ods.exception;


import org.apache.commons.lang3.exception.ExceptionUtils;

import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.exception.BusinessMessage;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;

/**
 * source的相关异常处理
 * @author yhp
 * 20200314
 *
 */
public class SourceErrorUtil {
	
	/**
	 * 设置过期型异常
	 * 此异常值只表述数据版本低，
	 * 设置此异常的数据将终止向后流转
	 * @param source 消息对象
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	public static void setSourceErrorCode_Expired(SourceRecord source, String tableInfo, String errCode, String[] arr, Exception ex, String additionInfo){
		source.setStop(true);
    	setErrorCode_(source,tableInfo,errCode,arr,ex,additionInfo);
    }
	/**
	 * 设置终止性异常
	 * 此异常表示出现一个 终止性异常，后续的流程不能在处理这个message对象
	 * 设置此异常的数据将终止向后流转
	 * @param source 消息对象
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	public static void setSourceErrorCode_Stop(SourceRecord source,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
		source.setStop(true);
    	setErrorCode_(source,tableInfo,errCode,arr,ex,additionInfo);
    }
    /**
	 * 设置终止性异常    message层的source异常
	 * 此异常表示出现一个 终止性异常，后续的流程不能在处理这个message对象
	 * 设置此异常的数据将终止向后流转
	 * @param message 消息对象
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	public static void setSourceErrorCode_Stop(OriginalMessage message, String tableInfo, String errCode, String[] arr, Exception ex, String additionInfo){
		message.setStop(true);
    	setErrorCode_(message,tableInfo,errCode,arr,ex,additionInfo);
    }
	/**
	 * 设置此续性异常
	 * 此方法的调用表示出现的异常不影响对消息的处理，可以继续流转，
	 * @param source 消息对象
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	public static void setSourceErrorCode_continue(SourceRecord source,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
		source.setContinueError(true);
		setErrorCode_(source,tableInfo,errCode,arr,ex,additionInfo);
	}
	/**
	 * 设置此续性异常
	 * 此方法的调用表示出现的异常不影响对消息的处理，可以继续流转，
	 * @param message 消息对象
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	public static void setSourceErrorCode_continue(OriginalMessage message,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
		message.setContinueError(true);
		setErrorCode_(message,tableInfo,errCode,arr,ex,additionInfo);
	}
	/**
	 * 异常代码设置
	 * @param record 消息对象
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	private static void setErrorCode_(SourceRecord record,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
    	if(arr==null||arr.length<=0){
    		arr=new String[]{
    				record.getSourceSystem(),
    				record.getTableName(),
    				record.getRowkey()
    			};
    	}
    	OriginalMessage message=record.getOriMessage();
    	String errorMessage=new BusinessMessage(
				errCode,
				arr
				).getMessage();
    	if(StringUtil.isEmpty(additionInfo)==false){
    		errorMessage=errorMessage+";additionInfo:"+additionInfo;
    	}
    	if(ex!=null){
//    		PrintLogUtil.println(ExceptionUtils.getStackTrace(ex));
    		errorMessage=errorMessage+";exception:"+ BusinessException.getErrorMessage(ex);
    	}
    	message.addSourceErrMap(tableInfo, errCode,errorMessage);
    }

    /**
	 * 异常代码设置
	 * @param message 消息对象
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	private static void setErrorCode_(OriginalMessage message,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
    	if(arr==null||arr.length<=0){
    		arr=new String[]{
					message.getSourceSystem()+"_"+message.getTableName(),
					message.getRowkey()
    			};
    	}
    	String errorMessage=new BusinessMessage(
				errCode,
				arr
				).getMessage();
    	if(StringUtil.isEmpty(additionInfo)==false){
    		errorMessage=errorMessage+";additionInfo:"+additionInfo;
    	}
    	if(ex!=null){
    		errorMessage=errorMessage+";"+BusinessException.getErrorMessage(ex);
    	}
    	message.addSourceErrMap(tableInfo, errCode,errorMessage);
    }


//	/**
//	 * 用来保存失败时赋异常代码和异常信息
//	 *
//	 * @param sourceRecord
//	 * @param errCode
//	 */
//	public static void setExceptionErrorCode(SourceRecord sourceRecord, String errCode, String message) {
//		OriginalMessage msg = sourceRecord.getOriMessage();
//		String[] arr = new String[]{
//				sourceRecord.getSourceSystem(),
//				sourceRecord.getTableName(),
//				msg.getRowkey(),
//				message};
//		if (StringUtil.isEmpty(errCode)) {
//			errCode = "UNKNOW_ERROR-0005";
//		}
//		setSourceErrorCode_Stop(sourceRecord, "DataProcessSerivce", errCode, arr, null, "");
//	}

}

package com.fulan.ods.exception;

import org.apache.commons.lang3.exception.ExceptionUtils;

import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.exception.BusinessMessage;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.model.OriginalMessage;



 
 

public class MessageErrorUtil {
	/**
	 * 设置过期型异常
	 * 此异常值只表述数据版本低，
	 * 设置此异常的数据将终止向后流转
	 * @param message 消息对象
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	public static void setMessageErrorCode_Expired(OriginalMessage message,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
    	message.setStop(true);
    	setErrorCode_(message,tableInfo,errCode,arr,ex,additionInfo);
    }
	/**
	 * 设置终止性异常
	 * 此异常表示出现一个 终止性异常，后续的流程不能在处理这个message对象
	 * 设置此异常的数据将终止向后流转
	 * @param message 消息对象
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	public static void setMessageErrorCode_Stop(OriginalMessage message,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
    	message.setStop(true);
    	setErrorCode_(message,tableInfo,errCode,arr,ex,additionInfo);
    }
	/**
	 * 新增source异常，请谨慎调用此方法
	 * @param message
	 * @param tableInfo
	 * @param errCode
	 * @param arr
	 * @param ex
	 * @param additionInfo
	 */
	public static void setSourceErrorCode_Stop(OriginalMessage message,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
		message.setStop(true);
		setErrorCode_sourceError(message,tableInfo,errCode,arr,ex,additionInfo);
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
	public static void setMessageErrorCode_continue(OriginalMessage message,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
		setErrorCode_(message,tableInfo,errCode,arr,ex,additionInfo);
	}
	
	/**
	 * 本方法谨慎调用，只是为了适配历史代码而加入的方法，
	 * 正常情况下不建议调用 yhp 20200420
	 * @param message 消息对象
	 * @param tableInfo  表信息（表名或者数据处理的阶段名称或者方法名）
	 * @param errCode 异常代码
	 * @param arr 异常信息描述需要的数组信息
	 * @param ex Exception异常
	 * @param additionInfo 如果arr中的信息不足以描述异常那么这里追加描述信息
	 */
	public static void setPhysicalErrorCode_continue(OriginalMessage message,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
		setErrorCode_(message,tableInfo,errCode,arr,ex,additionInfo);
	}
	private static void setErrorCode_(OriginalMessage message,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
    	if(arr==null||arr.length<=0){
    		arr=new String[]{message.getSourceSystem()+"_"+message.getTableName(),message.getRowkey()};
    	}
		String errorMessage=new BusinessMessage(
				errCode,
				arr
				).getMessage();
    	if(StringUtil.isEmpty(additionInfo)==false){
    		errorMessage=errorMessage+";additionInfo:"+additionInfo;
    	}
    	if(ex!=null){
    		errorMessage=errorMessage+BusinessException.getErrorMessage(ex);
    	}
    	ErrorMessageUtil.addErrorInfoToErrMap(message.getMessageErrMap(), tableInfo, errCode, errorMessage);
    }
	/**
	 * 新增source异常
	 * @param message
	 * @param tableInfo
	 * @param errCode
	 * @param arr
	 * @param ex
	 * @param additionInfo
	 */
	private static void setErrorCode_sourceError(OriginalMessage message,String tableInfo,String errCode,String[] arr,Exception ex,String additionInfo){
		if(arr==null||arr.length<=0){
    		arr=new String[]{message.getSourceSystem()+"_"+message.getTableName(),message.getRowkey()};
    	}
		String errorMessage=new BusinessMessage(
				errCode,
				arr
				).getMessage();
    	if(StringUtil.isEmpty(additionInfo)==false){
    		errorMessage=errorMessage+";additionInfo:"+additionInfo;
    	}
    	if(ex!=null){
//    		PrintLogUtil.println(ExceptionUtils.getStackTrace(ex));
    		errorMessage=errorMessage+BusinessException.getErrorMessage(ex);
    	}
    	message.addSourceErrMap(tableInfo, errCode, errorMessage);
	}
}

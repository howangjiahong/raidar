package com.fulan.ods.exception;

import java.io.Serializable;
import java.lang.reflect.Field;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import com.fulan.ods.model.OriginalMessage;
import scala.Tuple2;

/**
 * YHP 20191110
 * 为了捕获详细的异常信息，新增如下信息
 * @author Administrator
 *
 */
public class ErrorMessageUtil implements Serializable{
	/**
	 * 
	 */
	private static final long serialVersionUID = 1L;


	/**
	 * 添加异常信息到 errorMap中
	 * @param errorMap 异常map
	 * @param tableInfo 表信息：表名或者阶段信息
	 * @param errorCode
	 * @param errorMessage
	 */
	public static void addErrorInfoToErrMap(LinkedHashMap<String,Tuple2<String, String>> errorMap,String tableInfo,String errorCode,String errorMessage){
		Tuple2<String, String> tuple=new Tuple2<String, String>(errorCode,errorMessage);
		//tableInfo="errorMessage:";
		errorMap.put(tableInfo, tuple);
	}
	 
	/**
	 * 获取最后出现的异常的表信息(表名或者阶段名)
	 * @param errorMap
	 * @return
	 */
	public static String getLastTableInfo(LinkedHashMap<String,Tuple2<String, String>> errorMap){
		if(errorMap==null||errorMap.isEmpty()){
			return "NO_ERROR";
		}
		try
		{
			Field tail = errorMap.getClass().getDeclaredField("tail");
			tail.setAccessible(true);
			Map.Entry<String, Tuple2<String, String>> entry=(Map.Entry<String, Tuple2<String, String>>) tail.get(errorMap);
			String tableName = entry.getKey();
			return tableName;
		}
		catch(Exception ex){
			return "FK_ERROR";
		}
	}
	/**
	 * 提取最后出现的异常代码--对source层进行单独处理，优先将枚举值异常的数据作为优先填充的字段
	 * @param errorMap
	 * @return
	 */
	public static String getLastErrorCode_source(LinkedHashMap<String,Tuple2<String, String>> errorMap){
		if(errorMap==null||errorMap.isEmpty()){
			return "NO_ERROR";
		}
		try
		{
			for(String key:errorMap.keySet()){
				Tuple2<String, String> value = errorMap.get(key);
				String errorCode=value._1;
				if(errorCode.equals("SOURCE-ENUM-1001")){
					return "SOURCE-ENUM-1001";
				}
			}
			return getLastErrorCode(errorMap);
		}
		catch(Exception ex){
			return "FK_ERROR";
		}
	}
	/**
	 * 提取最后出现的异常代码
	 * @param errorMap
	 * @return
	 */
	public static String getLastErrorCode(LinkedHashMap<String,Tuple2<String, String>> errorMap){
		if(errorMap==null||errorMap.isEmpty()){
			return "NO_ERROR";
		}
		try
		{
			Field tail = errorMap.getClass().getDeclaredField("tail");
			tail.setAccessible(true);
			Map.Entry<String, Tuple2<String, String>> entry=(Map.Entry<String, Tuple2<String, String>>) tail.get(errorMap);
			String tableName = entry.getKey();
			Tuple2<String, String> value = entry.getValue();
			return value._1;
		}
		catch(Exception ex){
			return "FK_ERROR";
		}
	}
	/**
	 * 提取最后出现的异常信息
	 * @param errorMap
	 * @return
	 */
	public static String getLastErrorMessage(LinkedHashMap<String,Tuple2<String, String>> errorMap){
		if(errorMap==null||errorMap.isEmpty()){
			return "NO_ERROR";
		}
		try
		{
			Field tail = errorMap.getClass().getDeclaredField("tail");
			tail.setAccessible(true);
			Map.Entry<String, Tuple2<String, String>> entry=(Map.Entry<String, Tuple2<String, String>>) tail.get(errorMap);
			String tableName = entry.getKey();
			Tuple2<String, String> value = entry.getValue();
			return value._2;
		}
		catch(Exception ex){
			return "FK_ERROR";
		}
	}
	public static String getLastErrorMessage_source(LinkedHashMap<String,Tuple2<String, String>> errorMap){
		if(errorMap==null||errorMap.isEmpty()){
			return "NO_ERROR";
		}
		try
		{
			for(String key:errorMap.keySet()){
				Tuple2<String, String> value = errorMap.get(key);
				String errorCode=value._1;
				if(errorCode.equals("SOURCE-ENUM-1001")){
					return value._2;
				}
			}
			return getLastErrorMessage(errorMap);
		}
		catch(Exception ex){
			return "FK_ERROR";
		}
	}
	/**
	 * 返回异常的个数
	 * @return
	 */
	public static int getErrNum(LinkedHashMap<String,Tuple2<String, String>> errorMap){
		if(errorMap==null||errorMap.isEmpty()){
			return 0;
		}
		return errorMap.size();
	}
	/**
	 * 返回异常涉及的表名或阶段名
	 * @return
	 */
	public static String getErrTableInfo(LinkedHashMap<String,Tuple2<String, String>> errorMap){
		if(errorMap==null||errorMap.isEmpty()){
			return "";
		}
		StringBuffer sb=new StringBuffer("");
		Set<String> keys=errorMap.keySet();
		int i=0;
		for(String tableName:keys){
			if(i>0){
				sb.append(",");
			}
			sb.append(tableName);
			i=i+1;
		}
		return sb.toString();
	}
	/**
	 * 返回物理异常涉及的表名
	 * @return
	 */
	public static String getErrCode(LinkedHashMap<String,Tuple2<String, String>> errorMap){
		if(errorMap==null||errorMap.isEmpty()){
			return "";
		}
		StringBuffer sb=new StringBuffer("");
		Set<String> keys=errorMap.keySet();
		int i=0;
		for(String tableName:keys){
			Tuple2<String, String> value=errorMap.get(tableName);
			if(i>0){
				sb.append(",");
			}
			sb.append(value._1);
			i=i+1;
		}
		return sb.toString();
	}
	

	/**
	 * 返回MESSAGE信息
	 * @return
	 */
	public static String getErrMessage(LinkedHashMap<String,Tuple2<String, String>> errorMap){
		if(errorMap==null||errorMap.isEmpty()){
			return "";
		}
		StringBuffer sb=new StringBuffer("");
		Set<String> keys=errorMap.keySet();
		int i=0;
		for(String tableName:keys){
			Tuple2<String, String> value=errorMap.get(tableName);
			if(i>0){
				sb.append(";");
			}
			sb.append(tableName);
			sb.append(":");
			sb.append(value._1);
			sb.append(":");
			sb.append(value._2);
			i=i+1;
		}
		return sb.toString();
	}
	
	/**
	 * 返回物理异常涉及的表名
	 * @return
	 */
	public static String getPhysicalAllErrTableName(OriginalMessage message){
		return ErrorMessageUtil.getErrTableInfo(message.getPhysicalErrMap());
	}
	/**
	 * 返回物理异常涉及的表名
	 * @return
	 */
	public static String getPhysicalAllErrCode(OriginalMessage message){
		return ErrorMessageUtil.getErrCode(message.getPhysicalErrMap());
		
	}
	public static String getSummaryAllErrCode(OriginalMessage message){
		return ErrorMessageUtil.getErrCode(message.getSummaryErrMap());
		
	}
	/**
	 * 返回异常信息
	 * @return
	 */
	public static String getPhysicalAllErrMessage(OriginalMessage message){
		return ErrorMessageUtil.getErrMessage(message.getPhysicalErrMap());
	}
	public static String getSummaryAllErrMessage(OriginalMessage message){
		return ErrorMessageUtil.getErrMessage(message.getSummaryErrMap());
	}
	//-----------------
	/**
	 * 返回source异常涉及的表名
	 * @return
	 */
	public static String getSourceAllErrTableName(OriginalMessage message){
		return ErrorMessageUtil.getErrTableInfo(message.getSourceErrMap());
	}
	/**
	 * 返回source异常涉及的表名
	 * @return
	 */
	public static String getSourceAllErrCode(OriginalMessage message){
		return ErrorMessageUtil.getErrCode(message.getSourceErrMap());
		
	}
	
	/**
	 * 返回source信息
	 * @return
	 */
	public static String getSourceAllErrMessage(OriginalMessage message){
		return ErrorMessageUtil.getErrMessage(message.getSourceErrMap());
	}
	//------------
	/**
	 * 返回source异常涉及的表名
	 * @return
	 */
	public static String getMessageAllErrTableName(OriginalMessage message){
		return ErrorMessageUtil.getErrTableInfo(message.getMessageErrMap());
	}
	/**
	 * 返回source异常涉及的表名
	 * @return
	 */
	public static String getMessageAllErrCode(OriginalMessage message){
		return ErrorMessageUtil.getErrCode(message.getMessageErrMap());
		
	}
	
	/**
	 * 返回source信息
	 * @return
	 */
	public static String getMessageAllErrMessage(OriginalMessage message){
		return ErrorMessageUtil.getErrMessage(message.getMessageErrMap());
	}
	
	//----------------------
	/**
	 * 提取最后出现的信息信息
	 * @return<物理表名，异常CODE>
	 */
	public static String getLastPhysicalErrTableName(OriginalMessage message){
		return ErrorMessageUtil.getLastTableInfo(message.getPhysicalErrMap());
	}
	
	public static String getLastSummaryErrTableName(OriginalMessage message){
		return ErrorMessageUtil.getLastTableInfo(message.getSummaryErrMap());
	}
	/**
	 * 提取最后出现的异常代码
	 * @return
	 */
	public static String getLastPhysicalErroCode(OriginalMessage message){
		return ErrorMessageUtil.getLastErrorCode(message.getPhysicalErrMap());
	}
	
	public static String getLastSummaryErroCode(OriginalMessage message){
		return ErrorMessageUtil.getLastErrorCode(message.getSummaryErrMap());
	}
	/***
	 * 提取最后出现的异常消息
	 * @return
	 */
	public static String getLastPhysicalErrorMessage(OriginalMessage message){
		return ErrorMessageUtil.getLastErrorMessage(message.getPhysicalErrMap());
	}
	
	public static String getLastSummaryErrorMessage(OriginalMessage message){
		return ErrorMessageUtil.getLastErrorMessage(message.getSummaryErrMap());
	}
	//------------
	/**
	 * 提取最后出现的信息信息
	 * @return<物理表名，异常CODE>
	 */
	public static String getLastSourceErrTableName(OriginalMessage message){
		return ErrorMessageUtil.getLastTableInfo(message.getSourceErrMap());
	}
	/**
	 * 提取最后出现的异常代码
	 * @return
	 */
	public static String getLastSourceErroCode(OriginalMessage message){
		return ErrorMessageUtil.getLastErrorCode(message.getSourceErrMap());
	}
	/***
	 * 提取最后出现的异常消息
	 * @return
	 */
	public static String getLastSourceErrorMessage(OriginalMessage message){
		return ErrorMessageUtil.getLastErrorMessage(message.getSourceErrMap());
	}
	//----------
	/**
	 * 提取最后出现的信息信息
	 * @return<物理表名，异常CODE>
	 */
	public static String getLastMessageErrTableName(OriginalMessage message){
		return ErrorMessageUtil.getLastTableInfo(message.getMessageErrMap());
	}
	/**
	 * 提取最后出现的异常代码
	 * @return
	 */
	public static String getLastMessageErroCode(OriginalMessage message){
		return ErrorMessageUtil.getLastErrorCode(message.getMessageErrMap());
	}
	/***
	 * 提取最后出现的异常消息
	 * @return
	 */
	public static String getLastMessageErrorMessage(OriginalMessage message){
		return ErrorMessageUtil.getLastErrorMessage(message.getMessageErrMap());
	}
	/**
	 * 是否存在异常
	 * @param message
	 * @return
	 */
	public static boolean hasError(OriginalMessage message){
		int m=getErrNum(message.getMessageErrMap());
		int s=getErrNum(message.getSourceErrMap());
		int p=getErrNum(message.getPhysicalErrMap());
		int num=m+s+p;
		if(num>0){
			return true;
		}
		return false;
	}
	/**
	 * 判断是否存在某个异常代码
	 * @param message
	 * @param errorCode
	 * @return
	 */
	public static boolean hasErrorCode(OriginalMessage message,String errorCode){
		String m=getErrCode(message.getMessageErrMap());
		String s=getErrCode(message.getSourceErrMap());
		String p=getErrCode(message.getPhysicalErrMap());
		if(m.contains(errorCode)){
			return true;
		}
		if(s.contains(errorCode)){
			return true;
		}
		if(p.contains(errorCode)){
			return true;
		}
		return false;
	}
	/**
	 * 根据errorCode提取errorMessage
	 * @param message
	 * @param errorCode
	 * @return
	 */
	public static String getErrorMessageByErrorCode(OriginalMessage message,String errorCode){
		LinkedHashMap<String, Tuple2<String, String>> map=message.getMessageErrMap();
		for(String tableInfo:map.keySet()){
			Tuple2<String, String> error=map.get(tableInfo);
			if(errorCode.equals(error._1)){
				return error._2;
			}
		}
		
		map=message.getSourceErrMap();
		for(String tableInfo:map.keySet()){
			Tuple2<String, String> error=map.get(tableInfo);
			if(errorCode.equals(error._1)){
				return error._2;
			}
		}
		
		map=message.getPhysicalErrMap();
		for(String tableInfo:map.keySet()){
			Tuple2<String, String> error=map.get(tableInfo);
			if(errorCode.equals(error._1)){
				return error._2;
			}
		}
		return "";
	}
	/**
	 * 提取所有的errorCode
	 * @param message
	 * @return
	 */
	public static String getAllErrorCode(OriginalMessage message){
		String m=getErrCode(message.getMessageErrMap());
		String s=getErrCode(message.getSourceErrMap());
		String p=getErrCode(message.getPhysicalErrMap());
		StringBuffer sb=new StringBuffer("");
		if(!StringUtils.isEmpty(m)){
			sb.append(m);
			sb.append(",");
		}
		if(!StringUtils.isEmpty(s)){
			sb.append(s);
			sb.append(",");
		}
		if(!StringUtils.isEmpty(p)){
			sb.append(p);
			sb.append(",");
		}
		if(StringUtils.isEmpty(sb.toString())){
			return "";
		}
		String result=sb.toString().substring(0, sb.toString().length()-1);
		return result;
	}
	/**
	 * 提取所有的errorMessage
	 * @param message
	 * @return
	 */
	public static String getAllErrorMessage(OriginalMessage message){
		String m=getErrMessage(message.getMessageErrMap());
		String s=getErrMessage(message.getSourceErrMap());
		String p=getErrMessage(message.getPhysicalErrMap());
		String sum=getErrMessage(message.getSummaryErrMap());
		StringBuffer sb=new StringBuffer("");
		if(!StringUtils.isEmpty(m)){
			sb.append(m);
			sb.append(",");
		}
		if(!StringUtils.isEmpty(s)){
			sb.append(s);
			sb.append(",");
		}
		if(!StringUtils.isEmpty(p)){
			sb.append(p);
			sb.append(",");
		}
		if(!StringUtils.isEmpty(sum)){
			sb.append(sum);
			sb.append(",");
		}
		if(StringUtils.isEmpty(sb.toString())){
			return "";
		}
		String result=sb.toString().substring(0, sb.toString().length()-1);
		return result;
	}
	/**
	 * 获取error的数量
	 * @param message
	 * @return
	 */
	public static int getAllErrorNum(OriginalMessage message){
		int m=getErrNum(message.getMessageErrMap());
		int s=getErrNum(message.getSourceErrMap());
		int p=getErrNum(message.getPhysicalErrMap());
		int num=m+s+p;
		return num;
	}
}

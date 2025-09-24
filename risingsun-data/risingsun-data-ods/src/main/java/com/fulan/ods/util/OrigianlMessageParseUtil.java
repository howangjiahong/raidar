package com.fulan.ods.util;

import java.util.List;

import com.fulan.core.base.util.RegexUtil;
import com.fulan.ods.constants.JsonParsingConstants;
import com.fulan.ods.model.OriginalMessage;

public class OrigianlMessageParseUtil {
	/**
     * 获取异常json的tablename名称
     * 如果已经解析完毕直接返回
     * 如果解析失败使用正则表达式解析
     * @return
     */
    public static String getExceptionTableName(OriginalMessage originalMessage) {
    	return getExceptionValue(originalMessage.getOriMessageJson(),JsonParsingConstants.RGEX_TABLENAME);
    }
    
    public static String getExceptionTableName(String json) {
    	return getExceptionValue(json,JsonParsingConstants.RGEX_TABLENAME);
    }
    public static String getExceptionValue(String json,String regx){
    	 try{
             String rgex=regx;
             List<String> lists = RegexUtil.getSubUtil(json,rgex);
             if(lists!=null&&lists.size()>0){
                 return lists.get(0);
             }
             return "";
         }
         catch(Exception ex){
             return "";
         }
    }
    
    
}

package com.fulan.core.base.util;

import java.util.List;
import com.alibaba.fastjson.JSONObject;

public class JsonParsingUtil {
	/**
	 * 从JSONObject提取name对应的value
	 * @param obj
	 * @param name
	 * @return
	 */
	public static String getValueFromJson(JSONObject obj,String name){
		String value=obj.getString(name);
		if(StringHelper.isEmpty(value)){
			value=obj.getString(name.toLowerCase());
		}
		if(StringHelper.isEmpty(value)){
			value="";
		}
		return value;
	}
	/**
	 * 从JSONObject提取name对应的value
	 * @param obj
	 * @param name
	 * @param otherName 别名
	 * @return
	 */
	public static String getValueFromJson(JSONObject obj,String name,String otherName){
		String value=getValueFromJson(obj,name);
		if(StringHelper.isEmpty(otherName)){
			return value;
		}
		if(StringHelper.isEmpty(value)){
			value=getValueFromJson(obj,otherName);
		}
		return value;
	}
	
	/**
	 * 根据正则表达式从JSON中提取数据
	 * 如果正常值不为空 直接返回，否则正则表达式解析
	 * @param json
	 * @param regx 正则表达式
	 * @return
	 */
	public static String getValueToJson(String json,String regx) {
		try{
			String rgex=regx;
			List<String> lists =RegexUtil.getSubUtil(json,rgex);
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

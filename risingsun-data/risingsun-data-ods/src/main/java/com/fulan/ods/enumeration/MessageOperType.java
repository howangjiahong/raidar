package com.fulan.ods.enumeration;

import java.util.HashMap;
import java.util.Map;

/**
 * 消息数据操作类型
 * @author dave
 *
 */
public enum MessageOperType {
	CREATE("I"),//新增
	UPDATE("U"),//修改
	DELETE("D"),//删除
	;
	
	private String value;
	private static Map<String,MessageOperType> allOperType = new HashMap<String,MessageOperType>();
	static {
		for(MessageOperType value:MessageOperType.values()){
			allOperType.put(value.getValue(), value);
		}
	}
	
	private MessageOperType(String value){
		this.value = value;
	}

	public String getValue() {
		return value;
	}
	
	public static MessageOperType getOperTypeByValue(String v){
		return allOperType.get(v);
	}
	
}

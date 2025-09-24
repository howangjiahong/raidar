package com.fulan.ods.enumeration;

import java.util.HashMap;
import java.util.Map;

/**
 * 消息数据操作类型
 * @author dave
 *
 */
public enum MessageOperTypeEnum {
	CREATE("I"),//新增
	UPDATE("U"),//修改
	DELETE("D"),//删除
	;
	
	private String value;
	private static Map<String, MessageOperTypeEnum> allOperType = new HashMap<String, MessageOperTypeEnum>();
	static {
		for(MessageOperTypeEnum value: MessageOperTypeEnum.values()){
			allOperType.put(value.getValue(), value);
		}
	}
	
	private MessageOperTypeEnum(String value){
		this.value = value;
	}

	public String getValue() {
		return value;
	}
	
	public static MessageOperTypeEnum getOperTypeByValue(String v){
		return allOperType.get(v);
	}
	
}

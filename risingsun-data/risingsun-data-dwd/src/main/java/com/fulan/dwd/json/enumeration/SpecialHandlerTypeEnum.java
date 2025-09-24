package com.fulan.dwd.json.enumeration;

import java.util.HashMap;
import java.util.Map;

public enum SpecialHandlerTypeEnum {
	DEFAULT("default"),
	GROUP("group");
	
	private String value;
	
	private static Map<String, SpecialHandlerTypeEnum> allHanldeType = new HashMap<String, SpecialHandlerTypeEnum>();
	static {
		for(SpecialHandlerTypeEnum value: SpecialHandlerTypeEnum.values()){
			allHanldeType.put(value.getValue(), value);
		}
	}
	
	private SpecialHandlerTypeEnum(String value){
		this.value = value;
	}

	public String getValue() {
		return value;
	}
	
	public static SpecialHandlerTypeEnum getHalderTypeByValue(String v){
		return allHanldeType.get(v);
	}
}

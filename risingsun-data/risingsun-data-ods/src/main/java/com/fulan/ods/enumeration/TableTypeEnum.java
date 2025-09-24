package com.fulan.ods.enumeration;

import java.util.HashMap;
import java.util.Map;

public enum TableTypeEnum {
	ORI_SOURCE("ORI_SOURCE"),
	SOURCE("SOURCE"),
	SOURCE_INDEX("SOURCE_INDEX"),
	SOURCE_INC("SOURCE_INC"),
	
	PHYSIC("PHYSIC"),
	MESSAGE("MESSAGE"),
	PHYSIC_INDEX("PHYSIC_INDEX");
	
	private String value;
	private static Map<String, TableTypeEnum> allTableTypes = new HashMap<String, TableTypeEnum>();
	static {
		for(TableTypeEnum value: TableTypeEnum.values()){
			allTableTypes.put(value.getValue(), value);
		}
	}
	
	private TableTypeEnum(String value){
		this.value = value;
	}

	public String getValue() {
		return value;
	}
	
	public static TableTypeEnum getTableTypeByValue(String v){
		return allTableTypes.get(v);
	}
}

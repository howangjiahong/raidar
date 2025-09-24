package com.fulan.dwd.enumeration;

import java.util.HashMap;
import java.util.Map;

public enum RecordStatus {
	EXPIRE("exp"),//失效
	EFFECT("eff")//生效
	;
	
	private String value;
	private static Map<String,RecordStatus> allStatus = new HashMap<String,RecordStatus>();
	static {
		for(RecordStatus value:RecordStatus.values()){
			allStatus.put(value.getValue(), value);
		}
	}
	
	private RecordStatus(String value){
		this.value = value;
	}

	public String getValue() {
		return value;
	}
	
	public static RecordStatus getStatusByValue(String v){
		return allStatus.get(v);
	}
}

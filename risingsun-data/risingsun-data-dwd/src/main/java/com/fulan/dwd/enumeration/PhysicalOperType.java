package com.fulan.dwd.enumeration;

import java.util.HashMap;
import java.util.Map;

public enum PhysicalOperType {
	INSERT("0"), UPDATE("1"), DELETE("2");
	private String value;
	private static Map<String, PhysicalOperType> allTableTypes = new HashMap<String, PhysicalOperType>();
	static {
		for (PhysicalOperType value : PhysicalOperType.values()) {
			allTableTypes.put(value.getValue(), value);
		}
	}

	private PhysicalOperType(String value) {
		this.value = value;
	}

	public String getValue() {
		return value;
	}

	public static PhysicalOperType getTableTypeByValue(String v) {
		return allTableTypes.get(v);
	}
}

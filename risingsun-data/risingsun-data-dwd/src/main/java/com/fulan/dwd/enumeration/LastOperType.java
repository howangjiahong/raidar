package com.fulan.dwd.enumeration;

import java.util.HashMap;
import java.util.Map;

public enum LastOperType {
	INSERT1("0"),INSERT2("1"), UPDATE("2"),UPDATE1("3"), DELETE1("4"),DELETE2("5"),DELETE3("6");
	private String value;
	private static Map<String, LastOperType> allTableTypes = new HashMap<String, LastOperType>();
	static {
		for (LastOperType value : LastOperType.values()) {
			allTableTypes.put(value.getValue(), value);
		}
	}

	private LastOperType(String value) {
		this.value = value;
	}

	public String getValue() {
		return value;
	}

	public static LastOperType getTableTypeByValue(String v) {
		return allTableTypes.get(v);
	}
	public String getOperType(){
		switch (this) {
		case INSERT1:
			return "I";
		case INSERT2:
			return "I";
		case UPDATE:
			return "U";
		case UPDATE1:
			return "U";
		case DELETE1:
			return "D";
		case DELETE2:
			return "D";
		case DELETE3:
			return "D";
		default:
			return null;
	}
  }
}

package com.fulan.dwd.enumeration;

import java.util.HashMap;
import java.util.Map;

public enum PhysicalPriorityType {
	//0 无优先级，1 客户信息优先级 ，2 保单信息优先级,3团客优先级覆盖
	NONE("0"), CUST("1"), POLICY("2"),CORP("3");
	private String value;
	private static Map<String, PhysicalPriorityType> allPhysicalPriorityTypes = new HashMap<String, PhysicalPriorityType>();
	static {
		for (PhysicalPriorityType value : PhysicalPriorityType.values()) {
			allPhysicalPriorityTypes.put(value.getValue(), value);
		}
	}

	private PhysicalPriorityType(String value) {
		this.value = value;
	}

	public String getValue() {
		return value;
	}

	public static PhysicalPriorityType getPhysicalPriorityValue(String v) {
		return allPhysicalPriorityTypes.get(v);
	}
}

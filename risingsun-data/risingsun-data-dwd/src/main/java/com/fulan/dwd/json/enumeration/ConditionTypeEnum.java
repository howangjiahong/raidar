package com.fulan.dwd.json.enumeration;

public enum ConditionTypeEnum {
	GROUP("group"), 
	SIMPLE("simple");
	
	private String conditionType;

	public String getConditionType() {
		return conditionType;
	}
	
	private ConditionTypeEnum(String conditionType) {
		this.conditionType = conditionType;
	}
	
	public static ConditionTypeEnum getConditionTypeEnum(String conditionType) {
		for (ConditionTypeEnum conditionTypeEnum : ConditionTypeEnum.values())
			if (conditionTypeEnum.getConditionType().equals(conditionType))
				return conditionTypeEnum;
		return null;
	}
}

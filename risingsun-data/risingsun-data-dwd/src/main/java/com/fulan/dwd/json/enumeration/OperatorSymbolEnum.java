package com.fulan.dwd.json.enumeration;

/**
 * 物理表配置中conditionList中的condition通过该枚举值连接起来
 * and 与
 * or 或
 * wz
 */
public enum OperatorSymbolEnum {
	AND("and"),
	OR("or");
	

	private String conditionType;

	public String getConditionType() {
		return conditionType;
	}
	
	private OperatorSymbolEnum(String conditionType) {
		this.conditionType = conditionType;
	}
	
	public static OperatorSymbolEnum getOperatorSymbolEnum(String conditionType) {
		for (OperatorSymbolEnum operatorSymbolEnum : OperatorSymbolEnum.values())
			if (operatorSymbolEnum.getConditionType().equals(conditionType))
				return operatorSymbolEnum;
		return null;
	}
}

package com.fulan.dwd.json.model;

public enum JoinTypeEnum {
	LEFT("left"), RIGHT("right"), INNER("inner");
	private String type;
	
	public String getType() {
		return type;
	}

	public void setType(String type) {
		this.type = type;
	}

	private JoinTypeEnum(String type) {
		this.type = type;
	}
	
	public static JoinTypeEnum getJoinTypeEnum(String type) {
		for (JoinTypeEnum joinTypeEnum : JoinTypeEnum.values()) 
			if (joinTypeEnum.getType().equals(type))
				return joinTypeEnum;
		return null;
	}
}

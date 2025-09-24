package com.fulan.ods.enumeration;
/**
 * 数据类型枚举 用于filter和where
 * @author Administrator
 *
 */
public enum DataTypeEnum {
	STRING("String"), 
	NUMBER("Number"),
	/* 代码中多处未进行FLOAT,DOUBLE */
	FLOAT("float"), DOUBLE("double"),
	
	DATE("Date");
	
	private String dataType;
	

	public String getDataType() {
		return dataType;
	}
	
	private DataTypeEnum(String dataType) {
		this.dataType = dataType;
	}
	
	public static DataTypeEnum getDataTypeEnum(String dataType) {
		for (DataTypeEnum conditionTypeEnum : DataTypeEnum.values())
			if (conditionTypeEnum.getDataType().equals(dataType))
				return conditionTypeEnum;
		return null;
	}
}

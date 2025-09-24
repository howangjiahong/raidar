package com.fulan.dwd.util;

import java.io.Serializable;

import com.fulan.core.base.constants.Constants;

public class PhysicalTableNameUtil implements Serializable{
	
	private static final long serialVersionUID = -6257219909105993173L;

	public static String getPhysicalHBaseTableName(String tableName){
		String htableName=Constants.DEST_PARTION+tableName.toUpperCase();
		return htableName;
	}
}

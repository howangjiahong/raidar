package com.fulan.dws.util;

import java.io.Serializable;

import com.fulan.core.base.constants.Constants;

public class SummaryTableNameUtil implements Serializable{
	
	private static final long serialVersionUID = 1788391541497448439L;

	public static String getSummaryHBaseTableName(String tableName){
		String htableName=Constants.DWS_PARTION+tableName.toUpperCase();
		return htableName;
	}
}

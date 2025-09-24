package com.fulan.ods.util;

import java.io.Serializable;

import com.fulan.core.base.constants.Constants;

public class SourceTableNameUtil implements Serializable{

	private static final long serialVersionUID = 3110326034554654747L;
	/**
	 * 获取source的表名
	 * @param sysCode
	 * @param tableName
	 * @return
	 */
	public static String getSourceHBaseTableName(String sysCode,String tableName){
		String htableName=Constants.SOURCE_PARTION + sysCode.toUpperCase() +
				Constants.SPLIC_TOPIC +tableName;
		return htableName;
	}
	/**
	 * 获取source_index的表名
	 * @param sysCode
	 * @param tableName
	 * @return
	 */
	public static String getSourceIndexHBaseTableName(String sysCode,String tableName){
		String htableName = Constants.INDEX_PARTION +"IDX_"+ sysCode + Constants.SPLIC_TOPIC +tableName;
		return htableName;
	}
	/**
	 * 获取index_m的的表名
	 * @param sysCode
	 * @param tableName
	 * @return
	 */
	public static String getIndexMTableName(String sysCode,String tableName){
		String putTableName =Constants.INDEX_PARTION+ "IDX_"+sysCode.toUpperCase() + "_"+tableName.toUpperCase()+"_INDEX_M";
		return putTableName;
	}
}

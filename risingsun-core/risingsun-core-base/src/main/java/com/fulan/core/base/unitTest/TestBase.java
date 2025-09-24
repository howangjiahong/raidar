package com.fulan.core.base.unitTest;

import com.fulan.core.base.constants.Constants;

/**
 * 单元测试
 * @author Administrator
 *
 */
public class TestBase {
	static{
		System.setProperty("env", "local");
	}

	/**
	 * 获取physical的表名
	 * @param
	 * @param tableName
	 * @return
	 */
	protected String getPhysicalHBaseTableName(String tableName){
		String htableName=Constants.DEST_PARTION+tableName;
		return htableName;
	}

	
	protected String getSummaryHBaseTableName(String tableName){
		String htableName=Constants.DWS_PARTION+tableName;
		return htableName;
	}
}

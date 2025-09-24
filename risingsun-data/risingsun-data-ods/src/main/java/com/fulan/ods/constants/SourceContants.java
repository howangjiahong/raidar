package com.fulan.ods.constants;


import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;

import java.math.BigDecimal;

public class SourceContants {
	public static String ROWKEY_SEP = "|";
	public static String EFFECTIVE="effective";
	public static String OPERATE_TYPE="operateType";
	public static String UNDERLINE_JOIN = "_";
	
	public static String SRC_CUST_ID_SEP = "*||*";
	public static String CNAME_OP_TS = "op_ts";
	public static String CNAME_SCN = "scn";
	public static String CNAME_ETL_CRT_TM = Constants.ETL_CRT_TM;
	public static String CNAME_ETL_UPT_TM = "etl_upt_tm";
	/** 个团 是否团单 否 */
	public final static String FIELDMAPPING_IS_NOT_GRP = "0";
	/** 团单 */
	public final static String FIELDMAPPING_IS_GRP = "1";
	public static String TABLE_SEP = ".";
	public static BigDecimal MAX_NUM_FOR_MINUS = new BigDecimal("9999999999999999");
	/**
	 * 创建before对象的标记
	 */
	public final static String CREATE_BEFORE_OBJECT="BEFORE";
	public static void main(String[] args) {
		PrintLogUtil.println(System.getProperty("user.dir"));
	}
}

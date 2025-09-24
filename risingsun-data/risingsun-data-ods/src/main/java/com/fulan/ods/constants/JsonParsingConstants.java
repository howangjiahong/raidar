package com.fulan.ods.constants;

import java.io.Serializable;

import com.fulan.core.base.constants.Constants;

public class JsonParsingConstants implements Serializable{
	public final static String OWNER = Constants.OWNER;
	//该字段针对无主键的流水数据，第一遍入家园的时候，系统生成uuid值，同时，在数据入message表的时候，将$uuid保存到json中，防止数据重投当做一条新的数据来保存。
	public final static String UUID_KEY = "$uuid";	
	public final static String SOURCESYSTEM = Constants.SRC_SYS;					//表名
	public final static String TABLE = Constants.TABLENAME;					//表名
	public final static String SCN = Constants.SCN;
	public final static String SCN_ORIGINAL =Constants.SCN_ORIGINAL;
	public final static String PRIORITY_ORIGINAL ="priority_original";
	public final static String SEQ_ID = Constants.SEQ_ID;
	public final static String TRANID = Constants.TRANID;
	public final static String OPERATION_TYPE = Constants.OP_TYPE_DSG;				//操作类型
	public final static String OP_TS = Constants.OP_TS_DSG;
	public final static String AFTER_COLUMNINFO_DSG = "afterColumnList";		//列详情		
	public final static String COLUMNINFO_DSG = "columnList";	
	public final static String BEFORE_COLUMNINFO_DSG = "beforeColumnList";
	public final static String COLUMNNAME_DSG = Constants.COLUMNNAME_DSG;		//列名
	public final static String COLUMNVALUE_DSG = Constants.COLUMNVALUE_DSG;		//列值
	public final static String COLUMN_RETRYTIMES = "retryTimes";
	public final static String LOADER_TIME=Constants.LOADERTIME;//投递时间
	public final static String PROCESSSTARTTIME_NAME="processStartTime";//处理开始时间 yuhaipeng
	public final static String ROW_ID=Constants.ROWID;//DSG添加的数据全局唯一标示
	public final static String CT_ERROR_TYPE_NAME="ct_error_type";//异常表重新投递标志 表示此消息时来源于异常表的数据重新投递
	public final static String CT_ERROR_CODE_NAME="ct_error_code";//异常表重新投递代码 表示此消息时来源于异常表的数据重新投递
	public final static String CT_EXCEPTION_KEY_NAME="ct_exception_key";//异常表的主键
	public final static String CT_NUM_NAME="ct_num";//重发次数
	public final static String CT_SOURCE_EXCEPTION_NAME="ct_source_exception";//source异常标识
	public final static String RK_CHANGE_MARK = "rk_change_mark";
	public static final String PRIORITY =Constants.PRIORITY;
	public static final String MESS_KEY = "mess_key";
	public static final String MESS_BEFORE_KEY = "mess_before_key";
	public static final String INDEX_M_KEY = "index_m_key";
	public static final String SOURCE_KEY = "source_key";
	public static final String ETL_UPD_TM = Constants.ETL_UPD_TM;
	public static final String EFFECTIVE =Constants.EFFECTIVE;
	

	public static final String RGEX_LOADERTIME="\"loaderTime\":\"(.*?)\"";
	public static final String RGEX_ROWID="\"rowid\":\"(.*?)\"";
	public static final String RGEX_SCN="\"scn\":\"(.*?)\"";
	public static final String RGEX_SEQID="\"seqid\":\"(.*?)\"";
	
	public static final String RGEX_TABLENAME="\"tableName\":\"(.*?)\"";

	public static final String RGEX_DMGRPROCESSSTARTTIME = "\"dmgrProcessStartTime\":\"(.*?)\"";
	public static final String RGEX_DMGRPROCESSENDTIME = "\"dmgrProcessEndTime\":\"(.*?)\"";
	public static final String RGEX_OGNSYSCODE = "\"sysCode\":\"(.*?)\"";
	public static final String RGEX_OGNOFFSET = "\"ognOffset\":\"(.*?)\"";
	public static final String RGEX_OGNPARTITION = "\"ognPartition\":\"(.*?)\"";
	public static final String RGEX_OGNTOPIC = "\"ognTopic\":\"(.*?)\"";
	public static final String RGEX_OPTS="\"opTs\":\"(.*?)\"";

	public static final String AFTER_COLUMN_LIST_ARRAY = "\"afterColumnList\":[{";
	public static final String AFTER_COLUMN_LIST_OBJECT ="\"afterColumnList\":{";

	public static final String COLUMN_LIST_ARRAY = "\"columnList\":[{";
	public static final String COLUMN_LIST_OBJECT = "\"columnList\":{";

	public static final String BEFORE_COLUMN_LIST_ARRAY = "\"beforeColumnList\":[{";
	public static final String BEFORE_COLUMN_LIST_OBJECT ="\"beforeColumnList\":{";


}

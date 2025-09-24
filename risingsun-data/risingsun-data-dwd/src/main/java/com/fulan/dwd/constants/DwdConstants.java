package com.fulan.dwd.constants;

import com.fulan.core.base.constants.Constants;

public class DwdConstants {
    public final static String CUST_ID_FOR_PEIZHI = "${cust_id}";
    public static final String SCN_LOCK_PRI="scn_tab_";
    public static final String SK_LOCK_PRI = "sk_tab_";
    public static String CT_EXKEY_PRI="ct_exkey_";
    public static String TECH_COL_UPDATE_SYS =Constants.UPD_SYS;
    public static String TECH_COL_SRC_SYS = "src_sys";
    public static String TECH_COL_ETL_CRT_TM = Constants.ETL_CRT_TM;
    public static String TECH_COL_ETL_UPD_TM = Constants.ETL_UPD_TM;
    public static String TECH_COL_IS_DEL = "is_del";
    /**
     * 请求的数据对应的表对应的别名
     */
    public static String TECH_COL_REQUEST_TB="etl_req_tb";
    /**
     * 请求数据来源的opts时间
     */
    public static String TECH_COL_REQUEST_TM="etl_req_tm";
    /**
     * 请求数据的loadertime
     */
    public static String TECH_COL_REQUEST_LOADERTIME=Constants.TECH_COL_REQUEST_LOADERTIME;
    /**
     * 请求数据的OPTS
     */
    public static String TECH_COL_REQUEST_OPTS=Constants.TECH_COL_REQUEST_OPTS;
    /*
    persistPhysicalRecord中columnMap中的部分字段名字常量
     */
    public static final String TABLE_NAME="tableName";
    public static final String ROW_KEY_NAME=Constants.ROW_KEY_NAME;
    public static final String OPERATE_TYPE_NAME="operateType";


}

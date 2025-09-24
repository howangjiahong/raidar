package com.fulan.core.base.constants;

import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.ResourceUtil;
import com.fulan.core.base.util.PrintLogUtil;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.xml.bind.PropertyException;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Properties;
import java.util.Arrays;

/**
 * @Author Yunxuan.Fan
 * @Description //全局常量配置信息
 * @Date 10:31 2020/8/18
 **/
public class Constants {
	protected static Logger logger = LoggerFactory.getLogger(Constants.class);
	static Properties properties = new Properties();
	static{
		String env = System.getProperty("env",Constants.ENVPRONAME);
		String path = "";
		if(Constants.ENVPRONAME.equals(env)||Constants.ENVDEVNAME.equals(env)){
			path = "config/constants.properties";
		}else if(Constants.ENVLOCALNAME.equals(env)){
			path = "config/constants/"+env+"/constants.properties";
		}
		properties = ResourceUtil.loadPropertiesConfig(properties, "constants.properties",path);
		//PrintLogUtil.println("====>constants.properties start load ,the external configuration of the database is read successfully.<====");
		if(properties.isEmpty()){
			try {
				throw  new PropertyException("====> constants.properties load fail,the Properties is empty,env:"+env+" ..<====");
			} catch (PropertyException e) {
				// e.printStackTrace();
			}
		}
	}

	/**
	 * 大案的三个时间 报案时间 交强险立案时间 商业险立案时间
	 */
	public final static String REPORT_TIME = "report_time";
	public final static String CLAIM_TIME = "claimdate";


	public final static String ROOT_PATH = "root.path";
	public final static String FILES = "files";
	public final static String SERVICE_NAME = "service.name";
	public final static String APP_NAME = "app.name";
	public final static String MASTER = "master";
	public final static String MAX_POLL_RECORDS = "max.poll.records";
	public static final String ROW_KEY_NAME="rowkey";
	// 环境名称
	public final static String ENVLOCALNAME = "local";
	public final static String ENVDEVNAME = "dev";
	public final static String ENVPRONAME = "pro";
	public final static String ENVPRONAME_TEST = "pro_test";
	public final static String ENV = "env";
	public final static String ROWLOCK="rowlock";
	public final static String WITH_NUM="_num";
	public final static String G_JJZ_START = "810000";
	public final static String A_JJZ_START = "820000";
	public final static String TW_JJZ_START = "830000";
	public final static String TW_JZZ = "647";
	public final static String GA_JZZ = "646";
	public final static String ORI_JZZ = "645";

	public final static String DEFALUT_SCN="0000000000000000000000000";

	public final static String PROCESSSTARTTIME="processStartTime";//处理开始时间 yuhaipeng
	public final static String LOADERTIME="loaderTime";//投递时间
	public final static String ROWID="rowid";//DSG添加的数据全局唯一标示
	public final static String MESSAGEKEY="messagekey";
	public final static String PRIMARYKEY="primarykey";//source主键字段不加md5前缀
	public final static String SCN_ORIGINAL="scn_original";//SCN号的原值
	public final static String MESSAGEUNIQUE_ID="messageUniqueID";//消息唯一标示 rowid|scn|seqid
	public final static String SEQ_ID="seqid";//seqid的值
	public final static String ORI_SEQ_ID="seqid_original";//seqid的值
	public final static String ORI_MESSAGE_JSON="ori_message_json";//seqid的值

	// hbase存储时，kafka数据的json对应信息：表名：TABLE_OGG,修改后数据：AFTER_OGG,修改前数据：BEFORE_OGG,变更类型（新增、变更、删除）：OP_TYPE_OGG
	public final static String AFTER_OGG = "after";
	public final static String BEFORE_OGG = "before";
	public final static String TABLE_OGG = "table";
//	public final static String OP_TYPE_OGG = "op_type";
//	public final static String OP_TS_OGG = "op_ts";
	public final static String RK_CHANGE_MARK = "rk_change_mark";

	// dsg属性
	public final static String TABLE_DSG = "tableName"; // 表名
	public final static String OP_TYPE_DSG = "operationType"; // 操作类型
	public final static String OP_TS_DSG = "opTs";
	public final static String COLUMNINFO_DSG = "columnListInfo"; // 列详情
	public final static String COLUMNNAME_DSG = "columnName"; // 列名
	public final static String COLUMNVALUE_DSG = "columnValue"; // 列值
	public final static String OPERATION_TYPE_COLNAME="operationType";
	/**
	 * WHERE_IS_TRUE_TARGET_SCN_COLNAME
	 * 触发此物理表删除的请求的物理表的targetScn字段名
	 */
	public final static String WIT_T_SCN_NAME="WIT_T_SCN_NAME";
	/**
	 * 触发此物理表删除的请求的物理表的targetScn字段值
	 */
	public final static String WIT_T_SCN_VALUE="WIT_T_SCN_VALUE";
	/**
	 * 触发此物理表删除的请求表的表名
	 */
	public final static String WIT_R_TABLENAME="WIT_R_TABLENAME";
	/**
	 * 触发此物理表删除的请求表的主键
	 */
	public final static String WIT_R_SK="WIT_R_SK";
	/**
	 * 触发此物理表删除的请求表的数据版本
	 */
	public final static String WIT_R_SCN="WIT_R_SCN";
	/**
	 * 触发吃物理表删除操作的时间
	 */
	public final static String WIT_R_TM="WIT_R_TM";
	public final static String ROW_KEY="key";
	public final static String UPD_SYS = "etl_sys_cd";//"upd_sys";// 更新系统
	public final static String SRC_SYS = "src_sys";// 源系统
	public final static String SRC_TB = "src_tb";// 源系统
	public final static String CRT_TM = "crt_tm";// 创建时间
	public final static String UPD_TM = "upd_tm";// 更新时间
	public final static String ISLEGAL="is_legal";//字段的值是否有效
	public final static String BEG_TM = "beg_tm";// 有效开始时间
	public final static String END_TM = "end_tm";// 有效结束时间
	public final static String END_TM_DEFTVAL = "3000-12-31 00:00:00.000";// 有效结束时间
	public final static String BEG_TM_DEFTVAL="1990-01-01 00:00:00.000";// 有效开始时间
	public final static String ROW_LOCK_LONG = "rowlock_long";// 行级锁
	public final static String ROW_LOCK_VIEW = "rowlockStr";// 对rowlock进行编译成string存储，只用于测试环境查看值
	public final static String ROW_LOCK_VALUE = "0";// 行级锁值
	public final static String IS_VALID = "is_valid";// 更新时间
	public final static String HISRECORD_STATUS = "his_status";// 历史记录状态
	public final static String HISRECORD_STATUS_VALUE_EFF = "eff";// 历史记录状态
	public final static String HISRECORD_STATUS_VALUE_EXP = "exp";// 历史记录状态
	public final static String EFFDATE = "beg_tm";// 历史记录失效时间
	public final static String EXPDATE = "end_tm";// 历史记录生效时间
	public final static String JY_EFFDATE = "effdate";// 历史记录失效时间
	public final static String JY_EXPDATE = "expdate";// 历史记录生效时间
	public final static String FILTER_NOTIN = "notin";// 过滤字段条件-notin
	public final static String FILTER_LIKE = "like";// 过滤字段条件-like
	public final static String FILTER_SPLIT = "\\+";
	public final static String ISPHYFLAG = "isPhyFlag";
	public final static String ISPHYFLAG_TRUE = "true";
	public final static String ISPHYFLAG_FALSE = "false";
	public final static String OP_TS_ORIGINAL="op_ts_original";//op_ts_原值
	public final static String PRIORITY = "priority"; 			//同组优先级
	public final static String SENDDATA_DELIMITER="_KFKFL_";
	public static List<String> maxScnPriorityList = Arrays.asList("~A01","~A02","~B01","~B02","~C01","~C02","~000");
	/**
	 * hbase表，默认列族名
	 */
	public final static String HBASE_TABLES_FAMILY = "pi";
	public final static String EX = "EX_";
	public final static String SLPIT = "*||*";
	public final static String COMMA = ",";
	public final static String HBASE_NAME = "name";
	public final static String HBASE_SEQ = "seq";
	public final static String HBASE_SRC_SYS = "src_sys";
	public final static String HBASE_SRC_TAB = "src_tab";
	public final static String HBASE_HIS_PRE = "HIS_";// 物理表历史表前缀
	public final static String HBASE_LOG_DEF = "_log";// 表描述字段后缀
	public static final String ALIAS_TABLE_SEG_SYMBOL = "\\.";
	public static final String SCN_LOCK_PRI="scn_tab_";
	public static final String SK_LOCK_PRI = "sk_tab_";
	/**
	 * 操作类型
	 */
	public static final String OPERTYPE_LOCK_PRI = "opertype_tab_";
	public static final String OPERTYPE_LOCK_PRI_ORI = "ori_opertype_tab_";
	public static final String SCN_OPERTYPE_LOCK_PRI = "scn_opertype_tab_";
	public static final String EFFECTIVE="effective";
	// rowkey中的seq最大值
	public static final long ROWKEYSEQ = 999999999999999L;
	// 最大失效时间
	public static final long MAXEXPDATE = 99991231235959L;

	public static final String STR_MAX_DATE = END_TM_DEFTVAL;

	public static final String DEFAULT_HISTORY_OP_TS = "2018-01-01 00:00:00.000";

	public static final long DEFAULT_OP_TS_DATE = DateUtil.dateUnified(Constants.DEFAULT_HISTORY_OP_TS).getTime();
	// json配置文件主键标识
	public final static String HBASEJSON_ROWKEY = "rowkey";
	// json配置文件主键拼接字符
	public final static String HBASEJSON_SPLIT = "\\+";
	public final static String SPLIC_TABLENAME = "_";
	public final static String SPLIC_TOPIC = "_";
	public final static String RN_SIGN = "_jy_br_jy_";
	public final static String TRANSFORM_SYSTEM = "system";
	public final static String TRANSFORM_TABLE = "table";
	public final static String TRANSFORM_DATA = "data";
	public final static String TRANSFORM_OPTTYPE = "opttype";
	public final static String EMPTY_STR = ""; // 返回空字符串
	public final static String SPACE = ""; // 返回空字符串
	public final static String KONG_GE = " "; // 返回空字符串


	public final static char WHITE_SPACE_CHAR=''; 	// 特殊的空白字符  (int) 59096

	public final static String ROWKEY_DEMILITER = "|";// 物理表rowkey分隔符
	public final static String ROWKEY_DEMILITER_FOR_SPLIT = "\\|";// 物理表rowkey分隔符
	public final static String TRANS_FLAG = "\\";// 源表特殊处理字段分隔符
	public final static String SRCCOLUMN_DEMILITER = "+";// 源表特殊处理字段分隔符（值相加）
	public final static String SRCCOLUMN_DOUBLEBAR = "||";// 源表特殊处理字段分隔符（字符串连接）
	public final static String SRCCOLUMN_SLANT = "/";// 源表特殊处理字段分隔符（值为空取下一个字段）
	public final static String SRCCOLUMN_SINGLEBAR = "|";// 单竖线
	public final static String VALIDATE_ENUM = "enum";// 参数表中验证字段枚举类型
	public final static String SRC_OPTTYPE_U = "U";// 源系统数据更新操作类型
	public final static String SRC_OPTTYPE_I = "I";// 源系统数据插入操作类型
	public final static String SRC_OPTTYPE_D = "D";// 源系统数据操作类型
	//public final static String SUFFIX_HISTORY_ROWKEY = "|900008768764040|99991231235959";
	//public final static String PHYSICAL_SUPPLY_PARTION = getProperty("PHYSICAL_SUPPLY_PARTION","d02_p_inc_supply:");// 物理表分区
	public final static String DEST_PARTION = getProperty("DEST_PARTION","CB_ZYY_ZHLP:");// 物理表分区
	public final static String DWS_PARTION = getProperty("DWS_PARTION","CB_ZYY_ZHLP:");// 汇总表分区
	public final static String SOURCE_PARTION = getProperty("SOURCE_PARTION","CB_ZJC:");// 贴源表分区
	//public final static String SOURCE_INC_PARTION = getProperty("SOURCE_INC_PARTION","d02_p_source_inc:");// 贴源表分区
	//public final static String SUSPEND_PARTION = getProperty("SUSPEND_PARTION","d02_p_suspend:");// 待处理表表分区
	public final static String INDEX_PARTION = getProperty("INDEX_PARTION","CB_ZYY_ZHLP:");// 索引表表分区
	//public final static String RELATION_PARTION = getProperty("RELATION_PARTION","d02_p_relation:");// 非主键关联索引表分区
	public final static String MESSAGE_PARTION = getProperty("MESSAGE_PARTION","CB_ZYY_ZHLP:");// 非主键关联索引表分区
	//public final static String JSON_PARTION = getProperty("JSON_PARTION","d02_p_json:");// 非主键关联索引表分区
	public final static String SOURCE_ROWKEY = getProperty("SOURCE_ROWKEY","source_rowkey");// 非主键关联索引表列名
	public final static String COMMON_DAO_1010_LOG = getProperty("COMMON_DAO_1010_LOG","d02_p_message:COMMON_DAO_1010_LOG" );
	public final static String COMMON_DAO_1010_TOPIC_PREFIX = getProperty("COMMON_DAO_1010_TOPIC_PREFIX", "JY_EXBS_");
	public final static String COMMON_DAO_1010_EXCEPTION = getProperty("COMMON_DAO_1010_EXCEPTION", "d02_p_message:COMMON_DAO_1010_EXCEPTION");
	public final static String COMMON_DAO_1010_LOG_TOPIC = getProperty("COMMON_DAO_1010_LOG_TOPIC","JY_COMMON_DAO_1010" );
	public final static String EXCEPTION_TOPIC_NAME = "EXCEPTION_TOPIC";
	public final static String INDEX_TABLENAME_PROFIX = "IDX_";
	public final static String DEST_ISDEL = "isdel";// 物理表删除字段
	public final static String DEST_BKID = "bkid";// 物理表删除字段
	public final static String DEST_ISDEL_TRUE = "true";// 物理表删除字段true标识
	public final static String DEST_ISDEL_FALSE = "false";// 物理表删除字段false标识
	public final static String VALID_TRUE = "true";// 物理表校验true标识
	public final static String VALID_FALSE = "false";// 物理表校验false标识
	public final static String COLON_DEMILITER = ":";// 冒号分隔符
	public final static String PRIORITY_KEY = "priority";// 优先级字段名称
	public final static String SOURCE_KEY = "source";// 源系统代码字段名称
	public final static String SPECIAL_DEFAULTVALUE = "defaultValue";// 特殊处理默认值
	public final static String SPECIAL_CHOSECUSTTYPE = "choseCustType";// 特殊处理choseCustType
	public final static String SPECIAL_CHOSECUSTTYPE_PERSON = "1";// 特殊处理choseCustType
	public final static String ROW_LOCK = "rowlock";// 行级锁
	/**
	 * 回退标记
	 */
	public final static String FALLBACK_SIGN_COLNAME="fallback";
	public final static String FALLBACK_SIGN_SCN_COLNAME="fallback_scn";
	public final static String FALLBACK_SIGN_TM_COLNAME="fallback_tm";
	public final static String FALLBACK_SIGN_1="1";//被标记为回退
	public final static String FALLBACK_SIGN_0="0";//未被标记为回退
	// 非root节点
	public final static String NONROOT = "0";
	// 物理表主键
	public final static String PK = "bkid";
	// 句号
	public final static String PERIOD = ".";
	public final static String SPLIT_PERIOD = "\\.";

	/* 索引异常工具类中 键名定义 */
	public final static String SYSCODE = "system_code";
	public final static String CHILDTABLE = "child_table_name";
	public final static String CHILDROWKEY = "child_table_rowkey";
	public final static String TABLENAME = "tableName";

	public final static String ETL_CRT_TM = "etl_inst_dttm";//"etl_crt_tm";// 创建时间
	public final static String ETL_UPD_TM = "etl_upd_dttm";//"etl_upd_tm";// 更新时间
	public final static String FIRST_CRT_TM = "first_crt_tm";// 更新时间

	public final static String SCN = "scn";// 版本号
	public final static String SCN_MAX = "scn_max";// 版本号
	public static final String TARGET_SCN = "target_scn";
	public final static String POLICY_ID = "policy_id";
	public final static String TOPACTUALID = "topactualid";
	public final static String ACTUALID = "actualid";
	public final static String SUFFIX_PARENTACTUALID_LOG="_parentactualid_log";
	public final static String PARENTACTUALID="parentactualid";
	public final static String OP_TS = "op_ts";
	public final static String SUFFIX_SCN = "_scn";
	public final static String SUFFIX_OP_TS = "_op_ts";
	public final static String SUFFIX_OP_TYPE = "_oper_type";
	public final static String SUFFIX_KEY = "_key";
	public final static String SUFFIX_ORIGNAL = "_orignal";
	public final static String JY_PROCESS_TIME="process_time";//添加处理时间 yuhaipeng
	public final static String OPER_TYPE = OP_TYPE_DSG;
	public final static String TABLE_TYPE = "table_type";
	public final static String SEND_COLUMN_MAP = "sendColumnMap";
	public final static String RETURN_EMPTY = "returnEmpty";
	public final static String HAS_FILTER = "has_filter";
	public final  static long DEFAULT_ROW_LOCK_VALUE=10000000L;
	
	public static final String I18N_EXCEPTION_ADDR = "d02_realtime_exception";
	/**
	 * 异常表前缀
	 */
	public static final String EXBS_SUFFIX = "_exbs";


	/**
	 * 汇总表标记分隔符
	 */
	public final static String SUMMARY_PRI = "summery_sign";
	public final static String SUMMARY_VALUE_END="value";
	public final static String SUMMARY_NAME_END="name";
	public final static String SUMMARY_DEMILITER = "_s1s_";
	public final static String SUMMARY_BAK_END="bak";
	
	/**
	 * json中的相关字段 存储到hbase的字段名
	 */
	public final static String OWNER = "owner";
	public final static String TRANID = "tranid";
	public final static String PRIORITY_ORIGINAL ="priority_original";
	/**
	 * max表中存放source的主键和SN
	 */
	public final static String MAX_SOURCE_KEY = "source_key";
	public final static String MAX_SOURCE_SCN = "source_scn";
	public final static String MAX_SOURCE_TABLE = "source_table";
	public final static String MAX_DEMILITER = "_m1m_";
	/**
	 * sum表中存放source的主键和SN
	 */
//	public final static String SIGN_PRPLCLAIMLOSS_KEY = "sign_prplclaimloss_key";
//	public final static String SIGN_PRPLCLAIMLOSS_SCN = "sign_prplclaimloss_scn";
//	public final static String SIGN_PRPLCLAIMLOSS_OPERATION_TYPE = "sign_prplclaimloss_operation_type";
//	public final static String SIGN_PRPLCLAIMLOSS_MONEY = "sign_prplclaimloss_money";
//	public final static String SIGN_PRPLCLAIMLOSS_LOSSFEETYPE = "sign_prplclaimloss_lossfeetype";
//	public final static String SIGN_PRPLCLAIMLOSS_ORIGINAL_LOSSFEETYPE = "sign_prplclaimloss_original_lossfeetype";
//	public final static String SIGN_PRPLCLAIMLOSS_ETL_UPD_DTTM = "sign_prplclaimloss_etl_upd_dttm";
//	public final static String SIGN_PRPLCLAIMLOSS_ETL_CRT_DTTM = "sign_prplclaimloss_etl_crt_dttm";


	public final static String SIGN_PRPLCLAIMLOSS_REQUEST_SOURCE_KEY = "request_source_key";







	//数据有效期(针对索引表如果是d操作设置时间为3个月)
	public final static Long TTL = (long) 90 * 24 * 60 * 60 * 1000 * 1 ;
	/**
	 * 数据的永久有效期
	 */
	public final static Long TTL_PERMANENT=(long) 24855 * 24 * 60 * 60 * 1000 * 1 ;
	public final static String CL_15_0="000000000000000";
	public final static String CL_10_0="0000000000";
	/**
	 * 死神异常表
	 */
	public final static String GRIM_REAPER_DETAIL_NAME=Constants.DEST_PARTION+"GRIM_PEAPER_DETAIL_EXCEPTION";
	/**
	 * source异常表
	 */
	public final static String SOURCE_EXCEPTION_TABLE = Constants.DEST_PARTION + "SOURCE_PROCESS_EXCEPTION";;//Constants.SOURCE_PARTION + "SOURCE_PROCESS_EXCEPTION";
	/**
	 * 物理异常表
	 */
	public final static String PHYSICAL_EXCEPTION_TABLE = Constants.DEST_PARTION + "PHYSICAL_PROCESS_EXCEPTION";
	
	public final static String SUMMARY_PROCESS_EXCEPTION = Constants.DEST_PARTION + "SUMMARY_PROCESS_EXCEPTION";
	/**
	 * Message异常
	 */
	public final static String MESSAGE_EXCEPTION_TABLE = Constants.MESSAGE_PARTION + "MESSAGE_PROCESS_EXCEPTION";
	/**
	 * 备份json的异常表
	 */
	public final static String BAKJSON_EXCEPTION_TABLE = Constants.MESSAGE_PARTION + "BAKJSON_PROCESS_EXCEPTION";
	/**
	 * 异常重投次数
	 */
	public final static String EXCEPTION_CT_NUM="ct_num";
	
	public final static long EXCEPTION_CT_NUM_VALUE=20L;
	
	public static final String OFFSET_DETAIL_TABLE = Constants.MESSAGE_PARTION + "OFFSET_DETAIL_INFO";
	public static final String ERROR_OFFSET_TABLE = Constants.MESSAGE_PARTION + "OFFSET_ERROR_INFO";
	public static final String OFFSET_INFO_TABLE = Constants.MESSAGE_PARTION + "OFFSET_INFO";
    
	public static final String DATA_TO_BACKUP_OR_KANBAN_UPD=Constants.DEST_PARTION+"TMP_DATA_TO_BACKUP_OR_KANBAN_UPD_PERSIST7D";
	public static final String DATA_TO_BACKUP_OR_KANBAN_UPD_5M=Constants.DEST_PARTION+"TMP_DATA_TO_BACKUP_OR_KANBAN_UPD_PERSIST5M";

	public static final String SEND_KAFKA_EXCEPTION=Constants.DEST_PARTION+"SEND_KAFKA_EXCEPTION";
	/**
	 * 物理表汇总字段状态变化监控
	 */
	public static final String TECH_PHYSICAL_SUMMARY_MONITOR=Constants.DEST_PARTION+"TECH_PHYSICAL_SUMMARY_MONITOR";
	public static final String TECH_SUMMARY_MONITOR=Constants.DEST_PARTION+"TECH_SUMMARY_MONITOR";
	/**
	 * 地区代码
	 */
	//public static final String CONFIGBUSI_T_PUB_POLICY_REGION_CFG=Constants.SOURCE_PARTION+"CLMBUSI_CONFIGBUSI_T_PUB_POLICY_REGION_CFG";
	public static final String CONFIGBUSI_T_PUB_POLICY_REGION_CFG="CB_ZJC:"+"CLMBUSI_CONFIGBUSI_T_PUB_POLICY_REGION_CFG";
	//public static final String CONFIGBUSI_T_PUB_POLICY_REGION_CFG_INDEX_1=Constants.DEST_PARTION+"IDX_CLMBUSI_CONFIGBUSI_T_PUB_POLICY_REGION_CFG_INDEX_1";
	public static final String CONFIGBUSI_T_PUB_POLICY_REGION_CFG_INDEX_1="CB_ZYY_ZHLP:"+"IDX_CLMBUSI_CONFIGBUSI_T_PUB_POLICY_REGION_CFG_INDEX_1";
	/**
	 * 机构代码表
	 */
	//public static final String EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS=Constants.SOURCE_PARTION+"CLMBUSI_EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS";
	public static final String EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS="CB_ZJC:"+"CLMBUSI_EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS";

	/**
	 * 日志监控
	 */
	public static final String TECH_MONITOR_LOG=Constants.DEST_PARTION+"TECH_MONITOR_LOG";
	/**
	 * 甲方追加字段--数据状态代码 数据的变更状态，D-已删除数据;其他状态设置为''空
	 */
	public static final String ETL_STAT_CD="etl_stat_cd";
	/**
	 * 甲方追加字段--Etl脚本名(数据来源系统标识：01 新车理赔 02 意健险理赔 03 财产险理赔 04 个贷 05 老理赔系统)
	 */
	public static final String ETL_JOB="etl_job";
	/**
	 * 源表名:任务的源表列表
	 */
	public static final String ETL_SRC="etl_src";

	/**
	 * 需要处理的文件类型，目前只使用XML格式。
	 * 如果需要其他类型，使用逗号分隔。
	 * 注意：文件内容需要与XML中字段对应
	 */
	public final static String DOC_TYPES = "xml";
	
	/**
     * 请求数据的loadertime
     */
    public static String TECH_COL_REQUEST_LOADERTIME="etl_req_lt";
    /**
     * 请求数据的OPTS
     */
    public static String TECH_COL_REQUEST_OPTS="elt_req_ot";
	/**
	 * 静态读入属性文件到Properties properties变量中
	 * @param propertyFileName
	 */
	private static void init(String propertyFileName) {
		InputStream in = null;
		try {
			if(properties.isEmpty() == false){
				return;
			}
			in = ResourceUtil.getConfigPathAsStream(propertyFileName);
			if (in != null){
				properties.load(in);
			}
		} catch (IOException e) {
			logger.error("load " + propertyFileName + " into Constants error!");
		}
		finally {
			if (in != null) {
				try {
					in.close();
				} catch (IOException e) {
					logger.error("close " + propertyFileName + " error!");
				}
			}
		}
	}

	/**
	 * 封装了Properties类的getProperty函数,使p变量对子类透明.
	 *
	 * @param key          property key.
	 * @param defaultValue 当使用property key在properties中取不到值时的默认值.
	 * @return java.lang.String key对应的值
	 */
	public static String getProperty(String key, String defaultValue) {
		return properties.getProperty(key, defaultValue);
	}

}

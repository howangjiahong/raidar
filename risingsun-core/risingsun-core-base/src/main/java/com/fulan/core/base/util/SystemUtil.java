package com.fulan.core.base.util;

import java.io.Serializable;
import java.util.*;

/**
 * 系统配置，对应spark-streaming-system-config.properties配置文件
 */
public class SystemUtil implements Serializable {

	/**
	 * 
	 */
	private static final long serialVersionUID = 1L;
	
	
	public static final String PHYSICAL_INC_TABLE_NAME="physical.inc.table";//物理表增量供数支持的表
	public static final String PHYSICAL_INC_TOPIC_NAME="physical.inc.topic";// 物理表增量供数主程序投递的 topic

	public static final String PHYSCIAL_INC_BATCH_TO_BACKUP_TABLE_NAME="physical.inc.batch.to.backup.table";//物理表需要同步到备库的表
	public static final String PHYSCIAL_INC_BATCH_TO_BACKUP_TOPIC_NAME="physical.inc.batch.to.backup.topic";// 物理表需要同步到备库的topic

	
	//chengyang.create
	public final static String KAFKATOHDFSPATH_NAME="kafkatohdfs.path";//实时看板增量落地hdfs路径
	public final static String HDFSTOHIVETOPIC_NAME="hdfstohive.topic";//半小时发送一次落地路径topic
	public final static String PHYSIGNTOPIC_NAME="physical.sign.topic";//半小时发送到hive信号topic
	public final static String FORCE_DELETE_SOURCE_TABLE_NAME="force_delete_source_table";

	// max table name
	public static final String SOURCE_MAX_SOURCE_TABLENAME_NAME="source.max.source.tablename";
	public static final String SOURCE_MAX_TABLENAME_NAME="source.max.tablename";
	//数据修复用来过滤物理表
	public static final String REVERT_TABLENAME="revert.tablename";
	public static final String REVERT_TOPIC= "revert.topic" ;
	/**
	 * max表与source表的映射关系
	 */
	public static Map<String,String> maxSourceTableNameMap=new HashMap<String,String>();
	/**
	 * source表与max表的映射关系
	 */
	public static Map<String,String> sourceMaxTableNameMap=new HashMap<String,String>();
	/**
	 * 那些message表需要重新创建分区
	 */
	public static final String MESSAGE_RE_PARTITION_TABLE_NAME="message.re.partition.tablename";
	/**
	 * 那些物理历史表需要重新创建分区
	 */
	public static final String PHYSICAL_HISTORY_RE_PARTITION_TABLE_NAME="physical.history.re.partition.tablename";
	/**
	 * 当入某个物理表的数据从A表切换到B表时
	 * 需要将B表的表名配置到此处，
	 * 否则可能导致无法正常删除数据
	 */
	public static final String CHOICE_TOPIC_MONITOR_NAME="choice.topic.monitor";

	private static String physical_inc_table;
	private static String physical_inc_topic;
	/**
	 * 物理表批量同步到备库的表名
	 */
	private static String physcial_inc_batch_to_backup_table;
	/**
	 * 物理表批量同步到备库时投递的KAKFA名称
	 */
	private static String physcial_inc_batch_to_backup_topic;

	private static String kafkatohdfspath;
	private static String hdfstohivetopic;
	private static String physicalsigntopic;

	private static String source_max_source_tablename;
	private static String source_max_tablename;
	private static Properties  KeyFieldSysConfig;
	private static String exbs_topic_prefix;
	private static String jy_monitor_point_sign;
	private static String save_message_sign;
	private static String choice_topic_monitor;
	private static Map<String,List<String>> choice_topic_monitorMap=new HashMap<String,List<String>>();
	private static String message_re_partition;//那些表是需要重新规划分期的
	private static String physical_history_re_partition;//那些物理表需要重新分期
	private static String force_delete_source_table;
	private static String revertTablename="" ;
	private static String revertTopic="" ;
	private static List<String> revertTableNames ;
	public static List<String> revertTopics ;
	/**
	 * yuhaipeng 干掉
	 * @return
	 */
	static {

		Properties sysConfig = SystemPropertiesUtil.getSystemConfigProperties("kafka-config.properties");
		revertTableNames = new ArrayList<>() ;
		revertTopics = new ArrayList<>() ;
		physical_inc_table=sysConfig.getProperty(PHYSICAL_INC_TABLE_NAME);
		physical_inc_topic=sysConfig.getProperty(PHYSICAL_INC_TOPIC_NAME);

		kafkatohdfspath = sysConfig.getProperty(KAFKATOHDFSPATH_NAME);
		hdfstohivetopic = sysConfig.getProperty(HDFSTOHIVETOPIC_NAME);
		physicalsigntopic = sysConfig.getProperty(PHYSIGNTOPIC_NAME);
		
		physcial_inc_batch_to_backup_table=sysConfig.getProperty(PHYSCIAL_INC_BATCH_TO_BACKUP_TABLE_NAME);
		physcial_inc_batch_to_backup_topic=sysConfig.getProperty(PHYSCIAL_INC_BATCH_TO_BACKUP_TOPIC_NAME);

		source_max_source_tablename=sysConfig.getProperty(SOURCE_MAX_SOURCE_TABLENAME_NAME);
		source_max_tablename=sysConfig.getProperty(SOURCE_MAX_TABLENAME_NAME);
		maxSourceTableNameMap=createMax_Source_TableName_Map(source_max_tablename,source_max_source_tablename);
		sourceMaxTableNameMap=createSource_Max_TableName_Map(source_max_tablename, source_max_source_tablename);
		//添加读取关键字段变更配置
		exbs_topic_prefix=sysConfig.getProperty("EXBS_TOPIC_PREFIX");
		jy_monitor_point_sign=sysConfig.getProperty("JY_MONITOR_POINT_SIGN");
		save_message_sign=sysConfig.getProperty("SAVE_MESSAGE_SIGN");
		message_re_partition=sysConfig.getProperty(MESSAGE_RE_PARTITION_TABLE_NAME);
		physical_history_re_partition=sysConfig.getProperty(PHYSICAL_HISTORY_RE_PARTITION_TABLE_NAME);
		choice_topic_monitor=sysConfig.getProperty(CHOICE_TOPIC_MONITOR_NAME);
		revertTablename = sysConfig.getProperty(REVERT_TABLENAME) ;
		revertTopic = sysConfig.getProperty(REVERT_TOPIC) ;
		getRevertTable() ;
		setChoice_topic_monitorMap();
	}
	public static void setChoice_topic_monitorMap(){
		if(choice_topic_monitor==null||choice_topic_monitor.trim().equals("")){
			return;
		}
		String[] arr=choice_topic_monitor.split(",");
		if(arr==null||arr.length<=0){
			return;
		}
		for(String tableNameStr:arr){
			String[] tableArr=tableNameStr.split("\\|");
			if(tableArr==null||tableArr.length<2){
				continue;
			}
			String tableName=tableArr[1];
			String sysCode=tableArr[0];
			List<String> tableList=choice_topic_monitorMap.get(sysCode);
			if(tableList==null){
				tableList=new ArrayList<String>();
				choice_topic_monitorMap.put(sysCode, tableList);
			}
			tableList.add(tableName);
		}
	}

	/**
	 * 获取系统需要过滤哪些表
	 * gsq
	 * 修数专用
	 */
	private static void getRevertTable(){
		if(revertTablename==null||revertTablename.equals("")){
			return;
		}
		if(revertTopic==null||revertTopic.equals("")){
			return;
		}
		/**
		 * 获取需要入库的表
		 */
		revertTableNames.addAll(Arrays.asList(revertTablename.split("\\,")));
		revertTopics.addAll(Arrays.asList(revertTablename.split("\\,"))) ;
	}

	/**
	 * 判断是否需要入库的表
	 * 1.集合为空默认为全入
	 * 2.修数表集合不为空，判断来源表是否在集合内，不在返回false则不入库
	 * gsq
	 * @param tableName
	 * @return
	 */
	public static boolean isRevertTablename(String topicid,String tableName){
		try {
			//如果来源topic为空或者不在监控范围，直接返回true
			if(topicid==null){
				return true ;
			}
			if(!revertTopics.contains(topicid)){
				return true ;
			}
			if(tableName==null||tableName.equals("")){
				return true ;
			}
			if(revertTableNames==null||revertTableNames.size()==0){
				return true;
			}
			if(!revertTableNames.contains(tableName)){
				return false ;
			}
			return true ;
		}catch (Exception e){
			//如果出现异常返回true ,万无一失
			return true ;
		}
	}
	/**
	 * 判断是否需要监控此系统
	 * true表示监控表  false表示非监控表
	 */
	public static boolean isMonitorSysCode(String sysCode){
		if(sysCode==null||sysCode.trim().equals("")){
			return false;
		}
		List<String> tableList=choice_topic_monitorMap.get(sysCode);
		if(tableList!=null&&tableList.size()>0){
			return true;
		}
		return false;
	}
	/**
	 * 判断系统和表是否为监控的系统对应的表
	 * @param sysCode
	 * @param tableName
	 * @return
	 */
	public static boolean isMonitorTableName(String sysCode,String tableName){
		if(sysCode==null||sysCode.trim().equals("")){
			return false;
		}
		List<String> tableList=choice_topic_monitorMap.get(sysCode);
		if(tableList!=null&&tableList.size()>0){
			if(tableList.contains(tableName)){
				return true;
			}
		}
		return false;
	}
	public static String getPhysical_inc_table() {
		return null==physical_inc_table?"":physical_inc_table;
	}
	public static void setPhysical_inc_table(String physical_inc_table) {
		SystemUtil.physical_inc_table = physical_inc_table;
	}
	public static String getPhysical_inc_topic() {
		return physical_inc_topic;
	}
	public static void setPhysical_inc_topic(String physical_inc_topic) {
		SystemUtil.physical_inc_topic = physical_inc_topic;
	}
	
	public static String getPhyscial_inc_batch_to_backup_table() {
		return physcial_inc_batch_to_backup_table;
	}

	public static void setPhyscial_inc_batch_to_backup_table(
			String physcial_inc_batch_to_backup_table) {
		SystemUtil.physcial_inc_batch_to_backup_table = physcial_inc_batch_to_backup_table;
	}

	public static String getPhyscial_inc_batch_to_backup_topic() {
		return physcial_inc_batch_to_backup_topic;
	}

	public static void setPhyscial_inc_batch_to_backup_topic(
			String physcial_inc_batch_to_backup_topic) {
		SystemUtil.physcial_inc_batch_to_backup_topic = physcial_inc_batch_to_backup_topic;
	}

	public static String getKafkatohdfspath() {
		return kafkatohdfspath;
	}
	public static void setKafkatohdfspath(String kafkatohdfspath) {
		SystemUtil.kafkatohdfspath = kafkatohdfspath;
	}
	public static String getHdfstohivetopic() {
		//return "JY_PHYSICAL_INC_SIGN";
		return hdfstohivetopic;
	}
	public static void setHdfstohivetopic(String hdfstohivetopic) {
		SystemUtil.hdfstohivetopic = hdfstohivetopic;
	}
	public static String getPhysicalsigntopic() {
		//return "PHYSICAL_SUCC_SIGN";
		return physicalsigntopic;
	}
	public static void setPhysicalsigntopic(String physicalsigntopic) {
		SystemUtil.physicalsigntopic = physicalsigntopic;
	}

	public static String getMaxSourceTablename() {
		return source_max_source_tablename==null?"":source_max_source_tablename;
	}

	public static String getMaxTablename() {
		return source_max_tablename==null?"":source_max_tablename;
	}

	public static Properties getKeyFieldSysConfig() {
		return KeyFieldSysConfig;
	}
	public static String getExbs_topic_prefix() {
		if(exbs_topic_prefix==null||exbs_topic_prefix.equals("")){
			return "JY_EXBS_";
		}
		return exbs_topic_prefix;
	}
	public static void setExbs_topic_prefix(String exbs_topic_prefix) {
		SystemUtil.exbs_topic_prefix = exbs_topic_prefix;
	}
	public static String getJy_monitor_point_sign() {
		if(jy_monitor_point_sign==null||jy_monitor_point_sign.equals("")){
			return "JY_MONITOR_POINT_SIGN";
		}
		return jy_monitor_point_sign;
	}
	public static void setJy_monitor_point_sign(String jy_monitor_point_sign) {
		SystemUtil.jy_monitor_point_sign = jy_monitor_point_sign;
	}
	public static String getSave_message_sign() {
		if(save_message_sign==null||save_message_sign.equals("")){
			return "save";
		}
		return save_message_sign;
	}

	public static void setSave_message_sign(String save_message_sign) {
		SystemUtil.save_message_sign = save_message_sign;
	}

	public static String getChoice_topic_monitor() {
		return choice_topic_monitor;
	}

	public static void setChoice_topic_monitor(String choice_topic_monitor) {
		SystemUtil.choice_topic_monitor = choice_topic_monitor;
	}

	public static String getMessage_re_partition() {
		return message_re_partition;
	}

	public static void setMessage_re_partition(String message_re_partition) {
		SystemUtil.message_re_partition = message_re_partition;
	}

	public static String getPhysical_history_re_partition() {
		return physical_history_re_partition;
	}

	public static void setPhysical_history_re_partition(
			String physical_history_re_partition) {
		SystemUtil.physical_history_re_partition = physical_history_re_partition;
	}

	public static String getForce_delete_source_table() {
		return force_delete_source_table;
	}

	public static void setForce_delete_source_table(String force_delete_source_table) {
		SystemUtil.force_delete_source_table = force_delete_source_table;
	}
	/**
	 * true表示是强制删除的表 false表示非强制删除的表
	 * @param reqTableName
	 * @return
	 */
	public static boolean judgeIsForceDeleteTable(String reqTableName){
		if(reqTableName==null||reqTableName.equals("")){
			return false;
		}
		String[] arr=getForce_delete_source_table().split(",");
		if(arr==null||arr.length<=0){
			return false;
		}
		for(String name:arr){
			if(reqTableName.contains(name.toLowerCase())){
				return true;
			}
		}
		return false;
	}
	/**
	 * 返回max与source的映射关系
	 * @param maxSourceTableName MAX表名
	 * @param sourceTableName source表名
	 * @return
	 */
	public static Map<String,String> createMax_Source_TableName_Map(String maxSourceTableName,String sourceTableName){
		if(StringHelper.isBlank(maxSourceTableName)){
			return new HashMap<String,String>();
		}
		if(StringHelper.isBlank(sourceTableName)){
			return new HashMap<String,String>();
		}
		Map<String,String> map=new HashMap<String,String>();
		String[] maxTables=maxSourceTableName.split(",");
		String[] tables=sourceTableName.split(",");
		
		for(int i=0;i<maxTables.length;i++){
			map.put(maxTables[i], tables[i]);
		}
		return map;
	}
	/**
	 * 
	 * @param maxSourceTableName max表名
	 * @param sourceTableName source表名
	 * @return
	 */
	public static Map<String,String> createSource_Max_TableName_Map(String maxSourceTableName,String sourceTableName){
		if(StringHelper.isBlank(maxSourceTableName)){
			return new HashMap<String,String>();
		}
		if(StringHelper.isBlank(sourceTableName)){
			return new HashMap<String,String>();
		}
		Map<String,String> map=new HashMap<String,String>();
		String[] maxTables=maxSourceTableName.split(",");
		String[] tables=sourceTableName.split(",");
		
		for(int i=0;i<maxTables.length;i++){
			map.put(tables[i],maxTables[i]);
		}
		return map;
	}
	public static Map<String, String> getMaxSourceTableNameMap() {
		return maxSourceTableNameMap;
	}

	public static void setMaxSourceTableNameMap(
			Map<String, String> maxSourceTableNameMap) {
		SystemUtil.maxSourceTableNameMap = maxSourceTableNameMap;
	}
	public static Map<String, String> getSourceMaxTableNameMap() {
		return sourceMaxTableNameMap;
	}

	public static void setSourceMaxTableNameMap(
			Map<String, String> sourceMaxTableNameMap) {
		SystemUtil.sourceMaxTableNameMap = sourceMaxTableNameMap;
	}
}

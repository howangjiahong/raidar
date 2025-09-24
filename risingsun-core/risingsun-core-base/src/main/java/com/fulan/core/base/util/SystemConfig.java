package com.fulan.core.base.util;

import java.io.Serializable;
import java.util.Properties;

/**
 * 系统配置，对应spark-streaming-system-config.properties配置文件
 */
public class SystemConfig implements Serializable {

	/**
	 *
	 */
	private static final long serialVersionUID = 1L;

	public static final String PACKAGE_WAY = "package";
	public static final String PACKAGE_FILE_NAME = "profile.properties";// 管理打包方式的

	public static final String USER_PRINCIPAL = "user.principal";
	public static final String USER_KEYTAB_PATH = "user.keytab.path";
	public static final String KRB5_CONF_PATH = "krb5.conf.path";
	public static final String ZOOKEEPER_SERVER_PRINCIPAL = "zookeeper.server.principal";
	public static final String ZOOKEEPER_DEFAULT_LOGIN_CONTEXT_NAME = "zookeeper.default.login.context.name";
	public static final String ZOOKEEPER_SERVER_PRINCIPAL_KEY = "zookeeper.server.principal.key";
	public static final String ZOOKEEPER_SERVER = "zookeeper.server";

	public static final String HBASE_ZOOKEEPER_QUORUM = "hbase.zookeeper.quorum";
	public static final String HBASE_ZOOKEEPER_PROPERTY_CLIENTPORT = "hbase.zookeeper.property.clientPort";

	public static final String KAFKA_BROKERS = "kafka.brokers";
	public static final String BATCH_TIME = "batch.time";
	public static final String SPARK_STREAM_STOP_GRACEFULLY_ONSHUTDOWN = "spark.streaming.stopGracefullyOnShutdown";
	public static final String GROUP_ID = "group.id";
	public static final String GROUP_BAK_JSON="group_bak_json.id";
	public static final String KAFKA_CYCLE_TIMES = "kafka.cycle.times";

	public static final String KERBEROS_AUTH = "kerberos.auth";

	public static final String APP_NAME = "app.name";

	public static final String REDIS_SERVER_IP = "redis.server.ip";

	public static final String REDIS_SERVER_PORT = "redis.server.port";
	
	public static final String CHECKPOINT_DIR_MAIN_NAME="checkpoint_dir_main";
	public static final String CHECKPOINT_DIR_BAKJSON_NAME="checkpoint_dir_bakjson";
	

	
	public static final String MONITOR_TOPIC="monitor.topic";  //监控topic
	public static final String TRANSFER_TOPIC = "transfer.topic";
	
	public static final String AUTO_OFFSET_RESET_NAME="auto.offset.reset";
	
	public static final String GROUP_SYS0002_ID_NAME="group_sys0002.id";
	public final static String ENVIRONMENT_TAG_NAME="environment.tag";//环境标记
	public static final String PHYSICAL_INC_TABLE_NAME="physical.inc.table";//物理表增量供数支持的表
	public static final String PHYSICAL_INC_TOPIC_NAME="physical.inc.topic";// 物理表增量供数主程序投递的 topic
	public static final String BAK_FEED_TOPIC="bak.feed.topic";//备库同步数据反馈

	//chengyang.create
	public final static String KAFKATOHDFSPATH_NAME="kafkatohdfs.path";//实时看板增量落地hdfs路径
	public final static String HDFSTOHIVETOPIC_NAME="hdfstohive.topic";//半小时发送一次落地路径topic
	public final static String PHYSIGNTOPIC="physical.sign.topic";//半小时发送到hive信号topic

	public final static String MONITORPOINTSWITCH_NAME="monitor.point.switch";//主流程步骤埋点开关
	/**
	 * 存量SCN号的字段名
	 */
	public final static String STOCK_SCN_NAME="stock.scn.value";

	//public static final String GROUP_SEND_DATA_ID="group_send_data.id";//yhp干掉

	private static SystemConfig instance = new SystemConfig();
	//	private Logger logger = LoggerFactory.getLogger(SystemConfig.class);
	// 打包文件：读取制定路径system-config.properties配置文件
//	private String packageWay;
	// 认证用户信息
	private String userPrincipal;
	// 用户认证文件路径 tabkey
	private String userKeytabPath;
	// kerberos 配置文件路径
	private String krb5ConfPath;
	// zk 认证用户
	private String zookeeperServerPrincipal;
	// zk 默认登录名称
	private String zookeeperDefaultLoginContextName;
	// zk 认证 key
	private String zookeeperServerPrincipalKey;
	// zookeeper地址
	private String zookeeperServer;

	// hbase zk quorum
	private String hbaseZookeeperQuorum;
	// hbase zk property client port
	private String hbaseZookeeperPropertyClientPort;

	// kafka brokers
	private String kafkaBrokers;
	// spark streaming 批量执行时间
	private String batchTime;
	// 是否安全关闭
	private String stopGracefullyOnshutdown;
	// 消费者对应的group
	private String groupId;
	//备份json的消费组
	private String groupId_bak_json;
	// 计算未关联数据循环次数
	private int kafkaCycleTimes;

	// kerberos 认证 1认证 0 否
	private String kerberosAuth;

	private String appName;

	// redis IP
	private String redisIP;

	// redis port
	private String redisPort;
	
	private String checkpoint_dir_main;
	
	private String checkpoint_dir_bakjson;
	
	private String monitorTopic;
	private String transferTopic;
	
	private String auto_offset_reset;
	private String group_sys0002_id;

	private String group_send_data_id;

	private String environment_tag;
	private String asyncSign;
	private String physical_inc_table;
	private String physical_inc_topic;
	private String bakFeedbackTopic;
	private String kafkatohdfspath;
	private String hdfstohivetopic;
	private String physicalsigntopic;

	private String monitorpointswitch;
	private String startGroupID;

	public String getBakFeedbackTopic() {
		return bakFeedbackTopic;
	}


	public void setBakFeedbackTopic(String bakFeedbackTopic) {
		this.bakFeedbackTopic = bakFeedbackTopic;
	}


	/**
	 * 存量的SCN号
	 */
	private String stockScn;
	/**
	 * yuhaipeng 干掉
	 * @return
	 */
//	public String getGroup_send_data_id() {
//		return group_send_data_id;
//	}
//
//	public void setGroup_send_data_id(String group_send_data_id) {
//		this.group_send_data_id = group_send_data_id;
//	}

	private SystemConfig() {
		// 获得部署配置
		// packageWay = initPackageWay();

		Properties sysConfig = SystemPropertiesUtil.getFileProperties("");
		userPrincipal = sysConfig.getProperty(USER_PRINCIPAL);
		userKeytabPath = sysConfig.getProperty(USER_KEYTAB_PATH);
		krb5ConfPath = sysConfig.getProperty(KRB5_CONF_PATH);
		zookeeperServerPrincipal = sysConfig.getProperty(ZOOKEEPER_SERVER_PRINCIPAL);
		zookeeperDefaultLoginContextName = sysConfig.getProperty(ZOOKEEPER_DEFAULT_LOGIN_CONTEXT_NAME);
		zookeeperServerPrincipalKey = sysConfig.getProperty(ZOOKEEPER_SERVER_PRINCIPAL_KEY);
		zookeeperServer = sysConfig.getProperty(ZOOKEEPER_SERVER);

		hbaseZookeeperQuorum = sysConfig.getProperty(HBASE_ZOOKEEPER_QUORUM);
		hbaseZookeeperPropertyClientPort = sysConfig.getProperty(HBASE_ZOOKEEPER_PROPERTY_CLIENTPORT);

		kafkaBrokers = sysConfig.getProperty(KAFKA_BROKERS);
		batchTime = sysConfig.getProperty(BATCH_TIME, "10");
		stopGracefullyOnshutdown = sysConfig.getProperty(SPARK_STREAM_STOP_GRACEFULLY_ONSHUTDOWN, "false");
		groupId = sysConfig.getProperty(GROUP_ID, "main_defualt_group");
		groupId_bak_json=sysConfig.getProperty(GROUP_BAK_JSON, "bak_json_default_group");
		checkpoint_dir_main = sysConfig.getProperty(CHECKPOINT_DIR_MAIN_NAME);
		checkpoint_dir_bakjson=sysConfig.getProperty(CHECKPOINT_DIR_BAKJSON_NAME);
		
//		group.id=main_2_t1_d02_jy
//		group_bak_json.id=bak_json_2_d02_jy
				
		kafkaCycleTimes = Integer.parseInt(sysConfig.getProperty(KAFKA_CYCLE_TIMES));

 
		kerberosAuth = sysConfig.getProperty(KERBEROS_AUTH, "0");

		appName = sysConfig.getProperty(APP_NAME, "D02");

		redisIP = sysConfig.getProperty(REDIS_SERVER_IP);

		redisPort = sysConfig.getProperty(REDIS_SERVER_PORT);
		
		monitorTopic = sysConfig.getProperty(MONITOR_TOPIC);
		transferTopic = sysConfig.getProperty(TRANSFER_TOPIC);
		
		auto_offset_reset=sysConfig.getProperty(AUTO_OFFSET_RESET_NAME);
		
		group_sys0002_id=sysConfig.getProperty(GROUP_SYS0002_ID_NAME);
		environment_tag=sysConfig.getProperty(ENVIRONMENT_TAG_NAME, "");
//		group_send_data_id=sysConfig.getProperty(GROUP_SEND_DATA_ID);//yhp干掉
		physical_inc_table=sysConfig.getProperty(PHYSICAL_INC_TABLE_NAME);
		physical_inc_topic=sysConfig.getProperty(PHYSICAL_INC_TOPIC_NAME);
		kafkatohdfspath = sysConfig.getProperty(KAFKATOHDFSPATH_NAME);
		hdfstohivetopic = sysConfig.getProperty(HDFSTOHIVETOPIC_NAME);
		physicalsigntopic = sysConfig.getProperty(PHYSIGNTOPIC);

		monitorpointswitch = sysConfig.getProperty(MONITORPOINTSWITCH_NAME);
		stockScn=sysConfig.getProperty(STOCK_SCN_NAME);
	}


	/**
	 * 初始化打包方式
	 * develop 开发 test 测试  product 生产
	 */
//	  private String initPackageWay() {
//	    InputStream resourceAsStream = null;
//	    try {
//	      resourceAsStream = SystemConfig.class.getClassLoader().getResourceAsStream(PACKAGE_FILE_NAME);
//	      Properties systemProperties = SystemPropertiesUtil.getSystemProperties(resourceAsStream);
//	      String develop = systemProperties.getProperty(PACKAGE_WAY, ConfigConstants.SYSTEM_AUTH_CONFIG_PATH);
//	      return develop;
//	    } catch (Exception e) {
//	      logger.error(e.getMessage(), e);
//	    } finally {
//	      try {
//	        if (resourceAsStream != null) {
//	          resourceAsStream.close();
//	        }
//	      } catch (IOException e) {
//	        logger.error(e.getMessage(), e);
//	      }
//	    }
//	    return null;
//	  }

	public void setBatchTime(String batchTime) {
		this.batchTime = batchTime;
	}


	public void setGroupId(String groupId) {
		this.groupId = groupId;
	}


	public void setAppName(String appName) {
		this.appName = appName;
	}


	/**
	 * 获得系统配置单例
	 */
	public static SystemConfig getInstance() {
		return instance;
	}

	/**
	 * 获得对应的配置信息
	 */
	public Properties getSysConfig() {
		return SystemPropertiesUtil.getFileProperties("");
	}

	public String getUserPrincipal() {
		return userPrincipal;
	}

	public String getUserKeytabPath() {
		return userKeytabPath;
	}

	public String getKrb5ConfPath() {
		return krb5ConfPath;
	}

	public String getZookeeperServerPrincipal() {
		return zookeeperServerPrincipal;
	}

	public String getZookeeperDefaultLoginContextName() {
		return zookeeperDefaultLoginContextName;
	}

	public String getZookeeperServerPrincipalKey() {
		return zookeeperServerPrincipalKey;
	}

	public String getZookeeperServer() {
		return zookeeperServer;
	}

	public String getHbaseZookeeperQuorum() {
		return hbaseZookeeperQuorum;
	}

	public String getHbaseZookeeperPropertyClientPort() {
		return hbaseZookeeperPropertyClientPort;
	}

	public String getKafkaBrokers() {
		return kafkaBrokers;
	}

	public String getBatchTime() {
		return batchTime;
	}

	public String getStopGracefullyOnshutdown() {
		return stopGracefullyOnshutdown;
	}

	public String getGroupId() {
		return this.groupId;
	}

	public int getKafkaCycleTimes() {
		return kafkaCycleTimes;
	}

	public String getKerberosAuth() {
		return kerberosAuth;
	}

	public String getAppName() {
		return this.appName;
	}

	public String getRedisIP() {
		return redisIP;
	}

	public String getRedisPort() {
		return redisPort;
	}

	public String getGroupId_bak_json() {
		return groupId_bak_json;
	}

	public void setGroupId_bak_json(String groupId_bak_json) {
		this.groupId_bak_json = groupId_bak_json;
	}

	public String getCheckpoint_dir_main() {
		return checkpoint_dir_main;
	}

	public void setCheckpoint_dir_main(String checkpoint_dir_main) {
		this.checkpoint_dir_main = checkpoint_dir_main;
	}

	public String getCheckpoint_dir_bakjson() {
		return checkpoint_dir_bakjson;
	}

	public void setCheckpoint_dir_bakjson(String checkpoint_dir_bakjson) {
		this.checkpoint_dir_bakjson = checkpoint_dir_bakjson;
	}

	public String getMonitorTopic() {
		return monitorTopic;
	}

	public void setMonitorTopic(String monitorTopic) {
		this.monitorTopic = monitorTopic;
	}

	public String getTransferTopic() {
		return transferTopic;
	}

	public void setTransferTopic(String transferTopic) {
		this.transferTopic = transferTopic;
	}

	public String getAuto_offset_reset() {
		return this.auto_offset_reset;
	}

	public void setAuto_offset_reset(String auto_offset_reset) {
		this.auto_offset_reset = auto_offset_reset;
	}

	public String getGroup_sys0002_id() {
		return group_sys0002_id;
	}

	public void setGroup_sys0002_id(String group_sys0002_id) {
		this.group_sys0002_id = group_sys0002_id;
	}

	public String getEnvironment_tag() {
		return environment_tag;
	}

	public void setEnvironment_tag(String environment_tag) {
		this.environment_tag = environment_tag;
	}


	public String getAsyncSign() {
		return asyncSign;
	}


	public void setAsyncSign(String asyncSign) {
		this.asyncSign = asyncSign;
	}


	public String getPhysical_inc_table() {
		return physical_inc_table;
	}

	public void setPhysical_inc_table(String physical_inc_table) {
		this.physical_inc_table = physical_inc_table;
	}

	public String getPhysical_inc_topic() {
		return physical_inc_topic;
	}

	public void setPhysical_inc_topic(String physical_inc_topic) {
		this.physical_inc_topic = physical_inc_topic;
	}
	public String getKafkatohdfspath() {
		return kafkatohdfspath;
	}

	public void setKafkatohdfspath(String kafkatohdfspath) {
		this.kafkatohdfspath = kafkatohdfspath;
	}

	public String getHdfstohivetopic() {
		return hdfstohivetopic;
	}

	public void setHdfstohivetopic(String hdfstohivetopic) {
		this.hdfstohivetopic = hdfstohivetopic;
	}

	public String getPhysicalsigntopic() {
		return physicalsigntopic;
	}

	public void setPhysicalsigntopic(String physicalsigntopic) {
		this.physicalsigntopic = physicalsigntopic;
	}

	public String getMonitorpointswitch() {
		return monitorpointswitch;
	}


	public String getStockScn() {
		return stockScn;
	}


	public void setStockScn(String stockScn) {
		this.stockScn = stockScn;
	}


	public String getStartGroupID() {
		return startGroupID;
	}


	public void setStartGroupID(String startGroupID) {
		this.startGroupID = startGroupID;
	}
	
}

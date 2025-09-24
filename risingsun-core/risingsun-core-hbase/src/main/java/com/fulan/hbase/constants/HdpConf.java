package com.fulan.hbase.constants;

import java.io.FileNotFoundException;
import java.io.InputStream;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.ResourceUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.fulan.core.base.constants.Constants;

public class HdpConf {

    private static final Logger LOGGER = LoggerFactory.getLogger(HdpConf.class);
    private static final String HBASE_SITE_XML = "/config/hdpConf/" + System.getProperty(HbaseEnvConstant.ENV_KEY,Constants.ENVPRONAME)
            + "/hbase-site.xml";
    private static final String CORE_SITE_XML = "/config/hdpConf/" + System.getProperty(HbaseEnvConstant.ENV_KEY,Constants.ENVPRONAME) + "/core-site.xml";
    private static final String HDFS_SITE_XML = "/config/hdpConf/" + System.getProperty(HbaseEnvConstant.ENV_KEY,Constants.ENVPRONAME) + "/hdfs-site.xml";
    private static final String USER_KEYTAB_LOCAL = "/config/hdpConf/" + System.getProperty(HbaseEnvConstant.ENV_KEY,Constants.ENVPRONAME) + "/user.keytab";
    private static final String USER_KEYTAB_ACT = HbaseSystemConfig.getInstance().getUserKeytabPath();
    private static final String KRB5_CONF_LOCAL = "/config/hdpConf/" + System.getProperty(HbaseEnvConstant.ENV_KEY,Constants.ENVPRONAME) + "/krb5.conf";
    private static final String KRB5_CONF_ACT = HbaseSystemConfig.getInstance().getKrb5ConfPath();
    private Configuration conf = null;
    private static HdpConf hdpConf = new HdpConf();
    private String principal = "";
    private String confDir = "";

    private HdpConf() {
    }

    public static HdpConf getInstance() {
        return hdpConf;
    }

    public String getConfDir() {

        return this.confDir;
    }

    public String getPrincipal() {
        return this.principal;
    }

    public String getKeyTab() {
        String profile = "";
        String env = System.getProperty("env",Constants.ENVPRONAME);
    	if(Constants.ENVLOCALNAME.equals(env)){
            profile = ResourceUtil.getFileResourePath(USER_KEYTAB_LOCAL);
        }else if(Constants.ENVPRONAME.equals(env) || Constants.ENVDEVNAME.equals(env)||Constants.ENVPRONAME_TEST.equals(env)){
        	profile = USER_KEYTAB_ACT;
        }
    	return profile;
    }

    public String getKrb5() {
    	String profile = "";
    	String env = System.getProperty("env",Constants.ENVPRONAME);
    	if(Constants.ENVLOCALNAME.equals(env)){
            profile = ResourceUtil.getFileResourePath(KRB5_CONF_LOCAL);
    	}else if(Constants.ENVPRONAME.equals(env) || Constants.ENVDEVNAME.equals(env)||Constants.ENVPRONAME_TEST.equals(env)){
        	profile = KRB5_CONF_ACT;
        }
    	return profile;
    }

    public synchronized Configuration getConf() {
        String env = System.getProperty("env",Constants.ENVPRONAME);
        if (null == conf) {
        	 if(Constants.ENVPRONAME.equals(env) || Constants.ENVDEVNAME.equals(env)||Constants.ENVPRONAME_TEST.equals(env)){
        		 newConf();
        	 }else if(Constants.ENVLOCALNAME.equals(env)){
        		 newLocalConf();
        	 }
        }
        return conf;
    }

    // 加载配置文件获取配置项
    public Configuration newConf() {
    	conf = HBaseConfiguration.create();
        conf.set(HbaseSystemConfig.HBASE_ZOOKEEPER_QUORUM, HbaseSystemConfig.getInstance().getHbaseZookeeperQuorum());
        conf.set(HbaseSystemConfig.HBASE_ZOOKEEPER_PROPERTY_CLIENTPORT, HbaseSystemConfig.getInstance().getHbaseZookeeperPropertyClientPort());
        return conf;
    }
	public Configuration newLocalConf(){
		conf = new Configuration();
        InputStream i;
        try {
            i = ResourceUtil.getConfigPathAsStream(HBASE_SITE_XML);
            conf.addResource(i);
            i = ResourceUtil.getConfigPathAsStream(CORE_SITE_XML);
            conf.addResource(i);
            i = ResourceUtil.getConfigPathAsStream(HDFS_SITE_XML);
            conf.addResource(i);
            LOGGER.debug("load the configuration file...");
        } catch (FileNotFoundException e) {
            e.printStackTrace();
        }
        return conf;
	}
}

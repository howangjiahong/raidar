package com.fulan.hbase.constants;

import com.fulan.core.base.util.SystemPropertiesUtil;
import java.io.Serializable;
import java.util.Properties;

/**
 * @Author Yunxuan.Fan
 * @Description //读取hbase配置文件 hbase-config.properties
 * @Date 18:17 2020/8/17
 **/
public class HbaseSystemConfig implements Serializable {

    private static final long serialVersionUID = 1L;
    private static volatile HbaseSystemConfig hbaseSystemConfig;
    public static final String PACKAGE_WAY = "package";
    public static final String USER_PRINCIPAL = "user.principal";
    public static final String USER_KEYTAB_PATH = "user.keytab.path";
    public static final String KRB5_CONF_PATH = "krb5.conf.path";
    public static final String ZOOKEEPER_SERVER_PRINCIPAL = "zookeeper.server.principal";
    public static final String ZOOKEEPER_DEFAULT_LOGIN_CONTEXT_NAME = "zookeeper.default.login.context.name";
    public static final String ZOOKEEPER_SERVER_PRINCIPAL_KEY = "zookeeper.server.principal.key";
    public static final String ZOOKEEPER_SERVER = "zookeeper.server";
    public static final String HBASE_ZOOKEEPER_QUORUM = "hbase.zookeeper.quorum";
    public static final String HBASE_ZOOKEEPER_PROPERTY_CLIENTPORT = "hbase.zookeeper.property.clientPort";
    public static final String KERBEROS_AUTH = "kerberos.auth";
    public static Properties sysConfig = null;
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
    // kerberos 认证 1认证 0 否
    private String kerberosAuth;

    private HbaseSystemConfig() {
        sysConfig = SystemPropertiesUtil.getSystemConfigProperties("hbase-config.properties");
        userPrincipal = sysConfig.getProperty(USER_PRINCIPAL);
        userKeytabPath = sysConfig.getProperty(USER_KEYTAB_PATH);
        krb5ConfPath = sysConfig.getProperty(KRB5_CONF_PATH);
        zookeeperServerPrincipal = sysConfig.getProperty(ZOOKEEPER_SERVER_PRINCIPAL);
        zookeeperDefaultLoginContextName = sysConfig.getProperty(ZOOKEEPER_DEFAULT_LOGIN_CONTEXT_NAME);
        zookeeperServerPrincipalKey = sysConfig.getProperty(ZOOKEEPER_SERVER_PRINCIPAL_KEY);
        zookeeperServer = sysConfig.getProperty(ZOOKEEPER_SERVER);
        hbaseZookeeperQuorum = sysConfig.getProperty(HBASE_ZOOKEEPER_QUORUM);
        hbaseZookeeperPropertyClientPort = sysConfig.getProperty(HBASE_ZOOKEEPER_PROPERTY_CLIENTPORT);
        kerberosAuth = sysConfig.getProperty(KERBEROS_AUTH, "0");
    }

    /**
     * 获得系统配置单例
     */
    public static HbaseSystemConfig getInstance() {
        if (null == hbaseSystemConfig) {
            synchronized (HbaseSystemConfig.class) {
                if(null == hbaseSystemConfig) {
                    hbaseSystemConfig = new HbaseSystemConfig();
                }
            }
        }
        return hbaseSystemConfig;
    }

    /**
     * 获得对应的配置信息
     */
    public static Properties getSysConfig() {
        return sysConfig;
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

    public String getKerberosAuth() {
        return kerberosAuth;
    }
}

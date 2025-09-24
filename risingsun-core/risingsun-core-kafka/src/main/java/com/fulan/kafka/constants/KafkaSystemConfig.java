package com.fulan.kafka.constants;

import com.fulan.core.base.util.SystemPropertiesUtil;

import java.io.Serializable;
import java.util.Properties;

/**
 * @CLASSNAME KafkaSystemConfig
 * @DESCRIPTION //
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/8/19 9:44
 * @VSERSION 1.0
 **/
public class KafkaSystemConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static volatile KafkaSystemConfig kafkaSystemConfig;
    public static Properties sysConfig = null;
    // kafka brokers
    public static final String KAFKA_BROKERS = "kafka.brokers";
    public static final String KAFKA_SEND_BROKERS = "kafka.send.brokers";
    public static final String USER_PRINCIPAL = "user.principal";
    public static final String USER_KEYTAB_PATH = "user.keytab.path";
    public static final String ZOOKEEPER_SERVER_PRINCIPAL = "zookeeper.server.principal";
    public static final String ZOOKEEPER_DEFAULT_LOGIN_CONTEXT_NAME = "zookeeper.default.login.context.name";
    public static final String ZOOKEEPER_SERVER_PRINCIPAL_KEY = "zookeeper.server.principal.key";
    public static final String ZOOKEEPER_SERVER = "zookeeper.server";
    public static final String KERBEROS_AUTH = "kerberos.auth";
    public static final String DWS_TOPIC = "dws.topic";
    private String kafkaBrokers;
    //kafka投递的集群
    private String kafkaSendBrokers;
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
    // kerberos 认证 1认证 0 否
    private String kerberosAuth;

    private KafkaSystemConfig() {
        sysConfig = SystemPropertiesUtil.getSystemConfigProperties("kafka-config.properties");
        kafkaBrokers = sysConfig.getProperty(KAFKA_BROKERS);
        kafkaSendBrokers = sysConfig.getProperty(KAFKA_SEND_BROKERS);
        userPrincipal = sysConfig.getProperty(USER_PRINCIPAL);
        userKeytabPath = sysConfig.getProperty(USER_KEYTAB_PATH);
        zookeeperServerPrincipal = sysConfig.getProperty(ZOOKEEPER_SERVER_PRINCIPAL);
        zookeeperDefaultLoginContextName = sysConfig.getProperty(ZOOKEEPER_DEFAULT_LOGIN_CONTEXT_NAME);
        zookeeperServerPrincipalKey = sysConfig.getProperty(ZOOKEEPER_SERVER_PRINCIPAL_KEY);
        zookeeperServer = sysConfig.getProperty(ZOOKEEPER_SERVER);
        kerberosAuth = sysConfig.getProperty(KERBEROS_AUTH, "0");
    }

    /**
     * 获得系统配置单例
     */
    public static KafkaSystemConfig getInstance() {
        if (null == kafkaSystemConfig) {
            synchronized (KafkaSystemConfig.class) {
                if(null == kafkaSystemConfig) {
                    kafkaSystemConfig = new KafkaSystemConfig();
                }
            }
        }
        return kafkaSystemConfig;
    }

    /**
     * 获得对应的配置信息
     */
    public static Properties getSysConfig() {
        return sysConfig;
    }
    public String getPropertyVal(String name) {
        return sysConfig.getProperty(name);
    }
    public String getKafkaBrokers() {
        return kafkaBrokers;
    }

    public String getKafkaSendBrokers() {
        return kafkaSendBrokers;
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

    public String getKerberosAuth() {
        return kerberosAuth;
    }
}

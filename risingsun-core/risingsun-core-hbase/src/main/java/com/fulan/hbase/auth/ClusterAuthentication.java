package com.fulan.hbase.auth;

import com.fulan.core.base.util.ResourceUtil;
import com.fulan.hbase.constants.HbaseEnvConstant;
import com.fulan.hbase.constants.HbaseSystemConfig;
import com.fulan.hbase.constants.HdpConf;
import com.fulan.hbase.util.LoginUtil;
import org.apache.hadoop.conf.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.IOException;
import java.net.URISyntaxException;

/**
 * @CLASSNAME ClusterAuthentication
 * @DESCRIPTION 集群认证
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/8/25 15:13
 * @VSERSION 1.0
 **/
public class ClusterAuthentication {
    private static final Logger logger = LoggerFactory.getLogger(ClusterAuthentication.class);
    private static final String ZOOKEEPER_DEFAULT_LOGIN_CONTEXT_NAME = "Client";
    private static final String ZOOKEEPER_SERVER_PRINCIPAL_KEY = "zookeeper.server.principal";
    private static final String ZOOKEEPER_DEFAULT_SERVER_PRINCIPAL = "zookeeper/hadoop";
    private static final String USER_KEYTAB = "/config/hdpConf/" + System.getProperty(HbaseEnvConstant.ENV_KEY, HbaseEnvConstant.LOCAL) + "/user.keytab";

    /***
     * @Author Yunxuan.Fan
     * @Description //本地测试认证
     * @Date 15:38 2020/8/25
     * @Param [username]
     * @return void
     **/
    public static void authLocal(String username) throws IOException, URISyntaxException {
        String ukPath = ResourceUtil.getFileResourePath(USER_KEYTAB);
        HdpConf hdpConf = HdpConf.getInstance();
        Configuration conf = hdpConf.getConf();
        LoginUtil.setJaasConf(ZOOKEEPER_DEFAULT_LOGIN_CONTEXT_NAME, username, ukPath);
        LoginUtil.setZookeeperServerPrincipal(ZOOKEEPER_SERVER_PRINCIPAL_KEY, ZOOKEEPER_DEFAULT_SERVER_PRINCIPAL);
        LoginUtil.login(username, ukPath, hdpConf.getKrb5(), conf);
    }
    /**
     * @Author Yunxuan.Fan
     * @Description //集群运行登陆验证
     * @Date 15:38 2020/8/25
     * @Param []
     * @return void
     **/
    public static void auth() throws IOException, URISyntaxException {
        String kerberosAuth = HbaseSystemConfig.getInstance().getKerberosAuth();
        if ("0".equals(kerberosAuth)) {
            return;
        }
        String userPrincipal = HbaseSystemConfig.getInstance().getUserPrincipal();
        String userKeytabPath = HbaseSystemConfig.getInstance().getUserKeytabPath();
        String krb5ConfPath = HbaseSystemConfig.getInstance().getKrb5ConfPath();
        String zookeeperServerPrincipal = HbaseSystemConfig.getInstance().getUserPrincipal();
        String zookeeperDefaultLoginContextName = HbaseSystemConfig.getInstance().getZookeeperDefaultLoginContextName();
        String zookeeperServerPrincipalKey = HbaseSystemConfig.getInstance().getZookeeperServerPrincipalKey();
        logger.debug("principal: {}, keytab: {}, krb5: {}", userPrincipal, userKeytabPath, krb5ConfPath);

        Configuration conf = HdpConf.getInstance().getConf();
        LoginUtil.setJaasConf(zookeeperDefaultLoginContextName, userPrincipal, userKeytabPath);
        LoginUtil.setZookeeperServerPrincipal(zookeeperServerPrincipalKey, zookeeperServerPrincipal);
        LoginUtil.login(userPrincipal, userKeytabPath, krb5ConfPath, conf);
    }
}

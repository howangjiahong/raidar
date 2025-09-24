package com.fulan.core.base.util;

import com.fulan.core.base.constants.Constants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * @Author Yunxuan.Fan
 * @Description //properties工具类
 * @Date 18:00 2020/8/17
 **/
public class SystemPropertiesUtil {

    private static Logger log = LoggerFactory.getLogger(SystemPropertiesUtil.class);
    private SystemPropertiesUtil() {
        super();
    }
    /**
     * @return java.util.Properties
     * @Author Yunxuan.Fan
     * @Description //获取system_config.properties配置内容
     * @Date 18:00 2020/8/17
     * @Param []
     **/
    public static Properties getSystemConfigProperties(String configName) {
        Properties systemConfig = new Properties();
        InputStream is = null;
            try {
                String env = System.getProperty("env", Constants.ENVPRONAME);
                String path = "";
                if (Constants.ENVLOCALNAME.equals(env)) {
                    path = "config/hdpConf/" + env + "/"+configName;
                } else if (Constants.ENVDEVNAME.equals(env) || Constants.ENVPRONAME.equals(env)) {
                    path =  "config/" +configName;
                }
                systemConfig = ResourceUtil.loadPropertiesConfig(systemConfig, configName
                        , path);
                return systemConfig;
            } catch (Exception e) {
                log.error("读取系统配置文件config.properties失败", e);
                return null;
            } finally {
                if (is != null) {
                    try {
                        is.close();
                    } catch (IOException e) {
                        log.error(e.getMessage(), e);
                    }
                }
            }
    }

    public static Properties getConfigProperties(String configName,String... configPath) {
        Properties systemConfig = new Properties();
        InputStream is = null;
        try {
            String env = System.getProperty("env", Constants.ENVPRONAME);
            String path = "";
            if (Constants.ENVLOCALNAME.equals(env)) {
                path = configPath[0] + env + "/"+configName;
            } else if (Constants.ENVDEVNAME.equals(env) || Constants.ENVPRONAME.equals(env)) {
                path =  "config/" +configName;
            }
            systemConfig = ResourceUtil.loadPropertiesConfig(systemConfig, configName
                    , path);
            return systemConfig;
        } catch (Exception e) {
            log.error("读取系统配置文件config.properties失败", e);
            return null;
        } finally {
            if (is != null) {
                try {
                    is.close();
                } catch (IOException e) {
                    log.error(e.getMessage(), e);
                }
            }
        }
    }
    /**
     * @return java.util.Properties
     * @Author Yunxuan.Fan
     * @Description //获取系统配置指定配置文件内容
     * @Date 17:59 2020/8/17
     * @Param [fileName]
     **/
    public static Properties getFileProperties(String fileName) {
        InputStream in = null;
        Properties p = new Properties();
        try {
            in = SystemPropertiesUtil.class.getClassLoader().getResourceAsStream(fileName);
            p.load(in);
        } catch (IOException e) {
            log.error(e.getMessage(), e);
        }
        return p;
    }

    /**
     * @return java.util.Properties
     * @Author Yunxuan.Fan
     * @Description //获取系统配置指定配置文件内容
     * @Date 17:59 2020/8/17
     * @Param [is]
     **/
    public static Properties getSystemProperties(InputStream is) {
        Properties props = new Properties();
        try {
            props.load(is);
        } catch (IOException e) {
            log.error(e.getMessage(), e);
        }
        return props;
    }

    /**
     * @return java.util.Properties
     * @Author Yunxuan.Fan
     * @Description //获取系统配置指定配置文件内容
     * @Date 17:59 2020/8/17
     * @Param [path]
     **/
    public static Properties getSystemProperties(String path) {
        Properties props = new Properties();
        try (FileInputStream fis = new FileInputStream(path)) {
            props.load(fis);
        } catch (Exception e) {
            log.error("读取配置文件" + path + "失败", e);
        }
        return props;
    }


}

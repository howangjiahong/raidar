package com.fulan.kafka.constants;

import com.fulan.core.base.util.ResourceUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.Properties;

/**
 * @Author Yunxuan.Fan
 * @Description //读取offset指定位置
 * @Date 14:20 2020/8/26
 * @Param
 * @return
 **/
public class TopicPartitionConfig {
	protected static Logger logger = LoggerFactory.getLogger(TopicPartitionConfig.class);
    static Properties properties = new Properties();
    static{
        if(properties.isEmpty()){
            properties = ResourceUtil.loadPropertiesConfig(properties,"config/topic/topic_partition.properties");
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
    
    public static String getProperty(String key) {
        return getProperty(key, "");
    }
}

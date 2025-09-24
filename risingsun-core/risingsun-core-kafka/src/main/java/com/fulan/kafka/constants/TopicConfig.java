package com.fulan.kafka.constants;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.ResourceUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.StringUtil;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * @CLASSNAME TopicConfig
 * @DESCRIPTION 数据同步 topic映射关系
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/17 10:31
 * @VSERSION 1.0
 **/
public class TopicConfig {

    private static Logger logger = LoggerFactory.getLogger(TopicConfig.class);
    public static Properties properties;
    private static volatile TopicConfig topicConfig = null;

    public TopicConfig(){
        String env = System.getProperty("env", Constants.ENVPRONAME);
        String path = "";
        if(Constants.ENVPRONAME.equals(env)||Constants.ENVDEVNAME.equals(env)){
            path = "config/topic-config.properties";
        }else if(Constants.ENVLOCALNAME.equals(env)){
            path = "config/topic/topic-config.properties";
        }
        properties = ResourceUtil.loadPropertiesConfig(properties, "topic-config.properties",path);
    }

    /**
     * 获得系统配置单例
     */
    public static TopicConfig getInstance() {
        if (null == topicConfig) {
            synchronized (TopicConfig.class) {
                if(null == topicConfig) {
                    topicConfig = new TopicConfig();
                }
            }
        }
        return topicConfig;
    }

    /**
     * @Author Yunxuan.Fan
     * @Description //读取topic配置信息
     * @Date 10:46 2020/9/17
     * @Param [fileName]
     * @return java.util.Properties
     **/
    public static Properties getFileProperties(String fileName) {
        InputStream in = null;
        Properties properties = new Properties();
        try {
            in = TopicConfig.class.getClassLoader().getResourceAsStream(fileName);
            properties.load(in);
        } catch (IOException e) {
            logger.error(e.getMessage(), e);
        }
        return properties;
    }
    /**
     * 根据表名提取需要将数据下发到什么地方去
     * @param tableName
     * @return
     */
    public String getTopic(String tableName){
    	String shortTableName=tableName;
    	if(tableName.contains(Constants.COLON_DEMILITER)){
    		int demiliter = tableName.lastIndexOf(Constants.COLON_DEMILITER);
    		shortTableName=tableName.substring(demiliter+1);
    	}
    	String topic=properties.getProperty(shortTableName);
        return  topic;
    }
    /**
     * 判断表是否需要下发数据
     * @param tableName
     * @return
     */
    public  boolean isDown(String tableName){
    	String topic=getTopic(tableName);
    	if(StringUtil.isEmpty(topic)){
    		return false;
    	}
    	return true;
    }
    /**
     * 返回一条表需要下发到哪些TOPIC中
     * @param tableName
     * @return
     */
    public String[] getTopicReturnArr(String tableName){
    	String topic=getTopic(tableName);
    	if(StringUtil.isEmpty(topic)){
    		return null;
    	}
    	String[] arrTopic = topic.split(Constants.COMMA);
    	return arrTopic;
    }
}

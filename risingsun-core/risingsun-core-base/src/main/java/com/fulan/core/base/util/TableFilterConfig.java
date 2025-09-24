package com.fulan.core.base.util;

import org.apache.commons.lang3.StringUtils;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/**
 * @CLASSNAME TableFilterConfig
 * @DESCRIPTION
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/4/2 12:05
 * @VSERSION 1.0
 **/
public class TableFilterConfig {

    private static volatile TableFilterConfig tableFilterConfig;
    private static Properties needTableNameSysConfig = null;
    private static Properties notNeedTableNameSysConfig = null;
    private Map<String, Set<String>> needTableNameMap = null;
    private Map<String, Set<String>> notNeedTableNameMap = null;
    /**
     * 获得系统配置单例
     */
    public static TableFilterConfig getInstance() {
        if (null == tableFilterConfig) {
            synchronized (TableFilterConfig.class) {
                if (null == tableFilterConfig) {
                    tableFilterConfig = new TableFilterConfig();
                }
            }
        }
        return tableFilterConfig;
    }

    private TableFilterConfig() {
        needTableNameSysConfig = SystemPropertiesUtil.getConfigProperties("need-tablename-config.properties","config/constants/");
        notNeedTableNameSysConfig = SystemPropertiesUtil.getConfigProperties("not-need-tablename-config.properties","config/constants/");
        /**
         * 将每个系统对应的过滤的表名进行解析
         */
        needTableNameMap = convertSystemTableName(needTableNameSysConfig);
        notNeedTableNameMap = convertSystemTableName(notNeedTableNameSysConfig);
    }

    private Map<String, Set<String>> convertSystemTableName(Properties properties){
        Set<String> propertieNames = properties.stringPropertyNames();
        Map<String,Set<String>>  filterTableNameMap = new HashMap<>();
        if(properties == null){
            return filterTableNameMap;
        }
        propertieNames.forEach(name->{
           String value = properties.getProperty(name);
           if(StringUtils.isNotEmpty(value)){
               String[] values = value.split(",");
               Set valueSet = new HashSet<>(Arrays.asList(values));
               filterTableNameMap.put(name,valueSet);
           }
        });
        return  filterTableNameMap;
    }

    public Map<String, Set<String>> getNeedTableNameMap() {
        return needTableNameMap;
    }

    public Map<String, Set<String>> getNotNeedTableNameMap() {
        return notNeedTableNameMap;
    }
}

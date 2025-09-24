package com.fulan.kafka.constants;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fulan.core.base.util.PrintLogUtil;
import org.apache.commons.lang.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.HashMap;
import java.util.Map;

/**
 * @CLASSNAME ConsumerPartitionConfig
 * @DESCRIPTION 将根据表分区的数据进行指定partitionID
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/27 19:46
 * @VSERSION 1.0
 **/
public class ConsumerPartitionConfig {
    private transient static Logger logger = LoggerFactory.getLogger(ConsumerPartitionConfig.class);
    private static volatile ConsumerPartitionConfig consumerPartitionConfig;
    private static Map<String, Map<String, String>> partitionMap = null;

    public ConsumerPartitionConfig() {
        partitionMap = getConsumerPartition();
    }

    /**
     * 获得系统配置单例
     */
    public static ConsumerPartitionConfig getInstance() {
        if (null == consumerPartitionConfig) {
            synchronized (ConsumerPartitionConfig.class) {
                if (null == consumerPartitionConfig) {
                    consumerPartitionConfig = new ConsumerPartitionConfig();
                }
            }
        }
        return consumerPartitionConfig;
    }

    private Map<String, Map<String, String>> getConsumerPartition() {
        Map<String, Map<String, String>> consumerPartitionMap = new HashMap<>();
        try {
            String configFileName = "config/topic/consumer_partition.json";
            String json = readJsonFromFile(configFileName);
            if (StringUtils.isEmpty(json)) {
                return consumerPartitionMap;
            }
            JSONObject jsonObject = JSONArray.parseArray(json).getJSONObject(0);
            jsonObject.entrySet().forEach(info -> {
                String key = info.getKey();
                JSONObject jsonObject1 = (JSONObject) info.getValue();
                Map<String, String> partitonMap = jsonObject1.toJavaObject(Map.class);
                consumerPartitionMap.put(key, partitonMap);
            });
        } catch (Exception e) {
            logger.error("load source config from \"{}\" error",e.getMessage());
        }
        return consumerPartitionMap;
    }

    private String readJsonFromFile(String fileStr) {
        StringBuilder sb = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(ConsumerPartitionConfig.class.getClassLoader()
                .getResourceAsStream(fileStr)))) {
            char[] buffer = new char[1024];
            int len = 0;
            while ((len = reader.read(buffer)) > 0) {
                sb.append(new String(buffer, 0, len));
            }
        } catch (Exception e) {
            PrintLogUtil.printErr("load source config from \"{}\" error");
            logger.error("load source config from \"{}\" error", fileStr);
        }
        return sb.toString();
    }

    public Map<String, String> getPartitionMap(String topic) {
        if (partitionMap != null && partitionMap.containsKey(topic)) {
            return partitionMap.get(topic);
        }
        return null;
    }
}

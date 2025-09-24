package com.fulan.kafka.constants;

import com.alibaba.fastjson.JSON;
import com.fulan.core.base.config.ReadFileContents;
import com.fulan.core.base.exception.BusinessException;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * @Author: JiangDexiang
 * @Date: 2020/9/18 15:11
 * @Description: 投递的表字段定义: 加载 /config/json/* 下的所有json文件
 * @Version: 1.0
 */
public class ColumnListConfig extends ReadFileContents {
    private static Map<String, List<String>> map = new HashMap();

    static {
        readScriptJson();
    }

    public static List<String> getScriptList(String key) {
        return map.get(key);
    }

    private static Map<String, List<String>> readScriptJson() {
        String jsonStr = "";
        String path = "classpath*:/config/json/";
        String configFileName = path + "*.json";

        PathMatchingResourcePatternResolver r = new PathMatchingResourcePatternResolver();
        Resource[] resources = new Resource[0];
        try {
            resources = r.getResources(configFileName);
        } catch (IOException e) {
            new BusinessException("kafka:/config/json/*",e.getSuppressed());
        }
        for (Resource rr : resources) {
            String jsonFileName = rr.getFilename();
            String filePath = "config/json/" + jsonFileName;
            jsonStr = readJsonFromFile(filePath,ColumnListConfig.class);
            Map<String, List<String>> list = JSON.parseObject(jsonStr, Map.class);
            map.putAll(list);
        }
        return map;
    }
}

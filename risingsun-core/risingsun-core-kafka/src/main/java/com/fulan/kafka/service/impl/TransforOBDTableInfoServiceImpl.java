package com.fulan.kafka.service.impl;

import com.fulan.core.base.constants.Constants;
import org.apache.commons.lang3.StringUtils;
import java.util.HashMap;
import java.util.Map;

/**
 * @CLASSNAME TransforTableInfoServiceImpl
 * @DESCRIPTION 将数据提供给地图平台进行字段转换
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/19 19:39
 * @VSERSION 1.0
 **/
public class TransforOBDTableInfoServiceImpl {
    private static Map<String, Map<String, String>> tableDataMap = new HashMap<>();
    private static Map<String, String> tableNameMap = new HashMap<>();
    private static Map<String, String> tableRowKeyMap = new HashMap<>();

    static {
        /**
         * 查勘定损员清单
         */
        Map<String, String> claim_check_user_info = new HashMap<>();
        claim_check_user_info.put("comcode", "comcode");
        claim_check_user_info.put("survey_user_code", "check_usercode");
        claim_check_user_info.put("survey_user_name", "check_usename");
        claim_check_user_info.put("longitude", "longitude");
        claim_check_user_info.put("latitude", "latitude");
        claim_check_user_info.put("sign_status", "online_status");
        claim_check_user_info.put("mobile", "check_mobile");
        claim_check_user_info.put("last_task_time", "last_task_time");
        claim_check_user_info.put("tobe_task_num", "tobe_task_num");
        claim_check_user_info.put("county_code", "county_code");
        claim_check_user_info.put("province_code", "province_code");
        claim_check_user_info.put("city_code", "city_code");

        /**
         * 查勘员位置信息
         */
        Map<String, String> claim_check_user_gps = new HashMap<>();
        claim_check_user_gps.put("comcode", "comcode");
        claim_check_user_gps.put("survey_user_code", "check_usercode");
        claim_check_user_gps.put("survey_user_name", "check_usename");
        claim_check_user_gps.put("longitude", "longitude");
        claim_check_user_gps.put("latitude", "latitude");
        claim_check_user_gps.put("gps_time", "gps_time");
        claim_check_user_gps.put("county_code", "county_code");
        claim_check_user_gps.put("province_code", "province_code");
        claim_check_user_gps.put("city_code", "city_code");
        /**
         * 查勘车清单
         */
        Map<String, String> claim_check_vehicle_info = new HashMap<>();
        claim_check_vehicle_info.put("comcode", "comcode");
        claim_check_vehicle_info.put("plateno", "plate_no");
        claim_check_vehicle_info.put("longitude", "longitude");
        claim_check_vehicle_info.put("latitude", "latitude");
        claim_check_vehicle_info.put("latest_time", "latest_time");
        claim_check_vehicle_info.put("county_code", "county_code");
        claim_check_vehicle_info.put("province_code", "province_code");
        claim_check_vehicle_info.put("city_code", "city_code");
        /**
         * 查勘车位置信息
         */
        Map<String, String> claim_check_vehicle_gps = new HashMap<>();
        claim_check_vehicle_gps.put("comcode", "comcode");
        claim_check_vehicle_gps.put("plateno", "plate_no");
        claim_check_vehicle_gps.put("longitude", "longitude");
        claim_check_vehicle_gps.put("latitude", "latitude");
        claim_check_vehicle_gps.put("gps_time", "gps_time");
        claim_check_vehicle_gps.put("county_code", "county_code");
        claim_check_vehicle_gps.put("province_code", "province_code");
        claim_check_vehicle_gps.put("city_code", "city_code");
        /**
         * 案件信息
         */
        Map<String, String> claim_case_info = new HashMap<>();
        claim_case_info.put("comcode", "comcode");
        claim_case_info.put("registno", "registno");
        claim_case_info.put("case_type", "case_type");
        claim_case_info.put("report_time", "report_date");
        claim_case_info.put("damage_time", "damage_date");
        claim_case_info.put("canceldate", "cancle_date");
        claim_case_info.put("damageaddressx", "damage_longitude");
        claim_case_info.put("damageaddressy", "damage_latitude");
        claim_case_info.put("damageaddress", "damage_address");
        claim_case_info.put("casetp", "is_casetp");
        claim_case_info.put("survey_user_code", "check_usercode");
        claim_case_info.put("survey_user_name", "check_usename");
        claim_case_info.put("mobile", "check_mobile");
        claim_case_info.put("plate_no", "plate_no");
        claim_case_info.put("abnormal_case_type", "abnormal_case_type");
        claim_case_info.put("loss_person_num", "loss_person_num");
        claim_case_info.put("sumclaim", "max_claim_amt");
        claim_case_info.put("is_com_1_case", "is_com_1_case");
        claim_case_info.put("is_com_2_case", "is_com_2_case");
        claim_case_info.put("is_com_3_case", "is_com_3_case");
        claim_case_info.put("is_release_major_case", "is_release_major_case");
        claim_case_info.put("is_release_otcase", "is_release_otcase");
        claim_case_info.put("damageareadistrict", "damageareadistrict");
        claim_case_info.put("damageareaprovince", "damageareaprovince");
        claim_case_info.put("damageareacity", "damageareacity");
        claim_case_info.put("statistic_time", "statistic_time");

        tableDataMap.put("claim_check_user_info", claim_check_user_info);
        tableDataMap.put("claim_check_user_gps", claim_check_user_gps);
        tableDataMap.put("claim_check_vehicle_info", claim_check_vehicle_info);
        tableDataMap.put("claim_check_vehicle_gps", claim_check_vehicle_gps);
        tableDataMap.put("claim_case_info", claim_case_info);

        tableNameMap.put("ZHLP_T001_CLAIM_DWD_MAX_SURVEY_USER_SIGN", "claim_check_user_info");
        tableNameMap.put("ZHLP_T001_CLAIM_CHECK_USER_GPS", "claim_check_user_gps");
        tableNameMap.put("ZHLP_T001_CLAIM_CHECK_VEHICLE_INFO", "claim_check_vehicle_info");
        tableNameMap.put("ZHLP_T001_CLAIM_CHECK_VEHICLE_GPS", "claim_check_vehicle_gps");
        tableNameMap.put("ZHLP_T001_CLAIM_DWD_RP_DETAIL_INFO", "claim_case_info");

        tableRowKeyMap.put("claim_check_user_info", "check_usercode");
        tableRowKeyMap.put("claim_check_vehicle_info", "plate_no");
        tableRowKeyMap.put("claim_case_info", "registno");
    }

    /**
     * @return java.util.Map<java.lang.String, java.lang.String>
     * @Author Yunxuan.Fan
     * @Description //将OBD的字段进行转化
     * @Date 9:49 2020/9/21
     * @Param [tableName, rowkey, dataMap]
     **/
    public static Map<String, String> transforDataMap(String topic, String tableName, String rowkey, Map<String, String> dataMap) {
        Map<String, String> resultMap = new HashMap<>();
        Map<String, String> columnMap = tableDataMap.get(tableName);
        columnMap.entrySet().forEach(entry -> {
            String oldName = entry.getKey();
            String newName = entry.getValue();
            String value = StringUtils.defaultIfEmpty(dataMap.get(oldName), "");
            resultMap.put(newName, value);
        });
        return resultMap;
    }

    /**
     * @return java.lang.String
     * @Author Yunxuan.Fan
     * @Description //将OBD的表名进行转化
     * @Date 9:49 2020/9/21
     * @Param [tableName]
     **/
    public static String transforTableNme(String topic, String tableName) {
        String checkKey = transforCheckKey(topic,tableName);
        if (tableNameMap.containsKey(checkKey)) {
            return tableNameMap.get(checkKey);
        }
        return tableName;
    }

    /**
     * 获取删除操作的主键
     * @param tableName
     * @return
     */
    public static String  getTransForRowKey(String tableName){
        return tableRowKeyMap.get(tableName);
    }

    private static String transforCheckKey(String topic, String tableName) {
        int index = topic.indexOf("_DEV");
        if (index > 0) {
            topic = topic.substring(0, index);
        }
        String checkKey = topic + Constants.SPLIC_TOPIC + tableName;
        return checkKey;
    }

	public static Map<String, Map<String, String>> getTableMap() {
		return tableDataMap;
	}


}





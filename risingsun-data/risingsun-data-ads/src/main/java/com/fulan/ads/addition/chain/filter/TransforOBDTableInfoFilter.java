package com.fulan.ads.addition.chain.filter;

import com.fulan.ads.addition.chain.AbstractFiledFilterProcessHandler;
import com.fulan.kafka.service.impl.TransforOBDTableInfoServiceImpl;
import org.apache.commons.lang3.StringUtils;
import java.math.BigDecimal;
import java.util.Map;

/**
 * @CLASSNAME TransforOBDTableInfoFilter
 * @DESCRIPTION 地图平台数据转换
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/10/27 14:22
 * @VSERSION 1.0
 **/
public class TransforOBDTableInfoFilter extends AbstractFiledFilterProcessHandler {

    public TransforOBDTableInfoFilter() {
        this.filterTableNameSet.add("ZHLP_T001_CLAIM_DWD_MAX_SURVEY_USER_SIGN");
        this.filterTableNameSet.add("ZHLP_T001_CLAIM_CHECK_USER_GPS");
        this.filterTableNameSet.add("ZHLP_T001_CLAIM_CHECK_VEHICLE_INFO");
        this.filterTableNameSet.add("ZHLP_T001_CLAIM_CHECK_VEHICLE_GPS");
        this.filterTableNameSet.add("ZHLP_T001_CLAIM_DWD_RP_DETAIL_INFO");
    }

    @Override
    public Boolean filterHandler(String topic, String tableName,String rowKey, Map<String, String> context) {
        if ("claim_dwd_rp_detail_info".equals(tableName.toLowerCase())) {
            String countyCode = context.get("county_code");
            String provinceCode = context.get("province_code");
            String cityCode = context.get("city_code");
            if (StringUtils.isEmpty(countyCode) && StringUtils.isEmpty(provinceCode)
                    && StringUtils.isEmpty(cityCode)) {
                return false;
            }
        }
        return true;
    }

    @Override
    public String transforTableNameHandler(String topic, String tableName, String rowKey, Map<String, String> context) {
        String realTableName = TransforOBDTableInfoServiceImpl.transforTableNme(topic, tableName);
        return realTableName;
    }

    @Override
    public Map<String, String> transforDataHandler(String topic, String tableName,String rowKey, Map<String, String> context,String operationType) {
        Map<String, String> resultMap = TransforOBDTableInfoServiceImpl.transforDataMap(topic, tableName, "", context);
        if("claim_case_info".equals(tableName)){
            String prplcaseguidancevrify_id = context.get("prplcaseguidancevrify_id");
            if (StringUtils.isEmpty(prplcaseguidancevrify_id)){
                resultMap.put("is_release_major_case","0");
            }else{
                resultMap.put("is_release_major_case","1");
            }
            String statisticTime = resultMap.get("statistic_time");
            if(StringUtils.isNotEmpty(statisticTime) && statisticTime.length()>10){
                statisticTime = statisticTime.substring(0,10);
                resultMap.put("statistic_time",statisticTime);
            }
            String lossPersonNum = StringUtils.defaultIfEmpty(resultMap.get("loss_person_num"),"0");
            BigDecimal resultValue = new BigDecimal(lossPersonNum);
            String value = resultValue.stripTrailingZeros().toPlainString();
            resultMap.put("loss_person_num",value);
        }
        /**
         * 针对D操作拆分主键出来
         */
        String rowKeyName = TransforOBDTableInfoServiceImpl.getTransForRowKey(tableName);
        if("D".equals(operationType)){
            resultMap.clear();
            String rowKeyValue = rowKey;
            String[] rowKeyArry = rowKey.split("\\|");
            if(rowKeyArry.length>=2){
                rowKeyValue = rowKey.split("\\|")[1];
            }
            resultMap.put(rowKeyName,rowKeyValue);
        }
        return resultMap;
    }

    @Override
    public void removeHandler(String topic, String tableName, String rowKey, Map<String, String> context) {

    }

    @Override
    public boolean returnEmpty(String lastTableName,Map<String,String> transForDataMap, Map<String, String> context) {
            if("claim_check_user_gps".equals(lastTableName)
                    || "claim_check_vehicle_gps".equals(lastTableName)){
                String longitude = StringUtils.defaultIfEmpty(transForDataMap.get("longitude"),"0");
                String latitude = StringUtils.defaultIfEmpty(transForDataMap.get("latitude"),"0");

                int longitudeResult = new BigDecimal(longitude).compareTo(new BigDecimal("0"));
                int latitudeResult = new BigDecimal(latitude).compareTo(new BigDecimal("0"));

                if(longitudeResult == 0 || latitudeResult==0){
                    return  true;
                }
            }
          if("claim_case_info".equals(lastTableName)){
              String scnPrplregist = context.get("scn_tab_clmbusi_prplregist_prplregist");
              if(StringUtils.isEmpty(scnPrplregist)){
                  return  true;
              }
           }
          if("claim_check_user_info".equals(lastTableName)){
              String scbPrpduser=context.get("scn_tab_clmbusi_prpduser_prpduser");
              if(StringUtils.isEmpty(scbPrpduser)){
                  return  true;
              }
              String signStauts = context.get("sign_status");
              if(StringUtils.isEmpty(signStauts)){
                  return  true;
              }
          }
        return false;
    }
}

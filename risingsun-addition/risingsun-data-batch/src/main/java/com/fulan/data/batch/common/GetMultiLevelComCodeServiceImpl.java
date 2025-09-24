package com.fulan.data.batch.common;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import org.apache.commons.lang3.StringUtils;

import java.io.Serializable;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * @CLASSNAME GetMultiLevelOrganizationCodeServiceImpl
 * @DESCRIPTION 获取多级机构代码信息
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/16 15:46
 * @VSERSION 1.0
 **/
public class GetMultiLevelComCodeServiceImpl implements Serializable {
    private IBaseDao baseDao;
    private String COMCODE_TABLENAME =  Constants.EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS;
    private String ADMINISTRATIVE_AGENCY_CODE = Constants.CONFIGBUSI_T_PUB_POLICY_REGION_CFG;
    private static Set<String> tableNameSet = new HashSet<>();

    static {
        tableNameSet.add("claim_dws_rp_year_acnum");
        tableNameSet.add("claim_dws_occur_rp_day_num");
        tableNameSet.add("claim_dws_rp_day_hour_num");
        tableNameSet.add("claim_dws_rp_injured_acnum");
        tableNameSet.add("claim_dwd_rp_detail_info");
        tableNameSet.add("claim_dwd_overtime_casesinfo");
        tableNameSet.add("claim_dwd_rp_info");
        tableNameSet.add("claim_dwd_rp_clm_cashsum");
        tableNameSet.add("claim_dwd_rp_lost_items");
        tableNameSet.add("claim_dws_rp_clm_cashsum");
        tableNameSet.add("claim_dws_great_rp_num");
    }

    public GetMultiLevelComCodeServiceImpl() {
        baseDao = new BaseHBaseDaoImpl();
    }

    /**
     * @return java.util.Map<java.lang.String, java.lang.String>
     * @Author Yunxuan.Fan
     * @Description //获取行政机构代码
     * @Date 16:28 2020/9/16
     * @Param [comcode]
     **/
    private Map<String, String> getAdministrativeAgencyCode(String orgCode) {
        Map<String, String> comcodeMap = new HashMap<>();
        Map<String, String> resultMap = new HashMap<>();
        if (StringUtils.isNotEmpty(orgCode)) {
            String md5Pri = Md5Utils.getMd5Pri(new String[]{orgCode});
            String rowKey = md5Pri + Constants.ROWKEY_DEMILITER + orgCode;
            resultMap = baseDao.getRowMapByRowkey(ADMINISTRATIVE_AGENCY_CODE, rowKey);
        }
        comcodeMap.put("province_code", StringUtils.defaultIfEmpty(resultMap.get("province_code"), ""));
        comcodeMap.put("city_code", StringUtils.defaultIfEmpty(resultMap.get("city_code"), ""));
        comcodeMap.put("county_code", StringUtils.defaultIfEmpty(resultMap.get("county_code"), ""));
        return comcodeMap;
    }

    /**
     * @return java.util.Map<java.lang.String, java.lang.String>
     * @Author Yunxuan.Fan
     * @Description //获取多级机构代码
     * @Date 16:22 2020/9/16
     * @Param [comcode]
     **/
    private Map<String, String> getMultiLevelComcode(String comcode) {
        Map<String, String> comcodeMap = new HashMap<>();
        Map<String, String> resultMap = new HashMap<>();
        if (StringUtils.isNotEmpty(comcode)) {
            String md5Pri = Md5Utils.getMd5Pri(new String[]{comcode});
            String rowKey = md5Pri + Constants.ROWKEY_DEMILITER + comcode;
            resultMap = baseDao.getRowMapByRowkey(COMCODE_TABLENAME, rowKey);
        }
        comcodeMap.put("comcode",comcode);
        comcodeMap.put("comname", StringUtils.defaultIfEmpty(resultMap.get("cmpn_nm"), ""));
        comcodeMap.put("comcode1", StringUtils.defaultIfEmpty(resultMap.get("levl_1_cmpn_no"), ""));
        comcodeMap.put("comname1", StringUtils.defaultIfEmpty(resultMap.get("levl_1_cmpn_nm"), ""));
        comcodeMap.put("comcode2", StringUtils.defaultIfEmpty(resultMap.get("levl_2_cmpn_no"), ""));
        comcodeMap.put("comname2", StringUtils.defaultIfEmpty(resultMap.get("levl_2_cmpn_nm"), ""));
        comcodeMap.put("comcode3", StringUtils.defaultIfEmpty(resultMap.get("levl_3_cmpn_no"), ""));
        comcodeMap.put("comname3", StringUtils.defaultIfEmpty(resultMap.get("levl_3_cmpn_nm"), ""));
        comcodeMap.put("comcode4", StringUtils.defaultIfEmpty(resultMap.get("levl_4_cmpn_no"), ""));
        comcodeMap.put("comname4", StringUtils.defaultIfEmpty(resultMap.get("levl_4_cmpn_nm"), ""));
        comcodeMap.put("comcode5", StringUtils.defaultIfEmpty(resultMap.get("levl_5_cmpn_no"), ""));
        comcodeMap.put("comname5", StringUtils.defaultIfEmpty(resultMap.get("levl_5_cmpn_nm"), ""));
        comcodeMap.put("comcode6", StringUtils.defaultIfEmpty(resultMap.get("levl_6_cmpn_no"), ""));
        comcodeMap.put("comname6", StringUtils.defaultIfEmpty(resultMap.get("levl_6_cmpn_nm"), ""));
        return comcodeMap;
    }

    /**
     * @return java.lang.String
     * @Author Yunxuan.Fan
     * @Description //通过省市县代码获取机构代码
     * @Date 15:54 2020/9/24
     * @Param [provinceCode, countyCode, cityCode]
     **/
    private String getOrgCode(String countyCode, String provinceCode, String cityCode) {
        if (StringUtils.isEmpty(countyCode) && StringUtils.isEmpty(provinceCode)
                && StringUtils.isEmpty(cityCode)) {
            return Constants.SPACE;
        }
        String indexTableName = Constants.CONFIGBUSI_T_PUB_POLICY_REGION_CFG_INDEX_1;
        String indexMd5Pri = Md5Utils.getMd5Pri(new String[]{countyCode});
        String indexRowkey = indexMd5Pri + Constants.ROWKEY_DEMILITER +
                countyCode + Constants.ROWKEY_DEMILITER +
                cityCode + Constants.ROWKEY_DEMILITER +
                provinceCode;
        Map<String, String> resultMap = baseDao.getRowMapByRowkey(indexTableName, indexRowkey);
        String orgCode = resultMap.get("org_code");
        return orgCode;
    }
    /**
     * @Author Yunxuan.Fan
     * @Description //获取多级机构及行政区代码
     * @Date 17:09 2020/9/24
     * @Param [tableName, dataMap]
     * @return java.util.Map<java.lang.String,java.lang.String>
     **/
    public Map<String, String> getComcode(String tableName, Map<String, String> dataMap) {
        Map<String, String> resultMap = new HashMap<>();
        if (tableNameSet.contains(tableName.toLowerCase())) {
            String countyCode = dataMap.get("county_code");
            String provinceCode = dataMap.get("province_code");
            String cityCode = dataMap.get("city_code");
            String orgCode = getOrgCode(countyCode, provinceCode, cityCode);
            Map<String, String> comcodeMap = getMultiLevelComcode(orgCode);
            //对部分省级代码进行转换
            provinceCode = convertProvinceCode(provinceCode,cityCode);
            comcodeMap.put("county_code", StringUtils.defaultIfEmpty(countyCode,""));
            comcodeMap.put("province_code", StringUtils.defaultIfEmpty(provinceCode,""));
            comcodeMap.put("city_code", StringUtils.defaultIfEmpty(cityCode,""));
            resultMap.putAll(comcodeMap);
        }else{
            String comcode = dataMap.get("comcode");
            Map<String, String> comcodeMap = getMultiLevelComcode(comcode);
            Map<String, String> agencyCodeMap = getAdministrativeAgencyCode(comcode);
            resultMap.putAll(comcodeMap);
            resultMap.putAll(agencyCodeMap);
        }
        return resultMap;
    }

    public String convertProvinceCode(String provinceCode,String cityCode){
        if (StringUtils.isBlank(cityCode)) {
            return  provinceCode;
        }
        switch (cityCode){
            case "210200": provinceCode="210200"; break; //--大连分公司
            case "320500": provinceCode="320500"; break; //--苏州分公司
            case "320200": provinceCode="320200"; break; //--无锡分公司
            case "330200": provinceCode="330200"; break; //--宁波分公司
            case "350200": provinceCode="350200"; break; //--厦门分公司
            case "370200": provinceCode="370200"; break; //--青岛分公司
            case "441900": provinceCode="441900"; break; //--东莞分公司
            case "440300": provinceCode="440300"; break; //--深圳分公司
            default:break;
        }
        return provinceCode;
    }
}

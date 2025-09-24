package com.fulan.ads.test.common;


import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.ods.constants.JsonParsingConstants;
import org.apache.commons.lang3.StringUtils;

import java.util.HashMap;
import java.util.Map;

/**
 * 解析json中某个字段
 */
public class GetColValueFromJson {

    public static String getColumnValueFromJson(String json,String colName) {
        if (StringUtils.isBlank(json)) {
            return "";
        }
        if (StringUtils.isBlank(colName)) {
            return "";
        }
        json = json.replace("\n", "");
        json = json.replace("\r","");
//        json = json.replace("\t","");


        JSONObject jsonObject = JSONObject.parseObject(json);
        String columnValue = jsonObject.getString(colName);
        if (StringUtils.isNotBlank(columnValue)) {
            return columnValue;
        }
        HashMap<String, String> businessColumnMap = new HashMap<>();
        /**
         * 解析afterColumnList
         */
        if (jsonObject.containsKey(JsonParsingConstants.AFTER_COLUMNINFO_DSG)) {
            if (jsonObject.toString().contains(JsonParsingConstants.AFTER_COLUMN_LIST_ARRAY)) {
                //afterColumnList为JSONArray格式
                JSONArray afterColsJsonArray = jsonObject.getJSONArray(JsonParsingConstants.AFTER_COLUMNINFO_DSG);
                if (afterColsJsonArray!=null&&afterColsJsonArray.size()>0) {
                    JSONObject cols = (JSONObject)afterColsJsonArray.get(0);
                    for(Map.Entry<String,Object> col:cols.entrySet()){
                        /**
                         * 此处对业务字段名字进行小写处理  代码处理流程中其他位置不对业务字段名字的大小写做处理
                         */
                        businessColumnMap.put(col.getKey().toLowerCase(), String.valueOf(col.getValue()));
                    }
                }
            }else if(jsonObject.toString().contains(JsonParsingConstants.AFTER_COLUMN_LIST_OBJECT)){
                //afterColumnList为JSONObject格式
                JSONObject afterJsonObject = jsonObject.getJSONObject(JsonParsingConstants.AFTER_COLUMNINFO_DSG);
                for(Map.Entry<String,Object> col:afterJsonObject.entrySet()){
                    /**
                     * 此处对业务字段名字进行小写处理  代码处理流程中其他位置不对业务字段名字的大小写做处理
                     */
                    businessColumnMap.put(col.getKey().toLowerCase(), String.valueOf(col.getValue()));
                }
            }
        }
        /**
         * 解析columnList
         */
        if (jsonObject.containsKey(JsonParsingConstants.COLUMNINFO_DSG)) {
            if (jsonObject.toString().contains(JsonParsingConstants.COLUMN_LIST_ARRAY)) {
                //columnList为JSONArray格式
                JSONArray columnJsonArray = jsonObject.getJSONArray(JsonParsingConstants.COLUMNINFO_DSG);
                if (columnJsonArray!=null&&columnJsonArray.size()>0) {
                    JSONObject cols = (JSONObject)columnJsonArray.get(0);
                    for(Map.Entry<String,Object> col:cols.entrySet()){
                        /**
                         * 此处对业务字段名字进行小写处理  代码处理流程中其他位置不对业务字段名字的大小写做处理
                         */
                        businessColumnMap.put(col.getKey().toLowerCase(), String.valueOf(col.getValue()));
                    }
                }
            }else if(jsonObject.toString().contains(JsonParsingConstants.COLUMN_LIST_OBJECT)){
                //columnList为JSONObject格式
                JSONObject columnJsonObject = jsonObject.getJSONObject(JsonParsingConstants.COLUMNINFO_DSG);
                for(Map.Entry<String,Object> col:columnJsonObject.entrySet()){
                    /**
                     * 此处对业务字段名字进行小写处理  代码处理流程中其他位置不对业务字段名字的大小写做处理
                     */
                    businessColumnMap.put(col.getKey().toLowerCase(), String.valueOf(col.getValue()));
                }
            }
        }
        return businessColumnMap.get(colName);

    }
    public static String getColValFromColList(JSONObject jsonObject,String colName){
        if (!jsonObject.containsKey(colName)&&!jsonObject.containsKey(colName.toLowerCase())&&!jsonObject.containsKey(colName.toUpperCase())) {
            return "";
        }
        String colVal1 = jsonObject.get(colName)==null?"": jsonObject.get(colName).toString();
        String colVal2 = jsonObject.get(colName.toLowerCase())==null?"": jsonObject.get(colName.toLowerCase()).toString();
        String colVal3 = jsonObject.get(colName.toUpperCase())==null?"": jsonObject.get(colName.toUpperCase()).toString();


        if (StringUtils.isEmpty(colVal1)&&StringUtils.isEmpty(colVal2)&&StringUtils.isEmpty(colVal3)) {
            return "";
        }
        if (!StringUtils.isEmpty(colVal1)) {
            return colVal1;
        }
        if (!StringUtils.isEmpty(colVal2)) {
            return colVal2;
        }
        if (!StringUtils.isEmpty(colVal3)) {
            return colVal3;
        }
        return "";

    }

    public static void main(String[] args) {

        PrintLogUtil.printLog(getColumnValueFromJson("{\n" +
                "  \"owner\": \"CLMBUSI\",\n" +
                "  \"tableName\": \"PRPLREGIST\",\n" +
                "  \"operationType\": \"I\",\n" +
                "  \"columnNum\": 149,\n" +
                "  \"opTs\": \"2020-09-07 15:39:26\",\n" +
                "  \"scn\": \"14631319455736\",\n" +
                "  \"seqid\": \"5629\",\n" +
                "  \"tranid\": \"2814754066473902\",\n" +
                "  \"loaderTime\": \"2020-09-07 15:39:29\",\n" +
                "  \"rowid\": \"AAASoBAAFAAFyORAAB\",\n" +
                "  \"afterColumnList\": {\n" +
                "    \"REGISTNO\": \"RDFA320200000000381984\",\n" +
                "    \"POLICYNO\": \"PDEA19350122000004000001\",\n" +
                "    \"INSUREDMOBILE\": \"\",\n" +
                "    \"CLASSCODE\": \"D\",\n" +
                "    \"RISKCODE\": \"DEA\",\n" +
                "    \"POLICYTYPE\": \"1\",\n" +
                "    \"INSUREDCODE\": \"80291532793\",\n" +
                "    \"INSUREDNAME\": \"小平\",\n" +
                "    \"LICENSENO\": \"赣D32654\",\n" +
                "    \"LFLAG\": \"\",\n" +
                "    \"CASETYPE\": \"1\",\n" +
                "    \"CLAIMTYPE\": \"\",\n" +
                "    \"INDEMNITYDUTY\": \"0\",\n" +
                "    \"INDEMNITYDUTYRATE\": \"100\",\n" +
                "    \"ACCEPTFLAG\": \"Y\",\n" +
                "    \"COMCODE\": \"35010000\",\n" +
                "    \"COMCNAME\": \"福建分公司\",\n" +
                "    \"COMFLAG\": \"O\",\n" +
                "    \"CLAIMCOMCODE\": \"35010000\",\n" +
                "    \"CLAIMCOMCNAME\": \"福建分公司\",\n" +
                "    \"COMMIFLAG\": \"1\",\n" +
                "    \"OTHERPLACEFLAG\": \"1\",\n" +
                "    \"REPLACEREPAYFLAG\": \"0\",\n" +
                "    \"DISREPLACEREPAYFLAG\": \"0\",\n" +
                "    \"INVOLVEWOUND\": \"0\",\n" +
                "    \"DEATHDISABILITY\": \"0\",\n" +
                "    \"PROPFLAG\": \"0\",\n" +
                "    \"ISMAJORCASE\": \"\",\n" +
                "    \"REPORTFLAG\": \"\",\n" +
                "    \"FRAUDRISKFLAG\": \"\",\n" +
                "    \"DISPUTEFLAG\": \"\",\n" +
                "    \"CUSTOMNO\": \"80291532793\",\n" +
                "    \"CUSTOMLEVEL\": \"2\",\n" +
                "    \"MERCYFLAG\": \"0\",\n" +
                "    \"CASESUBTYPE\": \"0\",\n" +
                "    \"CASEEXCESSTYPE\": \"0\",\n" +
                "    \"CASETP\": \"1\",\n" +
                "    \"ISAMBULANCE\": \"0\",\n" +
                "    \"ESCAPEFLAG\": \"\",\n" +
                "    \"REPLEVYFLAG\": \"\",\n" +
                "    \"REPLEVYREASON\": \"\",\n" +
                "    \"THIRDCOMFLAG\": \"\",\n" +
                "    \"RISKCLASS\": \"\",\n" +
                "    \"INJUREEXTERIORCODE\": \"\",\n" +
                "    \"INJUREEXTERIORNAME\": \"\",\n" +
                "    \"CLAIMFLAG\": \"\",\n" +
                "    \"DRUNKENDRIVING\": \"\",\n" +
                "    \"ISTRAILER\": \"\",\n" +
                "    \"REPORTDATE\": \"2020-08-24 00:00:00\",\n" +
                "    \"REPORTHOUR\": \"15:26:14\",\n" +
                "    \"REPORTORNAME\": \"达达\",\n" +
                "    \"REPORTTYPE\": \"01\",\n" +
                "    \"REPORTORPHONENO\": \"13232342344\",\n" +
                "    \"REPORTORMOBILE\": \"\",\n" +
                "    \"REPORTORADDRESS\": \"\",\n" +
                "    \"LINKERNAME\": \"达达\",\n" +
                "    \"LINKERPHONENO\": \"13232342344\",\n" +
                "    \"LINKERMOBILE\": \"13232342344\",\n" +
                "    \"LINKERPOSTCODE\": \"\",\n" +
                "    \"LINKERADDRESS\": \"\",\n" +
                "    \"SITEFLAG\": \"1\",\n" +
                "    \"SCENEREGISTFALG\": \"1\",\n" +
                "    \"ISPOLICE\": \"0\",\n" +
                "    \"POLICEDATE\": \"\",\n" +
                "    \"REPAIRREPORT\": \"0\",\n" +
                "    \"CARADDRESS\": \"\",\n" +
                "    \"REGISTNATURE\": \"\",\n" +
                "    \"REPORTDRIVER\": \"刚刚\",\n" +
                "    \"ISSELFREGIST\": \"0\",\n" +
                "    \"SELFCHECK\": \"\",\n" +
                "    \"CANCELDATE\": \"\",\n" +
                "    \"CANCELPERSON\": \"\",\n" +
                "    \"CANCELLINKERNO\": \"\",\n" +
                "    \"CANCELPHONENO\": \"\",\n" +
                "    \"CANCELCONNECTION\": \"\",\n" +
                "    \"CANCELREASON\": \"\",\n" +
                "    \"CANCELEXPLANATION\": \"\",\n" +
                "    \"ALLVERIFYTIME\": \"\",\n" +
                "    \"SIMPLECASESFLAG\": \"9\",\n" +
                "    \"AUTOCOMPENSATE\": \"\",\n" +
                "    \"REMINDERSNO\": \"\",\n" +
                "    \"COMPLAINTSNO\": \"\",\n" +
                "    \"SUSPICIOUSCALL\": \"0\",\n" +
                "    \"CIFASTPAYMENT\": \"\",\n" +
                "    \"PAYTYPE\": \"\",\n" +
                "    \"ISCONTAINB\": \"\",\n" +
                "    \"PERILCOUNT\": \"\",\n" +
                "    \"CLAIMINDEMNITYDUTY\": \"0\",\n" +
                "    \"CLAIMINDEMNITYDUTYRATE\": \"100\",\n" +
                "    \"ENDDATE\": \"2020-10-14 00:00:00\",\n" +
                "    \"STARTDATE\": \"2019-10-15 00:00:00\",\n" +
                "    \"ORIGINENDDATE\": \"2020-10-14 00:00:00\",\n" +
                "    \"ORIGINSTARTDATE\": \"2019-10-15 00:00:00\",\n" +
                "    \"INPUTTIME\": \"2020-09-07 00:00:00\",\n" +
                "    \"INSERTTIMEFORHIS\": \"2020-09-07 15:39:25\",\n" +
                "    \"OPERATETIMEFORHIS\": \"2020-09-07 15:39:25\",\n" +
                "    \"CANGETREPAIRFACTORY\": \"0\",\n" +
                "    \"CARPROVINCE\": \"\",\n" +
                "    \"CARCITY\": \"\",\n" +
                "    \"CARDISTRICT\": \"\",\n" +
                "    \"CASEREGISTNO\": \"\",\n" +
                "    \"DUTYTIME\": \"\",\n" +
                "    \"DUTYOPINION\": \"\",\n" +
                "    \"DRIVERNO\": \"\",\n" +
                "    \"CASEPOLICYNO\": \"\",\n" +
                "    \"INSUREDACCOUNTID\": \"\",\n" +
                "    \"CLAIMERACCOUNTID\": \"\",\n" +
                "    \"CASEWORKWAY\": \"\",\n" +
                "    \"CONFIRMTYPE\": \"\",\n" +
                "    \"ISDLSUBROGATION\": \"0\",\n" +
                "    \"ISALLSMALLAMOUNTINJURY\": \"\",\n" +
                "    \"ISONLINECASE\": \"0\",\n" +
                "    \"CLAIMERAUTH\": \"0\",\n" +
                "    \"ISBINDINGALIPAY\": \"0\",\n" +
                "    \"ISINSURED\": \"0\",\n" +
                "    \"INSUREIDNO\": \"345567567\",\n" +
                "    \"INSUREPHONE\": \"13994587485\",\n" +
                "    \"OFFLINEPOLICY\": \"1\",\n" +
                "    \"CLASSIFYCASE\": \"\",\n" +
                "    \"CLASSIFYCASENAME\": \"\",\n" +
                "    \"ESTICASEENDDATE\": \"\",\n" +
                "    \"CUSTOMERPHONENO\": \"13232342344\",\n" +
                "    \"VITALPERSON\": \"\",\n" +
                "    \"ISAUTOSCHEDULESUCCESS\": \"\",\n" +
                "    \"RELATIONPOLICYNO\": \"\",\n" +
                "    \"POLICYSOURCE1\": \"\",\n" +
                "    \"POLICYSOURCE2\": \"1\",\n" +
                "    \"ORIGINALPOLICYNO\": \"\",\n" +
                "    \"ORIGINALPOLICYNOBI\": \"\",\n" +
                "    \"BINDINGSTATUS\": \"\",\n" +
                "    \"BIHANDLERCODE\": \"\",\n" +
                "    \"CIHANDLERCODE\": \"\",\n" +
                "    \"TOTALQUALITY\": \"0\",\n" +
                "    \"ALLVERIFYTIMEC\": \"\",\n" +
                "    \"ALLVERIFYTIMEW\": \"\",\n" +
                "    \"NEWPROCASEFLAG\": \"1\",\n" +
                "    \"SUMCLAIMFLAG\": \"\",\n" +
                "    \"AMLRISKLEVEL\": \"\",\n" +
                "    \"SELFAPPLYPAY\": \"\",\n" +
                "    \"ISNOSCENE\": \"\",\n" +
                "    \"ISSERIOUSCASE\": \"\",\n" +
                "    \"CHECKERCODE\": \"\",\n" +
                "    \"ISFEEREFORM\": \"\"\n" +
                "  }\n" +
                "}","scn"));
    }
}

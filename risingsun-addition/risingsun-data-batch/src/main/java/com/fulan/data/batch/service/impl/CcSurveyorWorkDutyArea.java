package com.fulan.data.batch.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.data.batch.model.SQLEntity;
import com.fulan.data.batch.service.AbstractService;
import com.fulan.data.batch.util.BasicTypeToString;
import com.fulan.hbase.dao.HbaseOperation;
import com.google.common.collect.Lists;
import org.apache.commons.lang3.StringUtils;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import scala.Tuple2;
import scala.reflect.ClassManifestFactory;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * @CLASSNAME CcSurveyorWorkDutyArea
 * @DESCRIPTION CC排班数据汇总
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/4/7 15:07
 * @VSERSION 1.0
 **/
public class CcSurveyorWorkDutyArea extends AbstractService {

    private String TABLE_NAME = Constants.SOURCE_PARTION + "OMCC_CC_SURVEYOR_WORK_DUTYAREA";
    private String INDEX_TABLE_NAME = Constants.DEST_PARTION + "IDX_OMCC_CC_SURVEYOR_WORK_DUTYAREA_INDEX_1";
    @Override
    protected void before() {

    }

    @Override
    protected void service(List<SQLEntity> sqlList) {
        for (SQLEntity sqlEntity : sqlList) {
            String sql = sqlEntity.getSql();
            String type = sqlEntity.getType();
            PrintLogUtil.printLog("---------->>>>>sql:" + sql);
            Dataset<Row> df = sqlContext.sql(sql);
            List<String> columns = Lists.newArrayList(df.columns());
            Broadcast<String> typeBroadcast = sc.broadcast(type, ClassManifestFactory.classType(String.class));
            Broadcast<List<String>> needColumnsBroadcast = sc.broadcast(columns, ClassManifestFactory.classType(List.class));
            df.toJavaRDD().foreachPartition(rowIterator -> {
                String operType = typeBroadcast.getValue();
                List<String> columnList = needColumnsBroadcast.getValue();
                while (rowIterator.hasNext()) {
                    Row row = rowIterator.next();
                    Map<String, String> dataMap = new HashMap<>();
                    columnList.forEach(column -> {
                        if (row.getAs(column) == null) {
                            dataMap.put(column, Constants.SPACE);
                        } else {
                            String value = BasicTypeToString.toString(row.getAs(column));
                            dataMap.put(column, value);
                        }
                    });
                    if ("insert".equals(operType)) {
                        saveSurveyorWorkDutyArea(dataMap);
                    } else if ("delete".equals(operType)) {
                        deleteSurveyorWorkDutyArea(dataMap);
                    }
                }
            });
        }
    }

    /**
     * 保存有效的区域排班
     *
     * @param dataMap
     */
    private void saveSurveyorWorkDutyArea(Map<String, String> dataMap) {

        /**
         * 将排期中重复的进行去重
         */
        String dutyDay = dataMap.get("duty_day");
        String surveyorCode = dataMap.get("surveyor_code");
        String scn = Long.toString(System.currentTimeMillis());
        Tuple2<String, String> tuple2 = super.createScn_general(scn,"0","A00");
        scn = tuple2._2;
        /**
         * 将排期中重复的进行去重
         */
        dutyDay = sortDutyDay(dutyDay);
        dataMap.put("duty_day", dutyDay);
        dataMap.put("etl_inst_dttm", DateUtil.getCurrentDateTime(""));
        dataMap.put("etl_job", "");
        dataMap.put("etl_src", "");
        dataMap.put("etl_stat_cd", "");
        dataMap.put("etl_sys_cd", "");
        dataMap.put("tableName", "CC_SURVEYOR_WORK_DUTYAREA");
        dataMap.put("etl_upd_dttm", DateUtil.getCurrentDateTime(""));
        dataMap.put("operationType", "U");
        dataMap.put("scn",scn);
        /**
         * 保存对应的source表
         */
        String sourceKey = getDutyAreaKey(dataMap);
        HbaseOperation.putOne(TABLE_NAME, Constants.HBASE_TABLES_FAMILY, sourceKey, dataMap, 3);

        /**
         * 保存对应index表
         */
        String indexKey = getDutyAreaIndexKey(surveyorCode,sourceKey);

        Map<String, String> indexMap = new HashMap<>();
        indexMap.put("surveyor_code", surveyorCode);
        indexMap.put("effective", "1");
        indexMap.put("etl_inst_dttm", DateUtil.getCurrentDateTime(""));
        indexMap.put("etl_job", "");
        indexMap.put("etl_src", "");
        indexMap.put("etl_stat_cd", "");
        indexMap.put("etl_sys_cd", "");
        indexMap.put("etl_upd_dttm", DateUtil.getCurrentDateTime(""));
        indexMap.put("operationType", "U");
        indexMap.put("scn",scn);
        indexMap.put("source_key", sourceKey);
        HbaseOperation.putOne(INDEX_TABLE_NAME, Constants.HBASE_TABLES_FAMILY, indexKey, indexMap, 3);
    }

    /**
     * 无效的区域排期删除,先标记为操作类型为D,再定期删除无效的数据
     *
     * @param dataMap
     */
    private void deleteSurveyorWorkDutyArea(Map<String, String> dataMap) {
        String sourceKey = getDutyAreaKey(dataMap);
        Map<String,String> saveMap = new HashMap<>();
        saveMap.put("etl_upd_dttm", DateUtil.getCurrentDateTime(""));
        saveMap.put("operationType", "D");
        HbaseOperation.putOne(TABLE_NAME, Constants.HBASE_TABLES_FAMILY, sourceKey, saveMap, 3);
        /**
         * 删除对应索引表
         */
        String surveyorCode = dataMap.get("surveyor_code");
        String indexKey = getDutyAreaIndexKey(surveyorCode,sourceKey);
        HbaseOperation.putOne(INDEX_TABLE_NAME, Constants.HBASE_TABLES_FAMILY, indexKey, saveMap, 3);
    }

    /**
     *获取 排班主表主键
     * @param dataMap
     * @return
     */
    private  String getDutyAreaKey(Map<String, String> dataMap){
        String cityCode = dataMap.get("city_code");
        String districtCode = dataMap.get("district_code");
        districtCode = StringUtils.defaultIfEmpty(districtCode, "00000000");
        String provinceCode = dataMap.get("province_code");
        provinceCode = convertProvinceCode(provinceCode, cityCode);
        String surveyorCode = dataMap.get("surveyor_code");
        dataMap.put("district_code",districtCode);
        dataMap.put("province_code",provinceCode);
        /**
         * 删除对应source表
         */
        String[] arry = new String[]{surveyorCode};
        String md5Key = Md5Utils.getMd5Pri(arry);
        String sourceKey = md5Key + Constants.ROWKEY_DEMILITER + surveyorCode
                + Constants.ROWKEY_DEMILITER + districtCode
                + Constants.ROWKEY_DEMILITER + cityCode
                + Constants.ROWKEY_DEMILITER + provinceCode;
       return  sourceKey;
    }
    /**
     *获取 排班索引表表主键
     * @param
     * @return
     */
    private String getDutyAreaIndexKey(String surveyorCode,String sourceKey){
        String[] indexArry = new String[]{surveyorCode};
        String indexMd5Key = Md5Utils.getMd5Pri(indexArry);
        String indexKey = indexMd5Key + Constants.ROWKEY_DEMILITER + surveyorCode + Constants.ROWKEY_DEMILITER + sourceKey;
        return indexKey;
    }

    /**
     * 针对排班日期进行排序
     * @param dutyDay
     * @return
     */
    private String sortDutyDay(String dutyDay){
        String[] dutyDayArry = dutyDay.replace(",,",",").split(",");
        Set<String> dutyDaySet = sort(dutyDayArry);
        dutyDay = StringUtils.join(dutyDaySet, ",");
        return dutyDay;
    }

    /**
     * 针对城市型机构代码进行转换
     *
     * @param provinceCode
     * @param cityCode
     * @return
     */
    private String convertProvinceCode(String provinceCode, String cityCode) {
        /**
         * 城市型分公司进行省的区域代码转换
         */
        cityCode = StringUtils.defaultIfEmpty(cityCode, Constants.SPACE);
        switch (cityCode) {
            case "210200":
                provinceCode = "210200";
                break; //--大连分公司
            case "320500":
                provinceCode = "320500";
                break; //--苏州分公司
            case "320200":
                provinceCode = "320200";
                break; //--无锡分公司
            case "330200":
                provinceCode = "330200";
                break; //--宁波分公司
            case "350200":
                provinceCode = "350200";
                break; //--厦门分公司
            case "370200":
                provinceCode = "370200";
                break; //--青岛分公司
            case "441900":
                provinceCode = "441900";
                break; //--东莞分公司
            case "440300":
                provinceCode = "440300";
                break; //--深圳分公司
            default:
                break;
        }
        return provinceCode;
    }


    private Set<String> sort(String[] dutyArry) {
        Set<String> dutySet = new HashSet<>(Arrays.asList(dutyArry));
        Set<String> sortSet = new TreeSet<String>((o1, o2) -> o1.compareTo(o2));
        sortSet.addAll(dutySet);
        return sortSet;
    }

    @Override
    protected void after() {

    }

    public static void main(String[] args) {
        String duty_day = "01,02,07,08,12,13,14,15,16,17,18,19,21,22,23,24,25,26,27,28,29,30,,03,,04,,07,18,22,29,,14,21,25,,28,";
        String[] dutyDayArry = duty_day.replace(",,",",").split(",");
        CcSurveyorWorkDutyArea ccSurveyorWorkDutyArea = new CcSurveyorWorkDutyArea();
        Set<String> dutyDaySet = ccSurveyorWorkDutyArea.sort(dutyDayArry);
        String dutyDay = StringUtils.join(dutyDaySet, ",");
        System.out.println(dutyDay);
    }
}

package com.fulan.ods.model;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.model.BaseModel;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.TableFilterConfig;
import com.fulan.ods.constants.JsonParsingConstants;
import com.fulan.ods.source.config.cache.SourceTableConfigCache;
import com.fulan.ods.source.config.model.SourceTableConfig;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import org.apache.commons.lang3.StringUtils;
import scala.Tuple2;
import java.util.Map;
import java.util.Set;

public class AbstractOriginalMessage extends BaseModel {
    static ScnGenerateServiceImpl scnGenerateService;
    static {
        scnGenerateService = new ScnGenerateServiceImpl();
    }


    /**
     * 解析json的after,兼容afterColumnList和columnList为JSONObject或JSONArray两种情况
     * wz
     */
    protected void jsonParsing_after(JSONObject jsonObject,Map<String, String> columnValues){
        /**
         * 解析afterColumnList
         */
        if (jsonObject.containsKey(JsonParsingConstants.AFTER_COLUMNINFO_DSG)) {
            //此处需注意 toString会去空格 例如:"afterColumnList": [{ --> "afterColumnList":[{
            if (jsonObject.toString().contains(JsonParsingConstants.AFTER_COLUMN_LIST_ARRAY)) {
                //afterColumnList为JSONArray格式
                JSONArray afterColsJsonArray = jsonObject.getJSONArray(JsonParsingConstants.AFTER_COLUMNINFO_DSG);
                this.jsonArrayParsing(afterColsJsonArray,columnValues);
            }else if(jsonObject.toString().contains(JsonParsingConstants.AFTER_COLUMN_LIST_OBJECT)){
                //afterColumnList为JSONObject格式
                JSONObject afterJsonObject = jsonObject.getJSONObject(JsonParsingConstants.AFTER_COLUMNINFO_DSG);
                this.jsonObjectParsing(afterJsonObject,columnValues);
            }
        }
        /**
         * 解析columnList
         */
        if (jsonObject.containsKey(JsonParsingConstants.COLUMNINFO_DSG)) {
            if (jsonObject.toString().contains(JsonParsingConstants.COLUMN_LIST_ARRAY)) {
                //columnList为JSONArray格式
                JSONArray columnJsonArray = jsonObject.getJSONArray(JsonParsingConstants.COLUMNINFO_DSG);
                this.jsonArrayParsing(columnJsonArray,columnValues);
            }else if(jsonObject.toString().contains(JsonParsingConstants.COLUMN_LIST_OBJECT)){
                //columnList为JSONObject格式
                JSONObject columnJsonObject = jsonObject.getJSONObject(JsonParsingConstants.COLUMNINFO_DSG);
                this.jsonObjectParsing(columnJsonObject,columnValues);
            }
        }
    }

    /**
     * 解析json的before
     */
    protected void jsonParsing_before(JSONObject jsonObject,Map<String, String> beforeColumnValues){
        if (jsonObject.containsKey(JsonParsingConstants.BEFORE_COLUMNINFO_DSG)) {
            if (jsonObject.toString().contains(JsonParsingConstants.BEFORE_COLUMN_LIST_ARRAY)) {
                //columnList为JSONArray格式
                JSONArray beforeColumnJsonArray = jsonObject.getJSONArray(JsonParsingConstants.BEFORE_COLUMNINFO_DSG);
                this.jsonArrayParsing(beforeColumnJsonArray,beforeColumnValues);
            }else if(jsonObject.toString().contains(JsonParsingConstants.BEFORE_COLUMN_LIST_OBJECT)){
                //columnList为JSONObject格式
                JSONObject beforeColumnJsonObject = jsonObject.getJSONObject(JsonParsingConstants.BEFORE_COLUMNINFO_DSG);
                this.jsonObjectParsing(beforeColumnJsonObject,beforeColumnValues);
            }
        }
    }

    /**
     * 当afterColumnList beforeColumnList columnList为JSONArray时,解析字段
     * @param jsonArray
     * @param ColumnValues
     */
    private void jsonArrayParsing(JSONArray jsonArray,Map<String, String> ColumnValues){
        if (jsonArray!=null&&jsonArray.size()>0) {
            JSONObject cols = (JSONObject)jsonArray.get(0);
            for(Map.Entry<String,Object> col:cols.entrySet()){
                /**
                 * 此处对业务字段名字进行小写处理  代码处理流程中其他位置不对业务字段名字的大小写做处理
                 */
                ColumnValues.put(col.getKey().toLowerCase(), String.valueOf(col.getValue()));
            }
        }
    }

    /**
     * 当afterColumnList beforeColumnList columnList为JSONObject时,解析字段
     * @param jsonObject
     * @param ColumnValues
     * wz
     */
    private void jsonObjectParsing(JSONObject jsonObject,Map<String, String> ColumnValues){
         for(Map.Entry<String,Object> col:jsonObject.entrySet()){
             /**
              * 此处对业务字段名字进行小写处理  代码处理流程中其他位置不对业务字段名字的大小写做处理
              */
             ColumnValues.put(col.getKey().toLowerCase(), String.valueOf(col.getValue()));
         }
    }




    /**
     *创建scn
     */
    protected Tuple2<String, String> createScn(String sourceSystem,String tableName,String oriScn,String oriSeqid,String oriPriority,
                                               Map<String,String> columnValues,ScnGenerateServiceImpl.Type type){
        Tuple2<String, String> tuple2 = scnGenerateService.createScn(sourceSystem, tableName, oriScn, oriSeqid, oriPriority,
                columnValues, null, ScnGenerateServiceImpl.Type.DSG);
        return tuple2;
    }

    /**
     * 创建rowkey 该方法不对外开放
     */
    protected String createRowKey(String sourceSystem,String tableName,Map<String,String> columnValues){
        SourceTableConfig sourceTableConfig = SourceTableConfigCache.getSourceTableConfig(sourceSystem, tableName);
        if(sourceTableConfig==null){
            return "";
        }
        String[] rowkeyVals = this.getColValues(columnValues,sourceTableConfig.getRowkeyCols());
        for(String val:rowkeyVals){
            if(StringUtils.isEmpty(val)){
                return Constants.EMPTY_STR;
            }
        }
        String md5Pri = Md5Utils.getMd5Pri(getColValues(columnValues,sourceTableConfig.getMd5Cols()));
        String rowkeyTemp = StringUtils.join(rowkeyVals, Constants.ROWKEY_DEMILITER);
        String rowkey=md5Pri + Constants.ROWKEY_DEMILITER + rowkeyTemp;
        return rowkey;
    }
    /**
     * 创建beforeRowkey 该方法不对外开放
     */
    protected String createRowKeyBefore(String sourceSystem,String tableName,Map<String, String> beforeColumnValues){
        String rowkey_before=this.createRowKey(sourceSystem, tableName, beforeColumnValues);
        return rowkey_before;
    }


    /**
     *校验before和After是否一致
     *一致返回true
     *不一致返回false
     */
    protected boolean  checkBeforeAndAfter(Map<String, String> columnValues,Map<String, String> beforeColumnValues) {
        boolean isSameOfBeforeAndAfter=true;
        if (beforeColumnValues.size() == 0) {
            return true;
        }
        if (columnValues.size() != beforeColumnValues.size()) {
            isSameOfBeforeAndAfter = false;
        } else {
            for (String key : columnValues.keySet()) {
                if (!StringUtils.equals(columnValues.get(key), beforeColumnValues.get(key))) {
                    isSameOfBeforeAndAfter = false;
                    break;
                }
            }
        }
        return isSameOfBeforeAndAfter;
    }

    public String getColValue(Map<String, String> columnValues,String colName){
        String value=columnValues.get(colName);
        if(StringUtils.isEmpty(value)){
            value=columnValues.get(colName.toLowerCase());
        }
        return value;
    }
    public String[] getColValues(Map<String, String> columnValues,String[] cols) {
        String[] result = new String[cols.length];
        int i = 0;
        for (String col : cols) {
            result[i++] = getColValue(columnValues,col);
        }
        return result;
    }
    /**
     * 判断表是否为需要的表
     * @param sourceSystem
     * @param tableName
     * @return
     */
    protected boolean tableIsNeed(String sourceSystem,String tableName){
        tableName = tableName.toUpperCase();
        /**
         * 在不需要的表配置中，判定当前系统表是否存在,存在即为不需要,直接返回
         */
        Map<String,Set<String>> notNeedTableNameMap = TableFilterConfig.getInstance().getNotNeedTableNameMap();
        if(notNeedTableNameMap.containsKey(sourceSystem)){
            Set<String> tableNameSet = notNeedTableNameMap.get(sourceSystem);
            if(tableNameSet.contains(tableName)){
                return false;
            }
        }
        /**
         *
         */
        SourceTableConfig sourceTableConfig = SourceTableConfigCache.getSourceTableConfig(sourceSystem,tableName);
        if(sourceTableConfig==null){
            return false;
        }
        Map<String,Set<String>> needTableNameMap = TableFilterConfig.getInstance().getNeedTableNameMap();
        /**
         * 在source配置中存在的即为需要接入的表,显式的配置更小范围的限制,缩小接入表的范围
         */
        if(needTableNameMap.containsKey(sourceSystem)){
            Set<String> tableNameSet = needTableNameMap.get(sourceSystem);
            if(!tableNameSet.contains(tableName)){
                return false;
            }
        }
        return true;
    }

}

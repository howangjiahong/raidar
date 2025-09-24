package com.fulan.ods.model;

import com.alibaba.fastjson.JSONObject;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.constants.JsonParsingConstants;
import com.fulan.ods.enumeration.MessageOperType;
import com.fulan.ods.exception.ErrorMessageUtil;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import com.fulan.ods.util.OrigianlMessageParseUtil;
import org.apache.commons.lang.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.spark.streaming.kafka010.OffsetRange;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Tuple2;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 接收到的dsg原始消息类
 *
 * @author wz
 */
public class OriginalMessage extends AbstractOriginalMessage {
    public static final long serialVersionUID = 5788845418554214604L;
    protected transient Logger logger = LoggerFactory.getLogger(this.getClass());
    private ConsumerRecord<String, String> consumerRecord;
    private Integer taskPartition ;
    /**
     * kafka相关信息字段
     */
    private String topic;
    private String partitionId;
    private String startOffset;
    private String endOffset;
    private String groupId;
    private String offset;
    private OffsetRange[] offsetRanges;

    public OffsetRange[] getOffsetRanges() {
        return offsetRanges;
    }

    public void setOffsetRanges(OffsetRange[] offsetRanges) {
        this.offsetRanges = offsetRanges;
    }

    public Integer getTaskPartition() {
        return taskPartition;
    }

    public void setTaskPartition(Integer taskPartition) {
        this.taskPartition = taskPartition;
    }

    /**
     * json技术字段
     */
    private String tableName;
    private String owner;
    private String tranid;
    private String loaderTime;
    private String opTs;
    private MessageOperType operationType;
    private String oriPriority;
    private String priority;
    private String seqId;
    private String oriScn;
    private String scn;
    private String rowId;
    /**
     * 解析json添加的字段
     */
    private final Map<String, String> columnValues = new HashMap<String, String>();
    private final Map<String, String> beforeColumnValues = new HashMap<String, String>();
    private String sourceSystem;
    private String oriMessageJson;
    private JSONObject jsonObject;
    private String rowkey;
    private String rowkey_before;
    private String indexMRowkey;
    private String sourceRowkey;
    /**
     * 是否通过验证
     */
    private boolean isValid = true;
    /**
     * 表是否为需要接入的数据，true表示需求，false表示不需要
     */
    private boolean isNeed=true;

    /**
     * 终止性异常标记
     * 如果此标记为true表示异常必须终止
     */
    private boolean stop=false;
    /**
     * 存在可持续的异常
     */
    private boolean continueError=false;
    /**
     * 是否过期 true表示过期,false表示过期
     */
    private boolean expire=false;
    /**
     * 重投次数
     */
    private long ct_num=0;

    private boolean isSuccessSaveIndexM=false;

    public ConsumerRecord<String, String> getConsumerRecord() {
        return consumerRecord;
    }

    public void setConsumerRecord(ConsumerRecord<String, String> consumerRecord) {
        this.consumerRecord = consumerRecord;
    }

    /**
     * message表的异常存储信息，根据异常的顺序存储
     * LinkedHashMap<阶段,Tuple2<异常代码, 异常描述>>
     */
    private LinkedHashMap<String, Tuple2<String, String>> messageErrMap=new LinkedHashMap<>();
    /**
     * 物理异常表的异常存储信息,根据异常的顺序存储
     * LinkedHashMap<物理表名,Tuple2<异常代码, 异常描述>>
     */
    private LinkedHashMap<String,Tuple2<String, String>> physicalErrMap=new LinkedHashMap<>();
    /**
     * source表的异常存储信息，根据异常的顺序存储
     * LinkedHashMap<阶段,Tuple2<异常代码, 异常描述>>
     */
    private LinkedHashMap<String,Tuple2<String, String>> sourceErrMap=new LinkedHashMap<>();
    /**
     * 汇总层的异常信息，根据异常的顺序存储
     * LinkedHashMap<阶段,Tuple2<异常代码, 异常描述>>
     */
    private LinkedHashMap<String,Tuple2<String, String>> summaryErrMap=new LinkedHashMap<>();

    /**
     * @Author Yunxuan.Fan
     * @Description //TODO
     * @Date 18:34 2020/8/27
     * @Param [sourceSystem, json, consumerRecord, groupid]
     * @return
     **/
    public OriginalMessage(String sourceSystem,ConsumerRecord<String,String>consumerRecord,Map<String,String> offsetInfo){
        this(sourceSystem,consumerRecord.value());
        this.offset = Long.toString(consumerRecord.offset());
        this.topic = consumerRecord.topic();
        this.partitionId = Long.toString(consumerRecord.partition());
        if(offsetInfo!=null&&!offsetInfo.isEmpty()){
            this.startOffset=offsetInfo.get("k_start_offset");
            this.endOffset=offsetInfo.get("k_end_offset");
            this.groupId=offsetInfo.get("groupId");
        }
    }

    /**
     *构造OrigianlMessage对象
     * @param sourceSystem 源数据所在系统号
     * @param json 源数据json
     * @param offsetInfo 源数据所在kafka中的offset信息
     */
    public OriginalMessage(String sourceSystem,String json,Map<String,String> offsetInfo,String offset){
        this(sourceSystem,json);
        this.offset=offset;
        // OFFFSET信息赋值
        if(offsetInfo!=null&&!offsetInfo.isEmpty()){
            this.topic=offsetInfo.get("k_topicId");
            this.partitionId=offsetInfo.get("k_partitionId");
            this.startOffset=offsetInfo.get("k_start_offset");
            this.endOffset=offsetInfo.get("k_end_offset");
            this.groupId=offsetInfo.get("groupId");
        }
    }

    /**
     * @Author JiangDexiang
     * @Version  1.0
     * @Date 2020/11/25 18:08
     *
     * @param sourceSystem
     * @param json
     * @param bool
     * @Return
     * @Description 简化对象创建过程，用于批次去重
     */
    public OriginalMessage(String sourceSystem,String json,boolean bool){
        this.jsonObject= JSONObject.parseObject(json);
        this.sourceSystem=this.systemCodeConversion(sourceSystem,jsonObject);
        this.tableName=OrigianlMessageParseUtil.getExceptionTableName(json).toUpperCase();

        String scn_temp = StringUtil.maskNumString(OrigianlMessageParseUtil.getExceptionValue(json,JsonParsingConstants.RGEX_SCN), 15);
        String seqId_temp = StringUtil.maskNumString(OrigianlMessageParseUtil.getExceptionValue(json,JsonParsingConstants.RGEX_SEQID), 10);

        this.scn = scn_temp + seqId_temp;
        jsonParsing_after(this.jsonObject,this.columnValues);
        this.rowkey=createRowKey(this.sourceSystem,this.tableName,this.columnValues);
        this.indexMRowkey=this.rowkey;
        this.sourceRowkey=this.rowkey;

    }

    /**
     *构造originalMessage
     * @param sourceSystem 源数据所在系统
     * @param json 源数据json
     */
    public OriginalMessage(String sourceSystem,String json){
        try {
            this.oriMessageJson=json;
            this.jsonObject= JSONObject.parseObject(json);
            //系统级过滤
            this.sourceSystem=this.systemCodeConversion(sourceSystem,jsonObject);
            this.tableName=OrigianlMessageParseUtil.getExceptionTableName(this.oriMessageJson).toUpperCase();
            /**
             * 判断表是否为需要的表
             */
            this.isNeed=this.tableIsNeed(this.sourceSystem, OrigianlMessageParseUtil.getExceptionTableName(this.oriMessageJson));
            if(isNeed==false){
                return;
            }
            /*
             * 解析JSON after
             */
            jsonParsing_after(this.jsonObject,this.columnValues);
            /*
             * 解析Json before
             */
            jsonParsing_before(this.jsonObject,this.beforeColumnValues);
            /*
             * 解析Json other
             */
            jsonParsing_other();
            /*
             * 创建SCN
             */
            if("omcc".equals(this.sourceSystem.toLowerCase()) && !this.oriScn.startsWith("000000000000000")){
                Long time = DateUtil.cString2Timestamp(this.loaderTime,"").getTime();
                this.oriScn = Long.toString(time);
            }
            Tuple2<String, String> scnInfo=createScn(this.sourceSystem,this.tableName,this.oriScn,this.seqId,this.oriPriority,columnValues,
                    ScnGenerateServiceImpl.Type.DSG);
            this.scn=scnInfo._2;
            this.priority=scnInfo._1;


            /*
             * 基于after创建rowkey
             */
            this.rowkey=createRowKey(this.sourceSystem,this.tableName,this.columnValues);
            this.indexMRowkey=this.rowkey;
            this.sourceRowkey=this.rowkey;
            if(StringUtil.isEmpty(this.rowkey)){
                /*
                 * 表示数据无效
                 */
                this.isValid=false;
                String errorInfo=this.sourceSystem+"_"+this.tableName+"_"+"rowkey is null";
                this.addMessageErrMap("OriginalMessage", "MESSAGE-ERROR-1003",errorInfo);
            }
            else{
                this.rowkey=this.rowkey+Constants.ROWKEY_DEMILITER+this.scn;
            }
            /*
             * 基于before创建rowkey
             */
            this.rowkey_before=createRowKeyBefore(this.sourceSystem,this.tableName,this.beforeColumnValues);
            if(!StringUtil.isEmpty(this.rowkey_before)){
                this.rowkey_before=this.rowkey_before+Constants.ROWKEY_DEMILITER+this.scn;
            }
            /**
             * 添加技术字段
             */
            this.addTechnicalFields();
        }catch (Exception e){
            logger.error("解析消息出现异常,消息为:{}"+json+"\n异常信息为:"+e.getMessage());
            this.isValid= false;
            this.addMessageErrMap("assembleOriginalMessageFromDsg", "MESSAGE-ERROR-1001", BusinessException.getErrorMessage(e));
        }
    }
    /**
     * 使用在库的数据创建一个Message对象，主要用于回退操作
     * @param indbMap
     * @param json
     */
    public OriginalMessage(Map<String,String> indbMap,String json){
        this.sourceSystem=this.getColValue(indbMap, JsonParsingConstants.SOURCESYSTEM);
        this.tableName=this.getColValue(indbMap, JsonParsingConstants.TABLE);
        this.opTs=this.getColValue(indbMap, JsonParsingConstants.OP_TS);
        this.scn=this.getColValue(indbMap, JsonParsingConstants.SCN);
        this.columnValues.putAll(indbMap);//这个地方存放的是枚举值转换后的值
        this.rowkey=this.getColValue(indbMap, JsonParsingConstants.MESS_KEY);
        this.sourceRowkey=this.rowkey;
        this.loaderTime=this.getColValue(indbMap, JsonParsingConstants.LOADER_TIME);
        this.rowId=this.getColValue(indbMap, JsonParsingConstants.ROW_ID);
        this.oriMessageJson=json;
        this.operationType=MessageOperType.DELETE;//操作类型赋值为delete
        this.priority=this.getColValue(indbMap, JsonParsingConstants.PRIORITY);
        this.rowkey_before=this.getColValue(indbMap, JsonParsingConstants.MESS_BEFORE_KEY);
        this.oriPriority=this.getColValue(indbMap, JsonParsingConstants.PRIORITY_ORIGINAL);
    }
    /**
     * 解析json的other
     */
    protected void jsonParsing_other(){
        /*
         * json上的技术字段封装 该部分针对具体json格式灵活调整
         */
        this.tableName = jsonObject.getString(JsonParsingConstants.TABLE).toUpperCase();
        this.owner = jsonObject.getString(JsonParsingConstants.OWNER);
        this.tranid = jsonObject.getString(JsonParsingConstants.TRANID);
        this.loaderTime = jsonObject.getString(JsonParsingConstants.LOADER_TIME);
        this.rowId = jsonObject.getString(JsonParsingConstants.ROW_ID);
        this.seqId = jsonObject.getString(JsonParsingConstants.SEQ_ID);
        this.oriScn = jsonObject.getString(JsonParsingConstants.SCN);
        this.oriPriority = jsonObject.getString(JsonParsingConstants.PRIORITY);
        if(StringUtil.isEmpty(this.oriPriority)){
            this.oriPriority = jsonObject.getString(JsonParsingConstants.PRIORITY.toUpperCase());
        }
        String fk_dsg=jsonObject.getString(JsonParsingConstants.OPERATION_TYPE);
        this.operationType =MessageOperType.getOperTypeByValue(fk_dsg.toUpperCase());
        this.opTs = jsonObject.getString(JsonParsingConstants.OP_TS);


    }
    /**
     * 添加技术字段到MAP中，用于后续的SourceRecord的流转
     */
    protected void addTechnicalFields(){
        Map<String,String> otherMap=new HashMap<String,String>();
        otherMap.put(JsonParsingConstants.OWNER,this.owner);
        otherMap.put(JsonParsingConstants.TRANID,this.tranid);
        otherMap.put(JsonParsingConstants.LOADER_TIME,this.loaderTime);
        otherMap.put(JsonParsingConstants.ROW_ID,this.rowId);
        otherMap.put(JsonParsingConstants.SEQ_ID,this.seqId);
        otherMap.put(JsonParsingConstants.SCN_ORIGINAL,this.oriScn);
        otherMap.put(JsonParsingConstants.PRIORITY_ORIGINAL,this.oriPriority);
        otherMap.put(JsonParsingConstants.OPERATION_TYPE,this.operationType.getValue());
        otherMap.put(JsonParsingConstants.OP_TS,this.opTs );

        otherMap.put(JsonParsingConstants.SCN,this.scn);
        otherMap.put(JsonParsingConstants.PRIORITY,this.priority);

        otherMap.put(JsonParsingConstants.MESS_KEY,this.rowkey);
        otherMap.put(JsonParsingConstants.MESS_BEFORE_KEY,this.rowkey_before);
        otherMap.put(JsonParsingConstants.INDEX_M_KEY,this.indexMRowkey);

        otherMap.put(JsonParsingConstants.TABLE, this.tableName);
        otherMap.put(JsonParsingConstants.SOURCESYSTEM, this.sourceSystem);
        otherMap.put(JsonParsingConstants.ETL_UPD_TM,DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
        /**
         * 以下字段为客户要求的字段
         */
        otherMap.put(Constants.ETL_CRT_TM,DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT3));
        otherMap.put(Constants.UPD_SYS,this.sourceSystem);
        if(this.getOperationType().getValue().equals("D")){
            otherMap.put(Constants.ETL_STAT_CD,"D");
        }
        else{
            otherMap.put(Constants.ETL_STAT_CD,"");
        }
        otherMap.put(Constants.ETL_JOB,"");
        otherMap.put(Constants.ETL_SRC,"");

        this.columnValues.putAll(otherMap);
        this.beforeColumnValues.putAll(otherMap);
    }

    public String getTopic() {
        return topic;
    }

    public String getPartitionId() {
        return partitionId;
    }

    public String getStartOffset() {
        return startOffset;
    }

    public String getEndOffset() {
        return endOffset;
    }

    public String getGroupId() {
        return groupId;
    }

    public String getOffset() {
        return offset;
    }

    public String getTableName() {
        return tableName;
    }

    public String getOwner() {
        return owner;
    }

    public String getTranid() {
        return tranid;
    }

    public void setTranid(String tranid) {
        this.tranid = tranid;
    }

    public String getLoaderTime() {
        return loaderTime;
    }

    public void setLoaderTime(String loaderTime) {
        this.loaderTime = loaderTime;
    }

    public String getOpTs() {
        return opTs;
    }
    public Long getOpTsLong() {
        Date date = DateUtil.dateUnified(this.opTs);
        if (date==null) {
            return null;
        }else {
            return date.getTime();
        }
    }

    public MessageOperType getOperationType() {
        return operationType;
    }


    public String getOriPriority() {
        return oriPriority;
    }


    public String getPriority() {
        return priority;
    }


    public String getSeqId() {
        return seqId;
    }


    public String getOriScn() {
        return oriScn;
    }

    public String getScn() {
        return scn;
    }


    public String getRowId() {
        return rowId;
    }


    public Map<String, String> getColumnValues() {
        return columnValues;
    }


    public Map<String, String> getBeforeColumnValues() {
        return beforeColumnValues;
    }


    public String getSourceSystem() {
        return sourceSystem;
    }

    public String getOriMessageJson() {
        return oriMessageJson;
    }

    public boolean isValid() {
        return isValid;
    }

    public void setValid(boolean isValid) {
        this.isValid = isValid;
    }

    public String getRowkey() {
        return rowkey;
    }

    public String getRowkey_before() {
        return rowkey_before;
    }

    public boolean isStop() {
        return stop;
    }

    public void setStop(boolean stop) {
        this.stop = stop;
    }

    public boolean isContinueError() {
        return continueError;
    }

    public void setContinueError(boolean continueError) {
        this.continueError = continueError;
    }

    public LinkedHashMap<String, Tuple2<String, String>> getMessageErrMap() {
        return messageErrMap;
    }

    public void setMessageErrMap(LinkedHashMap<String, Tuple2<String, String>> messageErrMap) {
        this.messageErrMap = messageErrMap;
    }

    public LinkedHashMap<String, Tuple2<String, String>> getPhysicalErrMap() {
        return physicalErrMap;
    }

    public void setPhysicalErrMap(LinkedHashMap<String, Tuple2<String, String>> physicalErrMap) {
        this.physicalErrMap = physicalErrMap;
    }

    public LinkedHashMap<String, Tuple2<String, String>> getSourceErrMap() {
        return sourceErrMap;
    }

    public void setSourceErrMap(LinkedHashMap<String, Tuple2<String, String>> sourceErrMap) {
        this.sourceErrMap = sourceErrMap;
    }

    /**
     * 添加汇总层异常
     * @param tableName
     * @param errorCode
     * @param errorMessage
     */
    public void addSummaryErrMap(String tableName,String errorCode,String errorMessage){
        ErrorMessageUtil.addErrorInfoToErrMap(this.summaryErrMap, tableName, errorCode, errorMessage);
    }
    /**
     * 添加物理异常
     * @param tableName 表名
     * @param errorCode 错误类型
     * @param errorMessage 错误信息
     */
    public void addPhysicalErrMap(String tableName,String errorCode,String errorMessage){
        ErrorMessageUtil.addErrorInfoToErrMap(this.physicalErrMap, tableName, errorCode, errorMessage);
    }

	/**
	 * 添加Message异常
	 * @param tableName 表名
	 * @param errorCode 错误类型
	 * @param errorMessage 错误信息
	 */
	public void addMessageErrMap(String tableName,String errorCode,String errorMessage){
		ErrorMessageUtil.addErrorInfoToErrMap(this.messageErrMap, tableName, errorCode, errorMessage);
	}
	/**
	 * 添加Source异常
	 * @param tableName 表名
	 * @param errorCode 错误类型
	 * @param errorMessage 错误信息
	 */
	public void addSourceErrMap(String tableName,String errorCode,String errorMessage){
		ErrorMessageUtil.addErrorInfoToErrMap(this.sourceErrMap, tableName, errorCode, errorMessage);
	}


    /**
     * 返回物理异常的个数
     * @return 物理异常的个数
     */
    public int getPhysicalErrNum(){
        return ErrorMessageUtil.getErrNum(this.physicalErrMap);
    }
    public int getSourceErrNum(){
    	return ErrorMessageUtil.getErrNum(this.sourceErrMap);
    }
    public int getSummaryErrNum(){
    	return ErrorMessageUtil.getErrNum(this.summaryErrMap);
    }
    /**
     * 返回message异常个数
     * @return message异常个数
     */
    public int getMessageErrNum(){
        return ErrorMessageUtil.getErrNum(this.messageErrMap);
    }


    public String getColumnValue(String colName){
        return this.columnValues.get(colName);
    }
    public String[] getColumnValues(String[] cols) {
        String[] result = new String[cols.length];
        int i = 0;
        for (String col : cols) {
            result[i++] = getColumnValue(col);
        }
        return result;
    }
    public String getBeforeColumnValue(String colName){
        return this.beforeColumnValues.get(colName);
    }
    public String[] getBeforeColumnValues(String[] cols) {
        String[] result = new String[cols.length];
        int i = 0;
        for (String col : cols) {
            result[i++] = getBeforeColumnValue(col);
        }
        return result;
    }
    /**
     * 获取异常Rowkey
     * @return 异常表的rowkey
     */
    public String getExceptionRowkey(){
        String exceptionKey = "";
        if(StringUtil.isEmpty(this.rowkey)){
            String time = this.oriMessageJson;//DateUtil.getCurrentDateTime("");
            exceptionKey =Md5Utils.md5(time).substring(0, 6)+Constants.ROWKEY_DEMILITER+Md5Utils.md5(time);
        }
        else{
            exceptionKey =this.rowkey+Constants.ROWKEY_DEMILITER+this.sourceSystem+Constants.ROWKEY_DEMILITER+this.getTableName();
        }
        return exceptionKey;
    }

    public String getGrimExceptionRowkey(){
        String exceptionKey = "";
        String time = this.oriMessageJson;//DateUtil.getCurrentDateTime("");
        exceptionKey =Md5Utils.md5(time).substring(0, 6)+Constants.ROWKEY_DEMILITER+Md5Utils.md5(time);
        return exceptionKey;
    }
    public boolean isExpire() {
        return expire;
    }

    public void setExpire(boolean expire) {
        this.expire = expire;
    }

    public String getIndexMRowkey() {
        return indexMRowkey;
    }
    /**
     * 如果包含befroe返回true 否则返回false
     * @return
     */
    public boolean hasBefore(){
        JSONObject obj = JSONObject.parseObject(this.oriMessageJson);
        if(obj.containsKey(JsonParsingConstants.BEFORE_COLUMNINFO_DSG)){
            return true;
        }
        return false;
    }

    public boolean isNeed() {
        return isNeed;
    }

    public void setNeed(boolean isNeed) {
        this.isNeed = isNeed;
    }

    /**
     * 获取indexM的表名
     * @return
     */
    public String getIndexMTableName(){
        String putTableName =Constants.INDEX_PARTION+"IDX_"+ this.getSourceSystem().toUpperCase() + "_"+this.getTableName()+"_INDEX_M";
        return putTableName;
    }


    public String getIndex2MTableName(){
        String putTableName =Constants.INDEX_PARTION+"IDX_"+ this.getSourceSystem().toUpperCase() + "_"+this.getTableName()+"_INDEX_2M";
        return putTableName;
    }

    public LinkedHashMap<String, Tuple2<String, String>> getSummaryErrMap() {
        return summaryErrMap;
    }

    public void setSummaryErrMap(
            LinkedHashMap<String, Tuple2<String, String>> summaryErrMap) {
        this.summaryErrMap = summaryErrMap;
    }

    public long getCt_num() {
        return ct_num;
    }

    public void setCt_num(long ct_num) {
        this.ct_num = ct_num;
    }

    public boolean isSuccessSaveIndexM() {
        return isSuccessSaveIndexM;
    }

    public void setSuccessSaveIndexM(boolean isSuccessSaveIndexM) {
        this.isSuccessSaveIndexM = isSuccessSaveIndexM;
        if(isSuccessSaveIndexM==false){
            this.stop=true;
        }
    }

    private String systemCodeConversion(String owner,JSONObject jsonObject){
        if(StringUtil.isEmpty(owner)){
            return "";
        }
        if(owner.toLowerCase().equals("zhlp")){
            owner = jsonObject.getString(Constants.OWNER);
        }
        if(owner.toLowerCase().equals("mobileclaim")){
            return "YDLPBUSI";
        }
        if(owner.toLowerCase().equals("p09autoowner")){
            return "CLMBUSI";
        }
        if(owner.toLowerCase().equals("obd")){
            return "OBD";
        }
        if(owner.toLowerCase().equals("omcc")){
            return "OMCC";
        }
		return owner;
	}

	public String getTableInfo(){
		StringBuffer sb=new StringBuffer("");
		sb.append(" :"+this.getTableName()+":"+this.getRowkey()+":"+this.getScn()
				+":isNeed="+this.isNeed()+":isValid="+isValid()+":isStop="+isStop()+":isExpire="+isExpire()
				+":messageErr="+this.messageErrMap.size()
				+":sourceErr="+this.sourceErrMap.size()
				+":physicalErr="+this.physicalErrMap.size()
				+":summaryErr="+this.summaryErrMap.size());
		return sb.toString();
	}

	public String getSourceRowkey() {
		return sourceRowkey;
	}

	public void setSourceRowkey(String sourceRowkey) {
		this.sourceRowkey = sourceRowkey;
	}

}

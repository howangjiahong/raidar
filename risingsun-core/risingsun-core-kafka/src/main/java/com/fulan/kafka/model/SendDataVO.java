package com.fulan.kafka.model;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.lang.StringUtils;

import com.alibaba.fastjson.JSONObject;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.model.BaseModel;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.StringUtil;
import com.fulan.kafka.service.impl.TransforOBDTableInfoServiceImpl;
/**
 * 数据下发对象
 * 需要将数据下发给下游系统时 
 * 封装此对象
 * @author Administrator
 *
 */
public class SendDataVO extends BaseModel{
	/**
	 * 对象主键
	 */
	private String rowkey;
	/**
	 * 来源表表名 
	 * 这里存放hbase的表名
	 */
	private String sourceTableName;
	/**
	 * 来源数据主键
	 */
	private String sourceRowkey;
	/**
	 * 目标信息
	 * 如果投递到KAKFA 此字段存储TOPIC信息
	 */
	private String targetInfo;
	/**
	 * 原始消息对象
	 */
	private String oriInfo;
	/**
	 * 下发给下游的封装好的消息
	 */
	private String sendDataInfo;
	/**
	 * 数据下发时间
	 */
	private String sendTime=DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT);
	/**
	 * 数据下发结果 true表示下发成功，false表示下发失败
	 */
	private boolean sendResult=false;
	/**
	 * 操作类型
	 */
	private String operationType;
	/**
	 * 数据版本号
	 */
	private String rowlock;
	/**
	 * 线程名称
	 */
	private String threadname;
	/**
	 * 生产JSON的map对象
	 */
	private Map<String,String> indbMap=new HashMap<String,String>();
	public SendDataVO(){
		
	}
	
	public SendDataVO(String dataInfo){
		this.oriInfo=dataInfo;
		this.rowkey=Md5Utils.md5(dataInfo).substring(0, 6)+Constants.ROWKEY_DEMILITER+Md5Utils.md5(dataInfo);
	}
	/**
	 * 使用带下发的来源系统数据信息封装下发对象
	 * @param dataInfo 数据格式 表名 _KFKFL_主键_KAFAK目标TOPIC
	 * @return
	 */
	public static SendDataVO getSendDataVO(String dataInfo){
		String[] arr=dataInfo.split(Constants.SENDDATA_DELIMITER);
		SendDataVO vo=new SendDataVO();
		vo.setSourceTableName(arr[0]);
		vo.setSourceRowkey(arr[1]);
		vo.setTargetInfo(arr[2]);
		vo.setOriInfo(dataInfo);
//		String rowKey =Md5Utils.md5(dataInfo).substring(0, 6)+Constants.ROWKEY_DEMILITER+Md5Utils.md5(dataInfo);
//		vo.setRowkey(rowKey);
		return vo;
	}
	/**
	 * 如果是投递给地图平台的数据
	 * 部分字段名需要重新转换
	 * @param topic topic名
	 * @param dataMap 数据
	 * @return
	 */
	public Map<String,String> transforDataMap(String topic,Map<String,String> dataMap){
		String shortTableName=this.getShortTableName();
		String checkKey = topic+ Constants.SPLIC_TOPIC+shortTableName;
		Map<String,Map<String,String>> tableMap=TransforOBDTableInfoServiceImpl.getTableMap();
		if(dataMap == null || tableMap.containsKey(checkKey) ==false){
            return dataMap;
        }
		Map<String,String> resultMap = new HashMap<String,String>();
		Map<String,String> columnMap = tableMap.get(checkKey);
		for(String oldName:dataMap.keySet()){
			String newName=columnMap.get(oldName);
			if(StringUtil.isEmpty(newName)){
				newName=oldName;
			}
			String value=dataMap.get(oldName);
			resultMap.put(newName,value);
		}
        return resultMap;
	}
	public String getSourceTableName() {
		return sourceTableName;
	}

	public void setSourceTableName(String sourceTableName) {
		this.sourceTableName = sourceTableName;
	}

	public String getSourceRowkey() {
		return sourceRowkey;
	}

	public void setSourceRowkey(String sourceRowkey) {
		this.sourceRowkey = sourceRowkey;
	}

	public String getTargetInfo() {
		return targetInfo;
	}

	public void setTargetInfo(String targetInfo) {
		this.targetInfo = targetInfo;
	}

	public String getOriInfo() {
		return oriInfo;
	}

	public void setOriInfo(String oriInfo) {
		this.oriInfo = oriInfo;
	}
	/**
	 * 创建投递的JSON
	 * @return
	 */
	public String getSendDataInfo() {
		if(!StringUtil.isEmpty(this.sendDataInfo)){
			return this.sendDataInfo;
		}
		Map<String,Object> resultMap=new HashMap<String,Object>();
		resultMap.put("tableName",this.getShortTableName());
		resultMap.put("key", this.getSourceRowkey());
		resultMap.put("opTs", this.sendTime);
		resultMap.put("rowlock",this.getRowlock());
		resultMap.put("operationType",this.getOperationType());
		
		Map<String,String> dataMap=this.getIndbMap();
		dataMap.put("rowkey",this.getSourceRowkey());
		
		
        dataMap.entrySet().removeIf(m ->
                m.getKey().startsWith("sk_tab_")
                || m.getKey().startsWith("scn_tab_")
                || m.getKey().startsWith("target_scn_")
                || m.getKey().startsWith("summery_sign_"));

        List<Map<String,String>> list=new ArrayList<Map<String,String>>();
        list.add(dataMap);
        resultMap.put("afterColumnList", list);
        this.sendDataInfo = JSONObject.toJSONString(resultMap);
		return sendDataInfo;
	}

	public void setSendDataInfo(String sendDataInfo) {
		this.sendDataInfo = sendDataInfo;
	}

	public String getSendTime() {
		return sendTime;
	}

	public void setSendTime(String sendTime) {
		this.sendTime = sendTime;
	}

	public boolean isSendResult() {
		return sendResult;
	}

	public void setSendResult(boolean sendResult) {
		this.sendResult = sendResult;
	}
	public String getRowkey() {
		if(!StringUtil.isEmpty(this.rowkey)){
			return this.rowkey;
		}
		StringBuffer sb=new StringBuffer(this.getOriInfo());
		sb.append(this.getTargetInfo());
		String key=Md5Utils.md5(sb.toString()).substring(0, 6)+Constants.ROWKEY_DEMILITER+Md5Utils.md5(sb.toString());
		this.rowkey=key;
		return rowkey;
	}
	public String getExceptionRowkey(){
		String key=Md5Utils.md5(this.getOriInfo()).substring(0, 6)+Constants.ROWKEY_DEMILITER+Md5Utils.md5(this.getOriInfo());
		return key;
	}
	public void setRowkey(String rowkey) {
		this.rowkey = rowkey;
	}
	
	public String getOperationType() {
		return operationType;
	}

	public void setOperationType(String operationType) {
		this.operationType = operationType;
	}

	public String getRowlock() {
		return rowlock;
	}

	public void setRowlock(String rowlock) {
		this.rowlock = rowlock;
	}
	
	public String getThreadname() {
		return threadname;
	}

	public void setThreadname(String threadname) {
		this.threadname = threadname;
	}

	/**
	 * 生产用于异常处理的数组
	 * @return
	 */
	public String[] getExceptionArr(){
		String[] arr={
			this.sourceTableName,
			this.sourceRowkey,
			this.targetInfo,
			this.oriInfo
		};
		return arr;
	}
	/**
	 * 获取表名，无库名
	 * @return
	 */
	public String getShortTableName(){
		String shortTableName=this.sourceTableName;
    	if(this.sourceTableName.contains(Constants.COLON_DEMILITER)){
    		int demiliter = this.sourceTableName.lastIndexOf(Constants.COLON_DEMILITER);
    		shortTableName=this.sourceTableName.substring(demiliter+1);
    	}
    	return shortTableName;
	}
	public Map<String, String> getIndbMap() {
		return indbMap;
	}

	public void setIndbMap(Map<String, String> indbMap) {
		this.operationType=indbMap.get("operationType");
		this.rowlock=indbMap.get("rowlock");
		indbMap.remove("operationType");
		indbMap.remove("rowlock");
		this.indbMap = indbMap;
	}
	
}

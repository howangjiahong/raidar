package com.fulan.ods.unitTest;

import java.io.File;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.unitTest.TestBase;
import com.fulan.core.base.util.StringUtil;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.kafka.constants.KafkaEnvConstant;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.util.ReadJsonFileUtil;
import com.fulan.ods.util.SourceTableNameUtil;

/**
 * 单元测试的基础类
 * @author Administrator
 *
 */
public class OdsTestBase extends TestBase {
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	public void delete(String[][] indexM,String[][] source_index,String[][] dws_dwd,
			String[][] indexM_YDLPBUSI,String[][] source_index_YDLPBUSI,String[][] dws_dwd_YDLPBUSI){
		String sysCode="CLMBUSI";
		for(String[] arr1:indexM){
			String tableName=arr1[0];
			if(StringUtil.isEmpty(tableName)){
				continue;
			}
			String rowkey=arr1[1];
			String indexMName=this.getIndexMTableName(sysCode, tableName);
			String sourceName=this.getSourceHBaseTableName(sysCode, tableName);
			baseDao.deleteRow(indexMName,rowkey);
			baseDao.deleteRow(sourceName,rowkey);
		}
		
		for(String[] arr1:source_index){
			String tableName=arr1[0];
			if(StringUtil.isEmpty(tableName)){
				continue;
			}
			String rowkey=arr1[1];
			String indexName=this.getSourceIndexHBaseTableName(sysCode, tableName);
			baseDao.deleteRow(indexName,rowkey);
		}
		
		for(String[] arr1:dws_dwd){
			String tableName=arr1[0];
			if(StringUtil.isEmpty(tableName)){
				continue;
			}
			String rowkey=arr1[1];
			String indexName=this.getPhysicalHBaseTableName(tableName);
			baseDao.deleteRow(indexName,rowkey);
		}
		sysCode="YDLPBUSI";
		if(indexM_YDLPBUSI!=null){
			for(String[] arr1:indexM_YDLPBUSI){
				String tableName=arr1[0];
				if(StringUtil.isEmpty(tableName)){
					continue;
				}
				String rowkey=arr1[1];
				String indexMName=this.getIndexMTableName(sysCode, tableName);
				String sourceName=this.getSourceHBaseTableName(sysCode, tableName);
				baseDao.deleteRow(indexMName,rowkey);
				baseDao.deleteRow(sourceName,rowkey);
			}
			
			for(String[] arr1:source_index_YDLPBUSI){
				String tableName=arr1[0];
				if(StringUtil.isEmpty(tableName)){
					continue;
				}
				String rowkey=arr1[1];
				String indexName=this.getSourceIndexHBaseTableName(sysCode, tableName);
				baseDao.deleteRow(indexName,rowkey);
			}
			
			for(String[] arr1:dws_dwd_YDLPBUSI){
				String tableName=arr1[0];
				if(StringUtil.isEmpty(tableName)){
					continue;
				}
				String rowkey=arr1[1];
				String indexName=this.getPhysicalHBaseTableName(tableName);
				baseDao.deleteRow(indexName,rowkey);
			}
		}
		
		
		
	}
	
	/**
	 * 获取source的表名
	 * @param sysCode
	 * @param tableName
	 * @return
	 */
	protected String getSourceHBaseTableName(String sysCode,String tableName){
		String htableName=SourceTableNameUtil.getSourceHBaseTableName(sysCode, tableName);
		return htableName;
	}
	/**
	 * 获取source_index的表名
	 * @param sysCode
	 * @param tableName
	 * @return
	 */
	protected String getSourceIndexHBaseTableName(String sysCode,String tableName){
		String htableName =SourceTableNameUtil.getSourceIndexHBaseTableName(sysCode, tableName);
		return htableName;
	}
	/**
	 * 获取index_m的的表名
	 * @param sysCode
	 * @param tableName
	 * @return
	 */
	public String getIndexMTableName(String sysCode,String tableName){
		String putTableName =SourceTableNameUtil.getIndexMTableName(sysCode, tableName);
		return putTableName;
	}
	
	
	/**
	 * 读取测试对应的JSON
	 * @param sys_code
	 * @param testDateFileName
	 * @return
	 */
	protected List<String> getOriginalMessage(String sys_code,String[] testDateFileName){
		List<String> messageList = new ArrayList<>();
		for(String testDataFileName:testDateFileName){
			if(testDataFileName.equals("")){
                continue;
            }
			String message = ReadJsonFileUtil.ReadJsonFile(
                    "jsondata" + File.separator + sys_code + File.separator + testDataFileName);
			JSONArray jsonArr = JSONArray.parseArray(message);
            Iterator<Object> it = jsonArr.iterator();
            while (it.hasNext()) {
                JSONObject obj = (JSONObject) it.next();
                String json = obj.toString();
                messageList.add(json);
            }
		}
		return messageList;	
	}
	/**
	 * 生成kafka对应的consumerRecord
	 * @param
	 * @param originalMessageList
	 * @return
	 */
	protected List<ConsumerRecord<String,String>> createKAFKARecordList(List<String> originalMessageList,Map<String, String> batchOffsetInfo){
		List<ConsumerRecord<String,String>> consumerRecordList = new ArrayList<ConsumerRecord<String,String>>();
		if(originalMessageList==null||originalMessageList.isEmpty()){
			return consumerRecordList;
		}
		String topic=batchOffsetInfo.get("k_topicId");
		String partition=batchOffsetInfo.get("k_partitionId");
		originalMessageList.forEach(originalMessage -> {
            ConsumerRecord<String,String> consumerRecord = new ConsumerRecord<String,String>(topic,Integer.valueOf(partition),1,"111",originalMessage);
            consumerRecordList.add(consumerRecord);
        });
		return consumerRecordList;
	}
	/**
	 * 创建origianlMessage对象
	 * @param sysCode
	 * @param originalMessageList
	 * @param batchOffsetInfo
	 * @return
	 */
	protected List<OriginalMessage> createOrigialMessage(String sysCode,List<String> originalMessageList,Map<String, String> batchOffsetInfo){
		List<OriginalMessage> messageList=new ArrayList<OriginalMessage>();
		if(originalMessageList==null||originalMessageList.isEmpty()){
			return new ArrayList<OriginalMessage>();
		}
		for(String json:originalMessageList){
			OriginalMessage oriMessage=new OriginalMessage(sysCode,json,batchOffsetInfo,"1");
			messageList.add(oriMessage);
		}
		return messageList;
	}
	/**
	 * 创建kafka的默认MAP信息
	 * @param topic
	 * @return
	 */
	protected Map<String, String> createKafkaBatchMap(String topic){
		Map<String, String> batchOffsetInfo = new HashMap<String, String>();
        batchOffsetInfo.put("k_partitionId","1");
        batchOffsetInfo.put("k_topicId", topic);
        batchOffsetInfo.put(KafkaEnvConstant.GROUPID,"CX_TEST_GROUPID");
        batchOffsetInfo.put("k_start_offset","111111");
        batchOffsetInfo.put("k_end_offset","111111");
        return batchOffsetInfo;
	}
}

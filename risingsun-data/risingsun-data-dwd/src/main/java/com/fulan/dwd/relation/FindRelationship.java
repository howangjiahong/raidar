package com.fulan.dwd.relation;

import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.cache.ConfigCache;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.where.Where;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.model.SourceRecord;

import org.apache.log4j.Logger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 找关系生成物理表对象
 * 该类不仅仅实现找关系,同时对找完关系生成的物理表数据进行初始化操作  和  where过滤
 * @author wz
 */
public class FindRelationship extends AbstractFindRelationship{
    private static Logger logger = Logger.getLogger(FindRelationship.class);

    protected ExtractRelationalData extractRelationalData;
   // protected Where where;

    // TODO: 2020/8/21 旧的找关系类RelationFindServiceImpl实现类舍弃 处理group by sum等特殊处理，等待重构  待后续仔细重构
    public FindRelationship() {
        extractRelationalData = new ExtractRelationalData();
       // where = new Where();
    }

    /**
     * 返回where过滤成功的数据
     * @param requestSourceRecord
     * @return
     */
    public List<PhysicalRecord> findRelations(SourceRecord requestSourceRecord){
    	List<PhysicalRecord> resultPhysicalRecords = new ArrayList<PhysicalRecord>();
    	Map<String,List<PhysicalRecord>> resultMap=getFindRelationsAllResult(requestSourceRecord);
    	if(resultMap==null){
    		return resultPhysicalRecords;
    	}
    	resultPhysicalRecords=resultMap.get("whereIsTrue");
    	if(resultPhysicalRecords==null){
    		return new ArrayList<PhysicalRecord>();
    	}
    	return resultPhysicalRecords;
    }
    /**
     * 对当前请求的source数据执行找关系操作
     * @param requestSourceRecord 当前请求的source数据
     * @return 找完关系后的物理对象
     * wz
     * 返回找关系的所有数据
     * whereIsTrue:where条件满足的数据
     * whereIsFalse:where条件不满足的数据
     */
    public Map<String,List<PhysicalRecord>> getFindRelationsAllResult(SourceRecord requestSourceRecord) {
    	Map<String,List<PhysicalRecord>> resultMap=new HashMap<String,List<PhysicalRecord>>();
        List<PhysicalRecord> resultPhysicalRecords = new ArrayList<PhysicalRecord>();
        try {
            /**
             * 1.过滤过期的source数据 返回空集合
             */
            if (requestSourceRecord==null||requestSourceRecord.isExpire() || requestSourceRecord.isStop()) {
            	PrintLogUtil.println("*-DWD-*"+requestSourceRecord.getTableInfo()+"-ODS-findRelations-end-");
                return resultMap;
            }
           
            /**
             * 2.提取当前请求的source对象需要入哪些物理表,并针对物理表配置执行找关系
             */
            List<TargetTableInfo> targetTableList = ConfigCache.getTargetRelations(requestSourceRecord.getSourceSystem(), requestSourceRecord.getTableName());
            super.findRelationship_Loop_TargetTableInfo(requestSourceRecord, targetTableList, resultPhysicalRecords);
            /**
             * 3.针对找完关系后的物理表数据 执行 初始化操作
             */
            resultPhysicalRecords.stream().forEach(physicalRecord -> {
            	//PrintLogUtil.println("*-DWD-*"+requestSourceRecord.getTableInfo()+"-ODS-create physical-"+physicalRecord.getTableName());
            	/**
            	 * 给组合字段赋值
            	 */
                physicalRecord.initColumns(physicalRecord);//.initPhysicalRecord(physicalRecord);
                physicalRecord.initRowkey(physicalRecord);
                PrintLogUtil_V2.println_monitor("DWD", "find Rlsh Result", " :sourceInfo="+requestSourceRecord.getTableInfo_brief()+" :physicalInfo="+physicalRecord.getTableInfo_brief());
            });
            
            /**
             * 暂存where执行前的过滤条件
             */
            List<PhysicalRecord> allResult=new ArrayList<PhysicalRecord>();
            allResult.addAll(resultPhysicalRecords);
            /**
             * 4.执行where过滤
             */
            resultPhysicalRecords = Where.excute(resultPhysicalRecords);
            /**
             * 提取那些数据where条件执行失败
             */
            List<PhysicalRecord> whereFalseResult=new ArrayList<PhysicalRecord>();
            for(PhysicalRecord temp:allResult){
            	boolean whereIsTrue=resultPhysicalRecords.contains(temp);
            	if(whereIsTrue==false){
            		whereFalseResult.add(temp);
            		
            	}
            }
            
            resultMap.put("whereIsTrue", resultPhysicalRecords);
            resultMap.put("whereIsFalse", whereFalseResult);
            return resultMap;

        } catch (Exception e) {
            String[] strings = new String[]{requestSourceRecord.getSourceSystem(),
                    requestSourceRecord.getTableName(),
                    requestSourceRecord.getRowkey(),
                    BusinessException.getErrorMessage(e)};
            SourceErrorUtil.setSourceErrorCode_Stop(requestSourceRecord,"","PHYSICAL-ERROR-0000",strings,e,"");
            return new HashMap<String,List<PhysicalRecord>>();
        }
    }
    /**
     * 针对 当前请求的source数据集合 执行找关系处理
     * @param requestSourceRecordList 当前请求的source数据集合
     * @return 找关系后的物理表数据集合
     * wz
     */
    public List<PhysicalRecord> findRelations(List<SourceRecord> requestSourceRecordList) {
        List<PhysicalRecord> result = new ArrayList<>();
        if (requestSourceRecordList==null||requestSourceRecordList.isEmpty()) {
            return result;
        }
        requestSourceRecordList.forEach(requestSourceRecord -> {
            List<PhysicalRecord> physicalRecords = this.findRelations(requestSourceRecord);
            result.addAll(physicalRecords);
        });
        return result;
    }
}

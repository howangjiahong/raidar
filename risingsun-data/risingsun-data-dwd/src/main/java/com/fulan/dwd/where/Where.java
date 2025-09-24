package com.fulan.dwd.where;

import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.exception.PhysicalErrorUtil;
import com.fulan.dwd.json.filter.service.impl.DefaultPhysicalConditionFilter;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
/**
 * 当WHERE条件中包含left的表时
 * 1、当没有关联上left数据 可以入库
 * 2、当关联到left数据，必须满足where条件才能入库否则不能入库
 * @author Administrator
 * 
 */
public class Where  {
    public static List<PhysicalRecord> excute(List<PhysicalRecord> physicalRecordList) {
        if(physicalRecordList==null||physicalRecordList.isEmpty()){
            return  new ArrayList<PhysicalRecord>();
        }        
        List<PhysicalRecord> collect=new ArrayList<PhysicalRecord>();
        for(PhysicalRecord physicalRecord:physicalRecordList){
//        	if(physicalRecord.getTableName().equals("CLAIM_DWD_OVERTIME_CASESINFO")){
//        		System.out.println("xxx");
//        	}
        	boolean whereResult=excute(physicalRecord);
        	PrintLogUtil_V2.println_monitor("DWD", "Where 1", " :result="+whereResult+" :requestInfo="+physicalRecord.getRequestSourceRecord().getTableInfo_brief()+" :physicalInfo="+physicalRecord.getTableInfo_brief());
        	if(whereResult==true){
        		/**
        		 * 如果满足where条件直接返回
        		 */
        		collect.add(physicalRecord);
        		continue;
        	}
        }
        
        return collect;
    }

    public static boolean excute(PhysicalRecord physicalRecord) {
        try{
            if (physicalRecord.isExpire()||physicalRecord.isStop()||physicalRecord==null) {
                return false;
            }
            DefaultPhysicalConditionFilter filter = new DefaultPhysicalConditionFilter(physicalRecord.getPhysicTableConfig().getWhere());
            return filter.executeFilter(physicalRecord);
        }catch (Exception e){
            SourceRecord requestSourceRecord = physicalRecord.getRequestSourceRecord();
            String[] errorInformationArray = new String[]{
                    physicalRecord.getSystemCode(),
                    physicalRecord.getTableName(),
                    physicalRecord.getRowkey(),
                    requestSourceRecord.getSourceSystem(),
                    requestSourceRecord.getTableName(),
                    requestSourceRecord.getRowkey(),
                    BusinessException.getErrorMessage(e)
            };
            PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord,"","PHYSICAL-ERROR-0009",errorInformationArray,e,"");
            return false;
        }
    }
    /**
     * 执行dws层的过滤
     * @param physicalRecord
     * @param dwsTableInfo
     * @return
     */
    public static boolean excute(PhysicalRecord physicalRecord,TargetTableInfo dwsTableInfo) {
        try{
            if (physicalRecord.isExpire()||physicalRecord.isStop()||physicalRecord==null) {
                return false;
            }
            DefaultPhysicalConditionFilter filter = new DefaultPhysicalConditionFilter(dwsTableInfo.getWhere());
            return filter.executeFilter(physicalRecord);
        }catch (Exception e){
            SourceRecord requestSourceRecord = physicalRecord.getRequestSourceRecord();
            String[] errorInformationArray = new String[]{
                    physicalRecord.getSystemCode(),
                    physicalRecord.getTableName(),
                    physicalRecord.getRowkey(),
                    requestSourceRecord.getSourceSystem(),
                    requestSourceRecord.getTableName(),
                    requestSourceRecord.getRowkey(),
                    BusinessException.getErrorMessage(e)
            };
            PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord,"","PHYSICAL-ERROR-0009",errorInformationArray,e,"");
            return false;
        }
    }
    
}

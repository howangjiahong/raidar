package com.fulan.dwd.observer.service;

import com.fulan.dwd.common.service.impl.GetMultiLevelComCodeHandler;
import com.fulan.dwd.exception.PhysicalErrorUtil;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.observer.chain.AbstractChainHandler;
import com.fulan.hbase.util.PrintLogUtil_V2;

import java.util.List;
import java.util.Map;

/**
 * @CLASSNAME GetComcodeServiceImpl
 * @DESCRIPTION 物理表多级机构代码获取
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/24 16:13
 * @VSERSION 1.0
 **/
public class GetComcodeServiceImpl extends AbstractChainHandler {
    private GetMultiLevelComCodeHandler getMultiLevelComCodeService;

    public GetComcodeServiceImpl(){
        getMultiLevelComCodeService = new GetMultiLevelComCodeHandler();
    }

    @Override
    protected void handler(Map<String, Object> context, Map<String, Object> result) {
        List<PhysicalRecord> physicalRecordResultList = (List<PhysicalRecord>) context.get("physicalRecordResultList");
        if (physicalRecordResultList == null) {
            return;
        }
        physicalRecordResultList.forEach(physicalRecord -> {
        	try
        	{
        		PrintLogUtil_V2.println_monitor("DWD", "GetComcodeServiceImpl", physicalRecord.getTableInfo_brief());
        		if(physicalRecord == null || physicalRecord.isStop() || physicalRecord.isExpire()){
                    return;
                }
                PersistPhysicalRecord persistPhysicalRecord = physicalRecord.getPersistPhysicalRecord();
                Map<String,String> comcodeMap = getMultiLevelComCodeService.getComcode(
                        physicalRecord.getTableName(),
                        persistPhysicalRecord.getColumnMap());
                if(comcodeMap==null){
                	/**
                	 * 机构代码获取失败，记录异常
                	 */
                	PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "GetComcodeServiceImpl", "PHYSICAL-ERROR-1015", null, null, "");
                }
                else{
                	persistPhysicalRecord.getColumnMap().putAll(comcodeMap);
                	Map<String, PersistPhysicalRecord> persistPhysicalMap = physicalRecord.getPersistPhysicalRecordMap();
                	if(persistPhysicalMap!=null){
                		for(String key:persistPhysicalMap.keySet()){
                    		PersistPhysicalRecord childRecord=persistPhysicalMap.get(key);
                    		if(childRecord!=null){
                    			childRecord.getColumnMap().putAll(comcodeMap);
                    		}
                    	}
                	}
                }
        	}
        	catch(Exception ex){
            	PhysicalErrorUtil.setPhysicalErrorCode_Stop(physicalRecord, "GetComcodeServiceImpl", "PHYSICAL-ERROR-1016", null, ex, "");
        	}
        });
    }
}

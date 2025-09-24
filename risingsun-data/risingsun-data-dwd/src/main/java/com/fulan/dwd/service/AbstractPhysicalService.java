package com.fulan.dwd.service;

import com.fulan.core.base.constants.Constants;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.constants.SourceContants;
import com.fulan.ods.enumeration.MessageOperType;
import com.fulan.ods.enumeration.TableTypeEnum;
import com.fulan.ods.model.PersistSourceRecord;

import java.util.Map;

public abstract class AbstractPhysicalService {
    IBaseDao baseHBaseDao;
    public AbstractPhysicalService(){
        baseHBaseDao = new BaseHBaseDaoImpl();

    }

    /**
     * 判断物理表数据对应的在库source数据是否已经发生变更
     * @param physicalRecord 物理表数据
     * @return true -->已变更
     * wz
     */
    protected boolean judgementIsExitsAndSavePhyical(PhysicalRecord physicalRecord) {
        Map<String, PersistSourceRecord> datas = physicalRecord.getDatas();
        boolean toDB = true;
        for (Map.Entry<String, PersistSourceRecord> entry : datas.entrySet()) {
            String sourceAlia = entry.getKey();
            PersistSourceRecord persistSourceRecord = entry.getValue();
            String sourceRowkey = persistSourceRecord.getRowkey();
            if (physicalRecord.isInner(physicalRecord,sourceAlia)&&physicalRecord.isPersistSourDeleted(persistSourceRecord)) {
                if(TableTypeEnum.SOURCE_INDEX==persistSourceRecord.getTableType()){
                    String sourceTableName = Constants.INDEX_PARTION + persistSourceRecord.getSourceSystem() + "_" + persistSourceRecord.getTableName();
                    Map sourceNewMap =  baseHBaseDao.getRowMap(sourceTableName,sourceRowkey);

                    if(sourceNewMap == null){
                        toDB = false;
                        return toDB;
                    }
                    String jyOperType = (String) sourceNewMap.get(SourceContants.OPERATE_TYPE);
                    if(MessageOperType.DELETE.equals(jyOperType)){
                        toDB = false;
                        return toDB;
                    }
                    String effective = (String) sourceNewMap.get(SourceContants.EFFECTIVE);
                    if("0".equals(effective)){
                        toDB = false;
                        return toDB;
                    }
                    /**
                     * 2020-04-18  新增判断scn比较，如果与在库scn一样则继续保存，
                     */
                    String scn_indb = (String)sourceNewMap.get(SourceContants.CNAME_SCN);
                    if(persistSourceRecord.getScn().compareTo(scn_indb)<0){
                        toDB = false;
                        return toDB;
                    }
                }else if(TableTypeEnum.SOURCE==persistSourceRecord.getTableType()){
                    String sourceTableName = Constants.SOURCE_PARTION + persistSourceRecord.getSourceSystem() + "_" + persistSourceRecord.getTableName();
                    Map sourceNewMap =  baseHBaseDao.getRowMap(sourceTableName,sourceRowkey);
                    if(sourceNewMap== null){
                        toDB = false;
                        return toDB;
                    }
                    String jyOperType = (String) sourceNewMap.get("jy_oper_type");
                    if("D".equals(jyOperType)){
                        toDB = false;
                        return toDB;
                    }
                    /**
                     * 2020-04-18  新增判断scn比较，如果与在库scn一样则继续保存，
                     */
                    String scn_indb = (String)sourceNewMap.get("scn");
                    if(persistSourceRecord.getScn().compareTo(scn_indb)<0){
                        toDB = false;
                        return toDB;
                    }
                }
            }
        }
        return true;
    }
}

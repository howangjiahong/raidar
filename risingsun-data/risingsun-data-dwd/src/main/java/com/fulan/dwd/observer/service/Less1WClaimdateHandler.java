package com.fulan.dwd.observer.service;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.dao.IPhysicalDao;
import com.fulan.dwd.dao.impl.PhysicalHbaseDaoImpl;
import com.fulan.dwd.exception.PhysicalErrorUtil;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.service.IPhysicalService;
import com.fulan.dwd.service.impl.PhysicalServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.ods.addition.chain.AbstractChainHandler;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hbase.CompareOperator;
import scala.Tuple2;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class Less1WClaimdateHandler extends AbstractChainHandler {

    private static final long serialVersionUID = 2160279789603247187L;
    private static final String source_table_name = "PRPLCLAIM";
    private static final String physical_table_name = "CLAIM_DWD_UNDECIDED_LESS1W";
    protected IPhysicalDao physicalDao = new PhysicalHbaseDaoImpl();
    protected IPhysicalService physicalService = new PhysicalServiceImpl();
    protected IBaseDao baseDao = new BaseHBaseDaoImpl();

    protected void handler(Map<String, Object> context, Map<String, Object> result) {
//        PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "Less1WClaimdateHandler", "RUNNING-----------------------------------------------------");


        List<SavePhysicalRecordVO> physicalRecordList = (List<SavePhysicalRecordVO>) context.get("physicalRecordList");
        if (physicalRecordList == null || physicalRecordList.isEmpty()) {
            return;
        }
        for (SavePhysicalRecordVO savePhysicalRecord : physicalRecordList) {
            if (savePhysicalRecord == null) {
                continue;
            }
            PhysicalRecord physicalRecord = savePhysicalRecord.getReqeustRecord();
            if (physicalRecord == null) {
                continue;
            }
//            PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "Less1WClaimdateHandler", "RUNNING-DWD TABLENAME" + physicalRecord.getTableName());

            if (!physicalRecord.getTableName().equals(physical_table_name)) {
                continue;
            }
            dealClaimdate(physicalRecord);
        }


    }

    private void dealClaimdate(PhysicalRecord physicalRecord) {
//        PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "Less1WClaimdateHandler", "dealClaimdate RUNNING-----------------------------------------------------");

        PersistPhysicalRecord indbLess1W = physicalRecord.getPersistPhyRecordInHbase();
        if (indbLess1W == null) {
            return;
        }
        String claimDateIndb = indbLess1W.getColumnValue("claimdate");
//        PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "Less1WClaimdateHandler", "dealClaimdate RUNNING-claimDateIndb:" + claimDateIndb);
        if (StringUtils.isNotEmpty(claimDateIndb)) {
            return;
        }

        Map<String, String> valueMap = indbLess1W.getColumnMap();

        String bi_claimnoIndb = valueMap.get("bi_claimno");
        String ci_claimnoIndb = valueMap.get("ci_claimno");

//        PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "Less1WClaimdateHandler", "dealClaimdate RUNNING-bi_claimnoIndb:" + bi_claimnoIndb + ",ci_claimnoIndb:" + ci_claimnoIndb);


        String biClaimnoRowkey = "";
        String ciClaimnoRowkey = "";
        String claimdate = "";

        try{
            if (StringUtils.isEmpty(bi_claimnoIndb) && StringUtils.isEmpty(ci_claimnoIndb)) {
                return;
            } else if (StringUtils.isNotEmpty(bi_claimnoIndb) && StringUtils.isNotEmpty(ci_claimnoIndb)) {
                String bi_md5Pri = Md5Utils.getMd5Pri(new String[]{bi_claimnoIndb});
                biClaimnoRowkey = bi_md5Pri + Constants.ROWKEY_DEMILITER + bi_claimnoIndb;

                String ci_md5Pri = Md5Utils.getMd5Pri(new String[]{ci_claimnoIndb});
                ciClaimnoRowkey = ci_md5Pri + Constants.ROWKEY_DEMILITER + ci_claimnoIndb;

                claimdate = calculateClaimdate(biClaimnoRowkey, ciClaimnoRowkey);

            } else if (StringUtils.isNotEmpty(bi_claimnoIndb)) {
                String bi_md5Pri = Md5Utils.getMd5Pri(new String[]{bi_claimnoIndb});
                biClaimnoRowkey = bi_md5Pri + Constants.ROWKEY_DEMILITER + bi_claimnoIndb;
                claimdate = calculateClaimdate(biClaimnoRowkey, null);

            } else if (StringUtils.isNotEmpty(ci_claimnoIndb)) {
                String ci_md5Pri = Md5Utils.getMd5Pri(new String[]{ci_claimnoIndb});
                ciClaimnoRowkey = ci_md5Pri + Constants.ROWKEY_DEMILITER + ci_claimnoIndb;
                claimdate = calculateClaimdate(ciClaimnoRowkey, null);

            }
        }catch (Exception ex){
//            PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "Less1WClaimdateHandler", "EXception:" + ex);

        }

//        PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "Less1WClaimdateHandler", "dealClaimdate Finall:" + claimdate);


        String elt_upd_tm = DateUtil.getCurrentDateTime("");
        Map<String, String> map = new HashMap<String, String>();
        map.put("claimdate", claimdate);
        map.put(Constants.ETL_UPD_TM, elt_upd_tm);

        boolean flag = baseDao.checkAndUpdate(indbLess1W.getHBaseTableName(), indbLess1W.getRowkey(), map, Constants.ETL_UPD_TM, valueMap.get(Constants.ETL_UPD_TM), CompareOperator.GREATER_OR_EQUAL);
//        PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "Less1WClaimdateHandler", "dealClaimdate RUNNING-calculateClaimdate:" + claimdate + ",SAVE RESULT =" + flag);
//        if(flag==false){
//            String[] arr={
//                    physicalRecord.getTableInfo(),
//                    physicalRecord.getRowkey(),
//                    physicalRecord.getRequestSourceRecord().getTableName(),
//                    physicalRecord.getRequestSourceRecord().getRowkey()
//            };
//            PhysicalErrorUtil.setPhysicalErrorCode_continue(physicalRecord, "Less1WClaimdateHandler", "PHYSICAL-ERROR-1025", arr, null, "");
//            return;
//        }


    }


    private String calculateClaimdate(String claimnoRowkeyA, String claimnoRowkeyB) {
//        PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "Less1WClaimdateHandler", "dealClaimdate RUNNING-calculate A and B:" + claimnoRowkeyA + "-----" + claimnoRowkeyB);

//
//        if (claimnoRowkeyB != null||StringUtils.isEmpty(claimnoRowkeyB)) {
//
//            PersistSourceRecord prplclaimA = (PersistSourceRecord) HbaseOperation.getRowMap(this.source_table_name, claimnoRowkeyA);
//            String dateA = prplclaimA.getColVal("claimdate");
//
//            PersistSourceRecord prplclaimB = (PersistSourceRecord) HbaseOperation.getRowMap(this.source_table_name, claimnoRowkeyB);
//            String dateB = prplclaimB.getColVal("claimdate");
//
//            String date = dateA.compareTo(dateB) >= 0 ? dateA : dateB;
//            PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "Less1WClaimdateHandler", "ODS Claimdate" + date);
//
//            return date;
//
//        } else {
            PersistSourceRecord prplclaimA = (PersistSourceRecord) HbaseOperation.getRowMap(this.source_table_name, claimnoRowkeyA);
            String dateA = prplclaimA.getColVal("claimdate");

        PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "Less1WClaimdateHandler", "CLAIMDATE HBASE VALUE:" + dateA);
        PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "Less1WClaimdateHandler", "ODS Claimdate" + dateA);

            return dateA;
//        }

    }


}

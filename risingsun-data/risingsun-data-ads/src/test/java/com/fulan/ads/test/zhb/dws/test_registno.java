package com.fulan.ads.test.zhb.dws;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.dwd.common.service.impl.GetMultiLevelComCodeHandler;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.PhysicalProcessService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;

import java.util.*;

public class test_registno {
    static {
        System.setProperty("env","local");

    }
    protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
    protected IBaseDao baseDao=new BaseHBaseDaoImpl();
    protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
    protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();
    protected ISourceRecordStepService sourceRecordStepService= new SourceRecordServiceImpl();
    protected PhysicalProcessService physicalProcessService= new PhysicalProcessServiceImpl();

    public static void main(String[] args) {
        HashMap<Integer,Integer> ins = new HashMap<>();
        for(int i = 1 ; i <= 300 ;i++){
            ins.put(i,i);
        }
        System.out.println(del(ins,1).get(1));
    }
    public  static HashMap<Integer,Integer> del (HashMap<Integer,Integer> ins,int x){
        int index = 1;
        HashMap<Integer, Integer> ih = new HashMap<>();
        for (int i : ins.keySet()) {
            if (i % 2 != 1){
                ih.put(index,ins.get(i));
                System.out.println("第"+x+"轮" + index +":" + ins.get(i));
                index ++;
            }
        }
        x ++;
        if (ih.size() == 1){
            return ih;
        }else return del(ih,x);
    }
}


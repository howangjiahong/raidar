package com.fulan.hbase_test.service;

import com.fulan.hbase.dao.RealHbaseOperation;
import org.junit.Test;
import java.util.Map;
/**
 * @CLASSNAME hbaseConnectionDemo
 * @DESCRIPTION TODO
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/8/18 14:36
 * @VSERSION 1.0
 **/
public class hbaseConnectionDemo {
    @Test
    public  void test_hbase() {
        System.setProperty("env","local");
        Map<String,String> resultMap =  RealHbaseOperation.getRowMap("LP_ODS_INDEX:SYS0001_COD_DIC_EXCHANGE_INDEX_1","0d2229|JPY|948997|JPY|2019-02-18 11:36:57.000|2019-02-20 11:36:57.000|CNY");
        if(!resultMap.isEmpty()){
            resultMap.entrySet().forEach(entry -> {
                System.out.println(">>>>key:"+entry.getKey()+";value="+entry.getValue());
            });
        }else{
            System.out.println("》》》》》》》》》》》》》都是空数据！！！！！！！！！！！");
        }
    }
}

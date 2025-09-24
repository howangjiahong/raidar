package com.fulan.ods.wz;

import com.fulan.hbase.dao.HbaseOperation;


public class Wz_java_test {
    public static void main(String[] args) {
        System.setProperty("env","local");

        boolean exists = HbaseOperation.isExists("LP_ODS_INDEX:SYS0001_COD_DIC_EXCHANGE_INDEX_M", "00523f|AUD|2005-01-01 00:00:00.0|2006-01-01 00:00:00.0|USD",1);

        System.out.println(exists);
    }
}

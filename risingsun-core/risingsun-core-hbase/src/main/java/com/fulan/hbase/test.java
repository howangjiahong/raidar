package com.fulan.hbase;

import com.fulan.hbase.util.ConnectionUtil;
import org.junit.Test;

/**
 * @CLASSNAME test
 * @DESCRIPTION TODO
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/8/18 15:38
 * @VSERSION 1.0
 **/
public class test {
    public static void main(String[] args) {
        String CLASSPATH = ConnectionUtil.class.getClass().getResource("/").getPath();
        System.out.println(CLASSPATH);
    }

    @Test
    public  void test_() {
        String CLASSPATH = ConnectionUtil.class.getClass().getResource("/").getPath();
        ConnectionUtil.class.getClassLoader().getResource("");
        System.out.println(CLASSPATH);
    }
}

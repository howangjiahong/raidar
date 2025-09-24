package com.fulan.core.test.base;

import com.fulan.core.base.util.PrintLogUtil;

import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Date;

/**
 * @author lxd
 * #Description test
 * #Date: 2024/12/2 14:16
 */
public class test {
    public static void main(String[] args) {
        StringBuffer stringBuffer = new StringBuffer();

        stringBuffer.append("liuxidong");
        System.out.println(stringBuffer.toString());
        PrintLogUtil.println(stringBuffer.toString());
        PrintLogUtil.println_1(stringBuffer.toString());
        PrintLogUtil.printLog(stringBuffer.toString());
        PrintLogUtil.println_monitor("liu","xi",stringBuffer.toString());
    }
}

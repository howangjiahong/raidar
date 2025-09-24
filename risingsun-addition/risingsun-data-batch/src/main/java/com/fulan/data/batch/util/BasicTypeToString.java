package com.fulan.data.batch.util;

import com.fulan.core.base.util.PrintLogUtil;

/**
 * @Author: JiangDexiang
 * @Date: 2020/9/25 11:19
 * @Description: int ,long 等基本数据类型转String
 * @Version: 1.0
 */
public class BasicTypeToString {

    public static String toString(Object object){
        return String.valueOf(object);
    }

    public static void main(String[] args) {
        PrintLogUtil.printLog(BasicTypeToString.toString(11));
    }
}

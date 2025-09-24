package com.fulan.core.base.util;

import com.fulan.core.base.constants.Constants;
import org.apache.commons.lang3.StringUtils;

/**
 * 判断scn或者maxscn是否为批量scn
 * wz
 */
public class JudmentPiLiangScnUtil {
    /**
     *wz
     * @param scnOrMaxScn
     * @return
     */
//    public static boolean judementScnOrMaxScnIsCL(String scnOrMaxScn) {
//        if (StringUtils.isBlank(scnOrMaxScn)) {
//            return false;
//        }
//        if (scnOrMaxScn.contains("_")) {
//            return judmentScnMaxIsCL(scnOrMaxScn);
//        } else {
//            return judmentScnIsCL(scnOrMaxScn);
//        }
//    }

    /**
     *wz
     * @param scn
     * @return
     */
    public static boolean isPiLiangScn(String scn) {
        //判断scn是否包含"_",包含"_"为max的组合scn(优先级字段_原始scn)
        if (scn != null && scn.contains("_")) {
            int length = scn.split("\\_").length;
            String s = scn.split("\\_")[length - 1];
            s = s.substring(0, s.length() - 10);
            //max的原始scn去掉后10位后包含15个0，即该max数据为批量maxscn，否则不是批量
            if (s.contains("000000000000000") || s.startsWith("9") || s.startsWith("!")) {
                return true;
            } else {
                return false;
            }
            //scn不包含"_",该scn不是maxscn为一般scn
        } else {
            if (scn!=null&&scn.startsWith("!")) {
                return true;
            }
            //scn去掉后10位后包含15个0，即该scn为批量scn
            if (scn != null && (scn.substring(0, scn.length() - 10).contains("000000000000000") || scn.substring(0, scn.length() - 10).startsWith("9"))) {
                if (scn != null && (scn.substring(0, scn.length() - 10).contains("000000000000000") || scn.startsWith("9"))) {
                    return true;
                } else {
                    return false;
                }
            }
        }
        return false;
    }

    public static boolean judmentScnMaxIsCL(String scnMax){
        if (StringUtils.isBlank(scnMax)) {
            return false;
        }
        if (scnMax.contains("_")) {
            int length = scnMax.split("\\_").length;
            String scn = scnMax.split("\\_")[length - 1];
            return judmentScnIsCL(scn);
        }
        return false;
    }

    public  static boolean judmentScnIsCL(String scn){
        if (StringUtils.isBlank(scn)) {
            return false;
        }
        if (scn.length()==25) {
            return judment25ScnIsCL(scn);
        }
        if (scn.length()==28){
            return judment25ScnIsCL(scn.substring(3,28));
        }
        if (scn.length()==29&&scn.contains("!")){
            return true;
        }
        if (scn.length()==35){
            return judment25ScnIsCL(scn.substring(0,25));
        }
        if (scn.length()==38){
            return judment25ScnIsCL(scn.substring(3,28));
        }
        if (scn.length()==39&&scn.contains("!")){
            return true;
        }
        if (scn.contains("|")) {
            String scn25 = scn.split("\\|")[0];
            return judment25ScnIsCL(scn25);
        }
        if (scn.contains(Constants.CL_15_0)) {
            return true;
        }
        return false;
    }

    /**
     * 判断25位的scn是不是存量数据
     * @param scn25
     * @return
     */
    public static boolean  judment25ScnIsCL(String scn25){
        if (StringUtils.isBlank(scn25)) {
            return false;
        }
//        if (scn25.startsWith("9")) {
//            return true;
//        }
        if (scn25.substring(0,15).equals(Constants.CL_15_0)) {
            return true;
        }else{
            return false;
        }
    }
}

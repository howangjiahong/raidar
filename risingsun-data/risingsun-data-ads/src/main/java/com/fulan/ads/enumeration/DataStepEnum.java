package com.fulan.ads.enumeration;

/**
 * @ENUM FallBackTypeEnum
 * @DESCRIPTION 回退模块操作
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/8/28 16:33
 * @VSERSION 1.0
 **/
public enum DataStepEnum {
    ODS("ods"),
    DWD("dwd"),
    DWS("dws"),
    ALL("ods,dwd,dws");
    private String value;
    DataStepEnum(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }
}

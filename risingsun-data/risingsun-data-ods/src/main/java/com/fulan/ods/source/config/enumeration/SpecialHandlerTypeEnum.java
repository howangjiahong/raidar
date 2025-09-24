package com.fulan.ods.source.config.enumeration;

public enum SpecialHandlerTypeEnum {
    HANDLER_CERTNO15TO18("certno15to18"),
    HANDLER_NAMECONVERT("name"),
    HANDLER_CERTTYPE2DEFAULT("certtype2default"),
    REGULAR_DATEFORMAT("regularDateformat"),
    IRREGULAR_DATEFORMAT ("irregularDateformat"),
    SPECIALDATEFORMAT("specialDateformat"),
    HANDLER_ENUM("enum"),
    GDTIMETODAY("gdTimetoday"),
    GDRemindtimesAddUpToOne("gdRemindtimesAddUpToOne"),
    DistrictCodeIsNull("districtCodeIsNull");

    private final String  specialHandlerNameStr;

    SpecialHandlerTypeEnum(String specialHandlerNameStr) {
        this.specialHandlerNameStr = specialHandlerNameStr;
    }
    public String getSpecialHandlerNameStr() {
        return this.specialHandlerNameStr;
    }




}

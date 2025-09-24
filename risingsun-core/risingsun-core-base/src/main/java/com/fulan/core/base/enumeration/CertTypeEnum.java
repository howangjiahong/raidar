package com.fulan.core.base.enumeration;

import org.apache.commons.lang3.StringUtils;


/**
 * 证件类型枚举类
 *
 * @version 1.0
 */
public enum CertTypeEnum {
    RESIDENT_IDENTITY_CARD("111", "居民身份证"),
    HMT_IDENTITY_CARD("645", "港澳台居民居住证"),
    PASSPORT("619", "护照"),
    OTHER("990", "其他"),
    CERTIFICATE_OF_OFFICERS("617","军官证"),
    SOLDBUCH("618", "士兵证"),
    RETIREMENT_CERTIFICATE_OF_OFFICERS("601", "军官退休证"),
    HOUSEHOLD_REGISTER("113", "户口簿"),
    EXCEPTION_IDENTITY_CARD("622", "异常身份证"),
    HONGKONG_MACAU_LAISSEZ_PASSER("513","往来港澳通行证"),
    PASS_MAINLAND_RESIDENTS_TO_TAIWAN("517","大陆居民往来台湾通行证"),
    MAINLAND_TRAVEL_PERMIT_FOR_HONGKONG("516","港澳同胞回乡证（通行卡）"),
    FOREIGN_PASSPORT("623", "外国护照"),
    TRAVEL_CARD("624","旅行证"),
    RESIDENCE_CERTIFICATE("625","居留证件"),
    MOTOR_VEHICLE_DRIVING_LICENSE("335","机动车驾驶证"),
    ALIEN_PERMANENT_RESIDENCE_PERMIT("553","外国人永久居留证"),
    STUDENT_CARD("133","学生证"),
    MAINLAND_TRAVEL_PERMIT_FOR_TAIWAN_RESIDENTS("511","台湾居民来往大陆通行证"),
    CHILDREN_CARD("606","少儿证"),
    PERSONAL_OTHER("607","个人其他"),
    HONGKONG_IDENTITY_CARD("608","香港居民身份证"),
    MACAU_IDENTITY_CARD("609","澳门居民身份证"),
    ORGANIZATION_CODE("602","组织机构代码"),
    CORPORATE_CHARTER("610","法人证书"),
    SERVICEMAN_CARD("114","军人证"),
    IDENTITY_CARD_FOR_HONGKONG_AND_MACAO_RESIDENTS("630","港澳居民身份证"),
    TAIWAN_RESIDENT_IDENTITY_CARD("631","台湾居民身份证"),
    SOCIAL_SECURITY_CERTIFICATE("616","社保证"),
    OTHER_GROUP("612","团体其他"),
    TAX_REGISTRATION_CERTIFICATE("603","税务登记证"),
    ENTERPRISE_ORGANIZATION("611","企业代码"),
    BUSINESS_LICENCE("604","营业执照"),
    INLINE_CODING("620","内部编码"),
    POLICE_CERTIFICATE("123","警官证"),
    HONGKONG_MACAO_AND_TAIWAN_PASS("621","港澳台通行证"),
    INTERNAL_DOCUMENTS("615","内部证件"),
    VIRTUAL_IDENTITY_CARD("605","虚拟身份证"),
    BIRTH_CERTIFICATE("117","出生医学证明"),
    PASSPORT_TO_HONGKONG_MACAO_AND_TAIWAN("626","港澳台护照"),
    TEMPORARY_RESIDENT_IDENTITY_CARD("112","临时居民身份证"),
    RESIDENCE_PERMIT_FOR_FOREIGNERS("554","外国人居留证"),
    CORPORATE_CUSTOMER("613","团体客户"),
    CIVILIAN_CADRE_CERTIFICATE("614","文职干部证"),
    BUSINESS_REGISTRATION_CERTIFICATE("628","工商登记证"),
    AGENT_LICENSE("629","代理许可证");
    private String code;
    private String value;

    private CertTypeEnum(String code, String value) {
        this.code = code;
        this.value = value;
    }

    public String getCode() {
        return code;
    }

    public void setCode(String code) {
        this.code = code;
    }

    public String getValue() {
        if (StringUtils.isNotBlank(value)) {
            return "";
        }
        return value;
    }

    public void setValue(String value) {
        this.value = value;
    }

    public static CertTypeEnum getCertTypeEnum(String code) {
        for (CertTypeEnum certTypeEnum : CertTypeEnum.values()) {
            if (certTypeEnum.getCode().equals(code)) {
                return certTypeEnum;
            }
        }
        return null;
    }
}

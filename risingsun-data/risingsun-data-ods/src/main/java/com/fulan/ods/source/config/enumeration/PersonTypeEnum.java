package com.fulan.ods.source.config.enumeration;

import java.util.HashMap;
import java.util.Map;

/**
 * 客户枚举类
 * 
 * @author dave
 *
 */
public enum PersonTypeEnum {
	CUST("0101"),//客户
	POLICY_TBR("0201"),//保单-投保人
	POLICY_BBR("0202"),//保单-被保人
	POLICY_SYR("0203"),//保单-受益人
	POLICY_FKR("0204"),//保单-付款人
	POLICY_GCRDW("0206"),//保单-购车人单位
	POLICY_JXS("0207"),//保单-经销商
	POLICY_LDBBXR("0208"),//保单-连带被保险人
	POLICY_JSZRF("0210"),//保单-技术转让方
	POLICY_TBRGLDW("0211"),//保单-投保人关联单位
	POLICY_ZQR("0212"),//保单-质权人
	POLICY_CYR("0213"),//保单-承运人
	POLICY_GCR("0214"),//保单-购车人
	POLICY_WFQF("0200"),//无法区分
	OTHER_BBR("0301")//其他
	;
	
	private String value;
	private static Map<String, PersonTypeEnum> allPersonType = new HashMap<String, PersonTypeEnum>();
	static {
		for(PersonTypeEnum value: PersonTypeEnum.values()){
			allPersonType.put(value.getValue(), value);
		}
	}
	
	private PersonTypeEnum(String value){
		this.value = value;
	}

	public String getValue() {
		return value;
	}
	
	public static PersonTypeEnum getPersonTypeByValue(String v){
		return allPersonType.get(v);
	}
	
	/**
	 * 处理类型，决定走哪个分支
	 * @return
	 */
//	public PersonProcessTypeEnum getProcessType(){
//		if(this.value.startsWith("01")){
//			return PersonProcessTypeEnum.CUST;
//		}else if(this.value.startsWith("02")){
//			return PersonProcessTypeEnum.POLICY;
//		}else if(this.value.startsWith("03")){
//			return PersonProcessTypeEnum.OTHER;
//		}
//		return null;
//	}
	
	/**
	 * 是否投保人
	 * @return
	 */
	public boolean isTBR(){
		if(this == POLICY_TBR){
			return true;
		}else{
			return false;
		}
	}
}

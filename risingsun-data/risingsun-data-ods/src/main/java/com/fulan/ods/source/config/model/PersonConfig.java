package com.fulan.ods.source.config.model;


import com.fulan.core.base.model.BaseModel;
import com.fulan.ods.source.config.enumeration.PersonTypeEnum;

/**
 * 三要素配置
 * @author dave
 *
 */
public final class PersonConfig extends BaseModel {

	private static final long serialVersionUID = -2685604557534515014L;
	private String nameCol;
	private String certTypeCol;
	private String certNoCol;
	private PersonTypeEnum personType;
	private PersonSrcCustIdConfig srcCustId = new PersonSrcCustIdConfig();


	public String getNameCol() {
		return nameCol;
	}
	public void setNameCol(String nameCol) {
		this.nameCol = nameCol;
	}
	public String getCertTypeCol() {
		return certTypeCol;
	}
	public void setCertTypeCol(String certTypeCol) {
		this.certTypeCol = certTypeCol;
	}
	public String getCertNoCol() {
		return certNoCol;
	}
	public void setCertNoCol(String certNoCol) {
		this.certNoCol = certNoCol;
	}
	public PersonSrcCustIdConfig getSrcCustId() {
		return srcCustId;
	}
	public void setSrcCustId(PersonSrcCustIdConfig srcCustId) {
		this.srcCustId = srcCustId;
	}
	public void setPersonType(String v){
		this.personType = PersonTypeEnum.getPersonTypeByValue(v);
	}
	public PersonTypeEnum getPersonType(){
		return this.personType;
	}
}
